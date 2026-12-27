"""Silver layer: cleaned, validated, FX-enriched transactions.

Hard rules  -> row goes to quarantine (it cannot be trusted or used).
Soft rules  -> row stays in silver, flagged in dq_soft_flags (measured, not dropped).
"""
import argparse
from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark.common.spark_session import get_spark

BUCKET = "lake"
VALID_TYPES = ["PAYMENT", "TRANSFER", "CASH_OUT", "CASH_IN", "DEBIT"]
BALANCE_TOLERANCE = 0.02

HARD_RULE_NAMES = (
    "null_key_field",
    "invalid_txn_type",
    "invalid_amount",
    "negative_balance",
    "missing_fx_rate",
)
SOFT_RULE_NAMES = (
    "zero_amount",
    "orig_balance_floored",
    "orig_balance_mismatch",
    "dest_balance_mismatch",
)

RENAMES = {
    "type": "txn_type",
    "nameOrig": "account_orig",
    "oldbalanceOrg": "old_balance_orig",
    "newbalanceOrig": "new_balance_orig",
    "nameDest": "account_dest",
    "oldbalanceDest": "old_balance_dest",
    "newbalanceDest": "new_balance_dest",
    "isFraud": "is_fraud",
    "isFlaggedFraud": "is_flagged_fraud",
}

HASH_COLUMNS = [
    "step", "txn_type", "amount", "account_orig", "account_dest",
    "old_balance_orig", "new_balance_orig", "old_balance_dest", "new_balance_dest",
]


def rename_columns(df: DataFrame) -> DataFrame:
    for old, new in RENAMES.items():
        df = df.withColumnRenamed(old, new)
    return df


def add_transaction_id(df: DataFrame) -> DataFrame:
    """Deterministic ID: the same transaction always gets the same hash."""
    key = F.concat_ws("|", *[F.col(c) for c in HASH_COLUMNS])
    return df.withColumn("transaction_id", F.sha2(key, 256))


def dedupe(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(["transaction_id"])


def build_daily_fx(spark: SparkSession, fx: DataFrame, currency: str, end_date: date) -> DataFrame:
    """One FX rate per calendar day; weekends/holidays reuse the last known rate."""
    rates = fx.filter(F.col("quote_currency") == currency).select(
        F.col("rate_date").alias("src_date"), F.col("rate").alias("eur_to_ccy")
    )
    bounds = rates.agg(F.min("src_date").alias("lo"), F.max("src_date").alias("hi")).first()
    if bounds["lo"] is None:
        raise ValueError(f"No FX rates found for currency {currency}")
    hi = max(bounds["hi"], end_date)

    calendar = spark.range(1).select(
        F.explode(
            F.sequence(F.lit(bounds["lo"]), F.lit(hi), F.expr("interval 1 day"))
        ).alias("fx_date")
    )
    joined = calendar.join(rates, calendar.fx_date == rates.src_date, "left")

    # carry the last non-null rate forward (tiny table, so one window is fine)
    w = Window.orderBy("fx_date").rowsBetween(Window.unboundedPreceding, 0)
    return joined.select(
        "fx_date",
        F.last("eur_to_ccy", ignorenulls=True).over(w).alias("eur_to_ccy"),
        F.last("src_date", ignorenulls=True).over(w).alias("fx_source_date"),
    ).withColumn("fx_is_filled", F.col("fx_date") != F.col("fx_source_date"))


def join_fx(tx: DataFrame, daily_fx: DataFrame, source_currency: str) -> DataFrame:
    out = tx.join(F.broadcast(daily_fx), tx.event_date == daily_fx.fx_date, "left")
    return (
        out.withColumn("source_currency", F.lit(source_currency))
        .withColumn("amount_eur", F.round(F.col("amount") / F.col("eur_to_ccy"), 2))
        .drop("fx_date")
    )


def _flag(condition, name: str):
    """Return the rule name when the condition is true, otherwise null."""
    return F.when(F.coalesce(condition, F.lit(False)), F.lit(name))


def add_dq_flags(df: DataFrame) -> DataFrame:
    t = F.col("txn_type")
    amount = F.col("amount")
    old_o, new_o = F.col("old_balance_orig"), F.col("new_balance_orig")
    old_d, new_d = F.col("old_balance_dest"), F.col("new_balance_dest")

    expected_orig = F.when(t == "CASH_IN", old_o + amount).otherwise(old_o - amount)
    expected_dest = old_d + amount

    hard = {
        "null_key_field": F.col("account_orig").isNull() | F.col("account_dest").isNull()
        | F.col("event_ts").isNull() | t.isNull(),
        "invalid_txn_type": ~t.isin(VALID_TYPES),
        "invalid_amount": amount.isNull() | (amount < 0),
        "negative_balance": (old_o < 0) | (new_o < 0) | (old_d < 0) | (new_d < 0),
        "missing_fx_rate": F.col("eur_to_ccy").isNull(),
    }
    orig_diff_bad = F.abs(expected_orig - new_o) > BALANCE_TOLERANCE
    floored = (t != "CASH_IN") & (amount > old_o) & (new_o == 0)

    soft = {
        "zero_amount": amount == 0,
        "orig_balance_floored": orig_diff_bad & floored,
        "orig_balance_mismatch": orig_diff_bad & ~floored,
        "dest_balance_mismatch": t.isin("TRANSFER", "CASH_OUT")
        & F.col("account_dest").startswith("C")
        & (F.abs(expected_dest - new_d) > BALANCE_TOLERANCE),
    }
    return df.withColumn(
        "dq_hard_failures", F.array_compact(F.array(*[_flag(c, n) for n, c in hard.items()]))
    ).withColumn(
        "dq_soft_flags", F.array_compact(F.array(*[_flag(c, n) for n, c in soft.items()]))
    )


def build_report(spark, flagged: DataFrame, bronze_rows: int, duplicates_removed: int) -> DataFrame:
    aggs = [
        F.count("*").alias("rows_after_dedupe"),
        F.sum("is_fraud").alias("fraud_rows"),
        F.sum(F.when(F.size("dq_hard_failures") > 0, 1).otherwise(0)).alias("quarantined_rows"),
        F.sum(F.when(F.col("fx_is_filled"), 1).otherwise(0)).alias("rows_with_filled_fx_rate"),
    ]
    for name in HARD_RULE_NAMES:
        aggs.append(
            F.sum(F.when(F.array_contains("dq_hard_failures", name), 1).otherwise(0)).alias(f"hard__{name}")
        )
    for name in SOFT_RULE_NAMES:
        aggs.append(
            F.sum(F.when(F.array_contains("dq_soft_flags", name), 1).otherwise(0)).alias(f"soft__{name}")
        )
    row = flagged.agg(*aggs).first().asDict()
    total = row["rows_after_dedupe"] or 1

    metrics = [("bronze_rows", bronze_rows, None), ("duplicates_removed", duplicates_removed, None)]
    for key, value in row.items():
        value = int(value or 0)
        metrics.append((key, value, round(100.0 * value / total, 3)))
    return spark.createDataFrame(metrics, "metric string, value long, pct_of_rows double")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the silver layer")
    parser.add_argument("--source-currency", default="USD", help="currency of PaySim amounts (assumption)")
    args = parser.parse_args()

    spark = get_spark("silver")
    bronze = spark.read.parquet(f"s3a://{BUCKET}/bronze/transactions").withColumn(
        "event_date", F.to_date("event_date")
    )
    fx = spark.read.parquet(f"s3a://{BUCKET}/bronze/fx_rates")

    bronze_rows = bronze.count()
    tx = dedupe(add_transaction_id(rename_columns(bronze)))
    end_date = tx.agg(F.max("event_date")).first()[0]

    daily_fx = build_daily_fx(spark, fx, args.source_currency, end_date)
    flagged = add_dq_flags(join_fx(tx, daily_fx, args.source_currency)).cache()

    rows_after = flagged.count()
    duplicates_removed = bronze_rows - rows_after

    silver = flagged.filter(F.size("dq_hard_failures") == 0)
    quarantine = flagged.filter(F.size("dq_hard_failures") > 0)

    silver.repartition("event_date").write.mode("overwrite").partitionBy("event_date").parquet(f"s3a://{BUCKET}/silver/transactions")
    quarantine.write.mode("overwrite").parquet(f"s3a://{BUCKET}/quarantine/transactions")

    report = build_report(spark, flagged, bronze_rows, duplicates_removed)
    print("\n[silver] data quality report")
    report.show(50, truncate=False)
    report.write.mode("overwrite").parquet(f"s3a://{BUCKET}/dq_reports/silver")

    print("[silver] sample rows with euro amounts")
    spark.read.parquet(f"s3a://{BUCKET}/silver/transactions").select(
        "event_date", "txn_type", "amount", "amount_eur", "eur_to_ccy", "fx_is_filled", "dq_soft_flags"
    ).show(8, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()