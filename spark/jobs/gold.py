"""Gold layer: a star schema built from silver.

fct_transactions  one row per transaction (facts + boolean data-quality flags)
dim_account       one row per account seen as sender or receiver (derived from transactions)
dim_date          one row per calendar day in the fact range
dim_currency      the reporting currency plus the currencies we hold rates for

Reconciliation checks run before anything is written; a failed check stops the job.
"""
import sys
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.common.spark_session import get_spark

BUCKET = "lake"

SOFT_FLAG_COLUMNS = {
    "zero_amount": "dq_zero_amount",
    "orig_balance_floored": "dq_orig_balance_floored",
    "orig_balance_mismatch": "dq_orig_balance_mismatch",
    "dest_balance_mismatch": "dq_dest_balance_mismatch",
}

CURRENCIES = [
    ("EUR", "Euro", True),
    ("USD", "US Dollar", False),
    ("GBP", "British Pound", False),
    ("INR", "Indian Rupee", False),
    ("CHF", "Swiss Franc", False),
    ("JPY", "Japanese Yen", False),
]


def account_type(col: Column) -> Column:
    """PaySim naming: C... = customer, M... = merchant."""
    return (
        F.when(col.startswith("C"), "CUSTOMER")
        .when(col.startswith("M"), "MERCHANT")
        .otherwise("OTHER")
    )


def build_fct_transactions(silver: DataFrame) -> DataFrame:
    df = silver
    for flag, column in SOFT_FLAG_COLUMNS.items():
        df = df.withColumn(column, F.array_contains("dq_soft_flags", flag))
    return df.select(
        "transaction_id",
        F.date_format("event_date", "yyyyMMdd").cast("int").alias("date_key"),
        "event_date",
        "event_ts",
        "step",
        "txn_type",
        "account_orig",
        "account_dest",
        account_type(F.col("account_dest")).alias("dest_account_type"),
        "amount",
        "source_currency",
        "eur_to_ccy",
        "fx_source_date",
        "fx_is_filled",
        "amount_eur",
        "old_balance_orig",
        "new_balance_orig",
        "old_balance_dest",
        "new_balance_dest",
        (F.col("is_fraud") == 1).alias("is_fraud"),
        (F.col("is_flagged_fraud") == 1).alias("is_flagged_fraud"),
        *[F.col(c) for c in SOFT_FLAG_COLUMNS.values()],
        "ingest_date",
    )


def build_dim_account(fct: DataFrame) -> DataFrame:
    sent = fct.select(
        F.col("account_orig").alias("account_id"),
        "event_ts",
        F.lit(1).alias("sent_cnt"),
        F.lit(0).alias("recv_cnt"),
        F.col("amount_eur").alias("sent_eur"),
        F.lit(0.0).alias("recv_eur"),
        F.col("is_fraud").cast("int").alias("fraud_cnt"),
    )
    received = fct.select(
        F.col("account_dest").alias("account_id"),
        "event_ts",
        F.lit(0).alias("sent_cnt"),
        F.lit(1).alias("recv_cnt"),
        F.lit(0.0).alias("sent_eur"),
        F.col("amount_eur").alias("recv_eur"),
        F.col("is_fraud").cast("int").alias("fraud_cnt"),
    )
    return (
        sent.unionByName(received)
        .groupBy("account_id")
        .agg(
            F.min("event_ts").alias("first_seen_ts"),
            F.max("event_ts").alias("last_seen_ts"),
            F.sum("sent_cnt").alias("txn_count_sent"),
            F.sum("recv_cnt").alias("txn_count_received"),
            F.round(F.sum("sent_eur"), 2).alias("total_sent_eur"),
            F.round(F.sum("recv_eur"), 2).alias("total_received_eur"),
            F.sum("fraud_cnt").alias("fraud_txn_count"),
        )
        .withColumn("account_type", account_type(F.col("account_id")))
        .withColumn("is_ever_in_fraud", F.col("fraud_txn_count") > 0)
    )


def build_dim_date(spark: SparkSession, start: date, end: date) -> DataFrame:
    calendar = spark.range(1).select(
        F.explode(
            F.sequence(F.lit(start), F.lit(end), F.expr("interval 1 day"))
        ).alias("date")
    )
    return calendar.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day"),
        F.weekofyear("date").alias("iso_week"),
        # 1 = Monday ... 7 = Sunday (Spark's dayofweek is 1 = Sunday)
        ((F.dayofweek("date") + 5) % 7 + 1).alias("day_of_week"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )


def build_dim_currency(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        CURRENCIES, "currency_code string, currency_name string, is_reporting_currency boolean"
    )


def run_checks(silver, fct, dim_account, dim_date, dim_currency):
    """Return a list of (check_name, passed, detail)."""
    results = []

    def record(name, passed, detail):
        results.append((name, bool(passed), detail))

    silver_rows, fct_rows = silver.count(), fct.count()
    record("row_count_matches_silver", silver_rows == fct_rows, f"silver={silver_rows} gold={fct_rows}")

    distinct_ids = fct.select("transaction_id").distinct().count()
    record("transaction_id_unique", distinct_ids == fct_rows, f"distinct={distinct_ids} rows={fct_rows}")

    silver_eur = silver.agg(F.sum("amount_eur")).first()[0]
    fct_eur = fct.agg(F.sum("amount_eur")).first()[0]
    record(
        "total_amount_eur_matches_silver",
        abs(silver_eur - fct_eur) < 0.01,
        f"silver={silver_eur:.2f} gold={fct_eur:.2f}",
    )

    orphan_dates = fct.join(dim_date, "date_key", "left_anti").count()
    record("every_fact_date_in_dim_date", orphan_dates == 0, f"orphans={orphan_dates}")

    fact_accounts = (
        fct.select(F.col("account_orig").alias("account_id"))
        .union(fct.select(F.col("account_dest").alias("account_id")))
        .distinct()
    )
    orphan_accounts = fact_accounts.join(dim_account, "account_id", "left_anti").count()
    record("every_fact_account_in_dim_account", orphan_accounts == 0, f"orphans={orphan_accounts}")

    orphan_currencies = (
        fct.select(F.col("source_currency").alias("currency_code"))
        .distinct()
        .join(dim_currency, "currency_code", "left_anti")
        .count()
    )
    record("every_fact_currency_in_dim_currency", orphan_currencies == 0, f"orphans={orphan_currencies}")

    totals = dim_account.agg(F.sum("txn_count_sent"), F.sum("txn_count_received")).first()
    record(
        "dim_account_counts_reconcile",
        totals[0] == fct_rows and totals[1] == fct_rows,
        f"sent={totals[0]} received={totals[1]} fact_rows={fct_rows}",
    )
    return results


def print_checks(results) -> bool:
    print("\n[gold] reconciliation checks")
    for name, passed, detail in results:
        print(f"  {'PASS' if passed else 'FAIL'}  {name}: {detail}")
    return all(passed for _, passed, _ in results)


def main() -> None:
    spark = get_spark("gold")
    silver = spark.read.parquet(f"s3a://{BUCKET}/silver/transactions").withColumn(
        "event_date", F.to_date("event_date")
    )
    fct = build_fct_transactions(silver).cache()
    first_day, last_day = fct.agg(F.min("event_date"), F.max("event_date")).first()
    dim_date = build_dim_date(spark, first_day, last_day)
    dim_account = build_dim_account(fct)
    dim_currency = build_dim_currency(spark)

    if not print_checks(run_checks(silver, fct, dim_account, dim_date, dim_currency)):
        print("\n[gold] checks failed: nothing was written")
        spark.stop()
        sys.exit(1)

    base = f"s3a://{BUCKET}/gold"
    fct.repartition("event_date").write.mode("overwrite").partitionBy("event_date").parquet(f"{base}/fct_transactions")
    dim_account.write.mode("overwrite").parquet(f"{base}/dim_account")
    dim_date.write.mode("overwrite").parquet(f"{base}/dim_date")
    dim_currency.write.mode("overwrite").parquet(f"{base}/dim_currency")

    print("\n[gold] rows written")
    for name in ("fct_transactions", "dim_account", "dim_date", "dim_currency"):
        rows = spark.read.parquet(f"{base}/{name}").count()
        print(f"  {name}: {rows}")

    print("\n[gold] fraud by transaction type (fraud should appear only in TRANSFER and CASH_OUT)")
    spark.read.parquet(f"{base}/fct_transactions").groupBy("txn_type").agg(
        F.count("*").alias("rows"),
        F.sum(F.col("is_fraud").cast("int")).alias("fraud_rows"),
        F.round(F.sum("amount_eur"), 2).alias("total_amount_eur"),
    ).orderBy("txn_type").show(truncate=False)

    print("[gold] accounts by type and fraud involvement")
    spark.read.parquet(f"{base}/dim_account").groupBy("account_type", "is_ever_in_fraud").count().orderBy(
        "account_type", "is_ever_in_fraud"
    ).show(truncate=False)

    print("[gold] dim_date sample")
    spark.read.parquet(f"{base}/dim_date").orderBy("date").show(7, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()