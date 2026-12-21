"""Bronze layer: typed, partitioned Parquet from raw PaySim CSV and FX JSON.

Bronze keeps source columns as-is (no cleaning) and adds event time plus ingest
metadata. Cleaning, dedupe and data quality checks belong to silver.
"""
import argparse
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
)

from spark.common.spark_session import get_spark

BUCKET = "lake"

PAYSIM_SCHEMA = StructType(
    [
        StructField("step", IntegerType()),
        StructField("type", StringType()),
        StructField("amount", DoubleType()),
        StructField("nameOrig", StringType()),
        StructField("oldbalanceOrg", DoubleType()),
        StructField("newbalanceOrig", DoubleType()),
        StructField("nameDest", StringType()),
        StructField("oldbalanceDest", DoubleType()),
        StructField("newbalanceDest", DoubleType()),
        StructField("isFraud", IntegerType()),
        StructField("isFlaggedFraud", IntegerType()),
    ]
)

FX_SCHEMA = StructType(
    [
        StructField("amount", DoubleType()),
        StructField("base", StringType()),
        StructField("start_date", StringType()),
        StructField("end_date", StringType()),
        StructField("rates", MapType(StringType(), MapType(StringType(), DoubleType()))),
    ]
)


def bronze_transactions(spark, ingest_date: str, base_date: str) -> str:
    src = f"s3a://{BUCKET}/raw/paysim/ingest_date={ingest_date}/*.csv"
    dst = f"s3a://{BUCKET}/bronze/transactions"
    base_epoch = int(
        datetime.strptime(base_date, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp()
    )

    raw = spark.read.option("header", True).schema(PAYSIM_SCHEMA).csv(src)
    df = (
        # PaySim "step" = one simulated hour, starting at 1
        raw.withColumn(
            "event_ts",
            F.timestamp_seconds(F.lit(base_epoch) + (F.col("step") - 1) * 3600),
        )
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("ingest_date", F.lit(ingest_date))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_file", F.input_file_name())
    )
    print(f"[transactions] rows read: {df.count()}")
    df.write.mode("overwrite").partitionBy("event_date").parquet(dst)
    return dst


def bronze_fx(spark, ingest_date: str) -> str:
    src = f"s3a://{BUCKET}/raw/fx/ingest_date={ingest_date}/*.json"
    dst = f"s3a://{BUCKET}/bronze/fx_rates"

    raw = spark.read.schema(FX_SCHEMA).option("multiLine", True).json(src)
    by_date = raw.select("base", F.explode("rates").alias("rate_date", "quotes"))
    df = (
        by_date.select(
            "base",
            F.to_date("rate_date").alias("rate_date"),
            F.explode("quotes").alias("quote_currency", "rate"),
        )
        .withColumn("ingest_date", F.lit(ingest_date))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_file", F.input_file_name())
    )
    print(f"[fx_rates] rows read: {df.count()}")
    df.write.mode("overwrite").parquet(dst)
    return dst


def main() -> None:
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    parser = argparse.ArgumentParser(description="Run the bronze layer")
    parser.add_argument("--ingest-date", default=today, help="raw partition, YYYY-MM-DD")
    parser.add_argument("--base-date", default="2026-01-01", help="date of PaySim step 1")
    args = parser.parse_args()

    spark = get_spark("bronze")
    tx_path = bronze_transactions(spark, args.ingest_date, args.base_date)
    fx_path = bronze_fx(spark, args.ingest_date)

    print("\n[verify] transactions per event_date")
    (
        spark.read.parquet(tx_path)
        .groupBy("event_date")
        .count()
        .orderBy("event_date")
        .show(40, truncate=False)
    )
    print("[verify] fx_rates sample")
    spark.read.parquet(fx_path).orderBy("rate_date", "quote_currency").show(8, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()