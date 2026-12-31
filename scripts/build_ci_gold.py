"""Build small gold tables from the 5k sample for CI, without S3 or the FX API.

It uses the same silver and gold functions as the real jobs. The exchange rate is
a fixed made-up value, so every CI run gives the same result.
"""
import sys
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.jobs.bronze import PAYSIM_SCHEMA
from spark.jobs.gold import (
    build_dim_account,
    build_dim_currency,
    build_dim_date,
    build_fct_transactions,
    print_checks,
    run_checks,
)
from spark.jobs.silver import (
    add_dq_flags,
    add_transaction_id,
    build_daily_fx,
    dedupe,
    join_fx,
    rename_columns,
)

SOURCE = "data/sample/paysim_5k.csv"
TARGET = "data/gold_fixture"

spark = (
    SparkSession.builder.master("local[2]")
    .appName("ci-gold")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

# Bronze: read the CSV and turn "step" (hours) into a timestamp
bronze = (
    spark.read.option("header", True).schema(PAYSIM_SCHEMA).csv(SOURCE)
    .withColumn("event_ts", F.expr("timestamp'2026-01-01 00:00:00' + make_interval(0, 0, 0, 0, step - 1)"))
    .withColumn("event_date", F.to_date("event_ts"))
    .withColumn("ingest_date", F.lit("2026-01-01"))
)

# Silver: the rate is dated 31 December, so 1 January also tests the holiday fill
fx = spark.createDataFrame(
    [(date(2025, 12, 31), "USD", 1.10)], "rate_date date, quote_currency string, rate double"
)
daily_fx = build_daily_fx(spark, fx, "USD", date(2026, 1, 1))
clean = dedupe(add_transaction_id(rename_columns(bronze)))
silver = add_dq_flags(join_fx(clean, daily_fx, "USD")).filter(F.size("dq_hard_failures") == 0).cache()

# Gold: build the star schema and run the same seven checks as the real job
fct = build_fct_transactions(silver).cache()
first_day, last_day = fct.agg(F.min("event_date"), F.max("event_date")).first()
dim_account = build_dim_account(fct)
dim_date = build_dim_date(spark, first_day, last_day)
dim_currency = build_dim_currency(spark)

if not print_checks(run_checks(silver, fct, dim_account, dim_date, dim_currency)):
    sys.exit("Gold checks failed")

fct.write.mode("overwrite").partitionBy("event_date").parquet(f"{TARGET}/fct_transactions")
dim_account.write.mode("overwrite").parquet(f"{TARGET}/dim_account")
dim_date.write.mode("overwrite").parquet(f"{TARGET}/dim_date")
dim_currency.write.mode("overwrite").parquet(f"{TARGET}/dim_currency")
spark.stop()
