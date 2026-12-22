"""Exploration: where do the balance mismatches come from?"""
from pyspark.sql import functions as F

from spark.common.spark_session import get_spark

spark = get_spark("explore_dq")
df = (
    spark.read.parquet("s3a://lake/silver/transactions")
    .withColumn("orig_mismatch", F.array_contains("dq_soft_flags", "orig_balance_mismatch"))
    .withColumn("dest_mismatch", F.array_contains("dq_soft_flags", "dest_balance_mismatch"))
    .withColumn("orig_start_zero", F.col("old_balance_orig") == 0)
    .withColumn(
        "expected_new_orig",
        F.when(F.col("txn_type") == "CASH_IN", F.col("old_balance_orig") + F.col("amount"))
        .otherwise(F.col("old_balance_orig") - F.col("amount")),
    )
    .withColumn("diff", F.round(F.col("new_balance_orig") - F.col("expected_new_orig"), 2))
)

print("\n[1] mismatch rate by transaction type")
df.groupBy("txn_type").agg(
    F.count("*").alias("rows"),
    F.round(100 * F.avg(F.col("orig_mismatch").cast("int")), 1).alias("orig_mismatch_pct"),
    F.round(100 * F.avg(F.col("dest_mismatch").cast("int")), 1).alias("dest_mismatch_pct"),
    F.sum("is_fraud").alias("fraud_rows"),
).orderBy("txn_type").show(truncate=False)

print("[2] orig mismatches: did the sender start with a zero balance?")
df.filter("orig_mismatch").groupBy("txn_type", "orig_start_zero").count().orderBy(
    "txn_type", "orig_start_zero"
).show(truncate=False)

print("[3] examples of orig mismatches where the sender did NOT start at zero")
df.filter("orig_mismatch AND NOT orig_start_zero").select(
    "txn_type", "amount", "old_balance_orig", "new_balance_orig", "expected_new_orig", "diff"
).show(12, truncate=False)

spark.stop()