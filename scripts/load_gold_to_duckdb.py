"""Load the gold Parquet tables from the lake into DuckDB (raw schema).

Local stand-in for Snowflake COPY INTO: dbt reads the raw schema, so the dbt
project does not care where the data came from.

Usage:
    python scripts/load_gold_to_duckdb.py
    python scripts/load_gold_to_duckdb.py --source data/gold_fixture   # local Parquet, no S3
"""
import argparse
import os
from pathlib import Path

import duckdb
from dotenv import load_dotenv

# Spark writes the fact table as .../fct_transactions/event_date=YYYY-MM-DD/part-*.parquet
TABLES = {
    "fct_transactions": "fct_transactions/*/*.parquet",
    "dim_account": "dim_account/*.parquet",
    "dim_date": "dim_date/*.parquet",
    "dim_currency": "dim_currency/*.parquet",
}


def sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def connect(db_path: str, source: str) -> duckdb.DuckDBPyConnection:
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(db_path)
    if source.startswith("s3://"):
        endpoint = os.environ["S3_ENDPOINT"]
        host = endpoint.split("://", 1)[-1]
        use_ssl = str(endpoint.startswith("https://")).lower()
        key_id = sql_str(os.environ["S3_ACCESS_KEY"])
        secret = sql_str(os.environ["S3_SECRET_KEY"])
        con.execute("INSTALL httpfs")
        con.execute("LOAD httpfs")
        con.execute(
            f"CREATE OR REPLACE SECRET lake_s3 (TYPE S3, KEY_ID {key_id}, SECRET {secret}, "
            f"ENDPOINT {sql_str(host)}, URL_STYLE 'path', USE_SSL {use_ssl}, REGION 'us-east-1')"
        )
    return con


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description="Load gold Parquet into DuckDB raw schema")
    parser.add_argument("--source", default="s3://lake/gold", help="s3://bucket/prefix or a local folder")
    parser.add_argument("--db", default="data/capstone.duckdb")
    args = parser.parse_args()

    con = connect(args.db, args.source)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    base = args.source.rstrip("/")
    for table, pattern in TABLES.items():
        path = f"{base}/{pattern}"
        con.execute(
            f"CREATE OR REPLACE TABLE raw.{table} AS "
            f"SELECT * FROM read_parquet({sql_str(path)}, hive_partitioning = true)"
        )
        rows = con.execute(f"SELECT count(*) FROM raw.{table}").fetchone()[0]
        print(f"raw.{table}: {rows} rows")
    con.close()


if __name__ == "__main__":
    main()