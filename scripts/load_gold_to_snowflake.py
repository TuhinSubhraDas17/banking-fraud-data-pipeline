"""Load the gold tables from the lake into Snowflake (schema CAPSTONE.RAW).

For each table: read gold with DuckDB, write one Parquet file, upload it to the
stage, then replace the rows in one transaction. The row counts must match at the end.
"""
import os
import tempfile
from pathlib import Path

import duckdb
import snowflake.connector
from dotenv import load_dotenv

# event_date exists only in the folder names, so DuckDB adds it back as a column
TABLES = {
    "fct_transactions": "fct_transactions/*/*.parquet",
    "dim_account": "dim_account/*.parquet",
    "dim_date": "dim_date/*.parquet",
    "dim_currency": "dim_currency/*.parquet",
}


def connect_lake() -> duckdb.DuckDBPyConnection:
    endpoint = os.environ["S3_ENDPOINT"]
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")
    con.execute(
        "CREATE SECRET lake_s3 (TYPE S3, "
        f"KEY_ID '{os.environ['S3_ACCESS_KEY']}', SECRET '{os.environ['S3_SECRET_KEY']}', "
        f"ENDPOINT '{endpoint.split('://', 1)[-1]}', URL_STYLE 'path', "
        f"USE_SSL {str(endpoint.startswith('https')).lower()}, REGION 'us-east-1')"
    )
    return con


def connect_snowflake():
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"],
        role="CAPSTONE_LOADER",
        warehouse="LEARN_WH",
        database="CAPSTONE",
        schema="RAW",
    )


def export_table(lake, source: str, pattern: str, path: Path) -> int:
    """Write one gold table to a single local Parquet file and return its row count."""
    lake.execute(
        f"COPY (SELECT * FROM read_parquet('{source}/{pattern}', hive_partitioning = true)) "
        f"TO '{path.as_posix()}' (FORMAT parquet)"
    )
    return lake.execute(f"SELECT count(*) FROM '{path.as_posix()}'").fetchone()[0]


def load_table(cur, table: str, path: Path) -> int:
    """Replace the table's rows with the file's rows and return the new row count."""
    cur.execute(f"PUT 'file://{path.as_posix()}' @gold_stage/{table}/ OVERWRITE = TRUE AUTO_COMPRESS = FALSE")
    cur.execute("BEGIN")
    try:
        cur.execute(f"DELETE FROM {table}")
        cur.execute(
            f"COPY INTO {table} FROM @gold_stage/{table}/ "
            "FILE_FORMAT = (TYPE = PARQUET USE_LOGICAL_TYPE = TRUE) "
            "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE FORCE = TRUE"
        )
        cur.execute("COMMIT")
    except Exception:
        cur.execute("ROLLBACK")
        raise
    return cur.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def main() -> None:
    load_dotenv()
    lake = connect_lake()
    con = connect_snowflake()
    cur = con.cursor()
    failed = []
    with tempfile.TemporaryDirectory() as tmp:
        for table, pattern in TABLES.items():
            path = Path(tmp).resolve() / f"{table}.parquet"
            exported = export_table(lake, "s3://lake/gold", pattern, path)
            loaded = load_table(cur, table, path)
            status = "OK" if loaded == exported else "MISMATCH"
            print(f"{status}  {table}: lake={exported} snowflake={loaded}")
            if loaded != exported:
                failed.append(table)
    con.close()
    if failed:
        raise SystemExit(f"Row counts do not match for: {', '.join(failed)}")


if __name__ == "__main__":
    main()
