import os
from datetime import timedelta

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG, Param
from docker.types import Mount

# Settings shared by every Spark task
SPARK = {
    "image": "capstone-spark",
    "network_mode": "capstone-net",
    "environment": {
        "S3_ENDPOINT": "http://s3:9000",
        "PYSPARK_SUBMIT_ARGS": "--master local[4] pyspark-shell",
    },
    "private_environment": {
        "S3_ACCESS_KEY": os.environ["S3_ACCESS_KEY"],
        "S3_SECRET_KEY": os.environ["S3_SECRET_KEY"],
    },
    "mount_tmp_dir": False,
    "auto_remove": "force",
}

# Settings shared by the DuckDB load and dbt
WAREHOUSE = {
    "image": "capstone-dbt",
    "network_mode": "capstone-net",
    "environment": {
        "S3_ENDPOINT": "http://s3:9000",
        "DUCKDB_PATH": "/data/capstone.duckdb",
    },
    "private_environment": SPARK["private_environment"],
    "mounts": [Mount(source="capstone_duckdb", target="/data", type="volume")],
    "mount_tmp_dir": False,
    "auto_remove": "force",
    "execution_timeout": timedelta(minutes=10),
}

# Settings shared by the Snowflake load and dbt on Snowflake
SNOWFLAKE = {
    **WAREHOUSE,
    "environment": {
        "S3_ENDPOINT": "http://s3:9000",
        "SNOWFLAKE_PRIVATE_KEY_FILE": "/secrets/capstone_snowflake.p8",
    },
    "private_environment": {
        **SPARK["private_environment"],
        "SNOWFLAKE_ACCOUNT": os.environ["SNOWFLAKE_ACCOUNT"],
        "SNOWFLAKE_USER": os.environ["SNOWFLAKE_USER"],
    },
    "mounts": [Mount(source="capstone_secrets", target="/secrets", type="volume", read_only=True)],
}

with DAG(
    dag_id="fraud_pipeline",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"ingest_date": Param("2026-12-21", type="string", format="date")},
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=20),
    },
    tags=["capstone"],
) as dag:
    bronze = DockerOperator(
        task_id="bronze",
        command=["python", "spark/jobs/bronze.py", "--ingest-date", "{{ params.ingest_date }}"],
        **SPARK,
    )

    silver = DockerOperator(
        task_id="silver",
        command=["python", "spark/jobs/silver.py"],
        **SPARK,
    )

    gold = DockerOperator(
        task_id="gold",
        command=["python", "spark/jobs/gold.py"],
        retries=0,  # a failed check will fail again until the data is fixed
        **SPARK,
    )

    load_duckdb = DockerOperator(
        task_id="load_duckdb",
        command=["python", "scripts/load_gold_to_duckdb.py", "--db", "/data/capstone.duckdb"],
        **WAREHOUSE,
    )

    dbt_build = DockerOperator(
        task_id="dbt_build",
        command=["dbt", "build", "--project-dir", "dbt", "--profiles-dir", "dbt"],
        **WAREHOUSE,
    )

    load_snowflake = DockerOperator(
        task_id="load_snowflake",
        command=["python", "scripts/load_gold_to_snowflake.py"],
        **SNOWFLAKE,
    )

    dbt_snowflake = DockerOperator(
        task_id="dbt_snowflake",
        command=["dbt", "build", "--project-dir", "dbt", "--profiles-dir", "dbt", "--target", "snowflake"],
        **SNOWFLAKE,
    )

    bronze >> silver >> gold
    gold >> load_duckdb >> dbt_build
    gold >> load_snowflake >> dbt_snowflake
