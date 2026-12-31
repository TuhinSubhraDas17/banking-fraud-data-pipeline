# 3. Run dbt on both DuckDB and Snowflake

**Status:** accepted

## Context

DuckDB runs locally, is free and works well for small data. Snowflake suits larger data and many users, but it costs money and needs an account.

## Decision

Keep one dbt project with two targets: `dev` (DuckDB, the default) and `snowflake`.

## Why

- Development and CI run on DuckDB, with no cost and no secrets.
- Snowflake shows the same models running on a cloud warehouse.
- In Airflow the two are separate branches, so the project keeps working locally if Snowflake is not available.

## Trade-offs

- The SQL has to work on both. One model had to change, because quoted column names are case-sensitive in Snowflake.
- CI tests only DuckDB, so a Snowflake-only problem shows up later, when the Airflow DAG runs.
