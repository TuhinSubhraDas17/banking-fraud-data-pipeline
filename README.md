# Banking Fraud Data Pipeline

An end-to-end batch data pipeline for synthetic PaySim banking transactions. The local ingestion and PySpark Bronze/Silver/Gold layers run against MinIO. DuckDB and dbt provide local analytical marts, with Apache Airflow orchestrating the full pipeline.

> **Project status:** Bronze, Silver, Gold, DuckDB loading, dbt transformations, and containerized Airflow orchestration are implemented locally. Snowflake is the next warehouse integration target.

## Why this project

Fraud monitoring requires reliable transaction history, consistent account and currency dimensions, and explainable business metrics. The pipeline ingests synthetic transaction data, normalizes values with daily FX rates, applies data-quality checks, and builds analytics-ready dimensional data. It is a data pipeline project, not a fraud-classification model.

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Sources"]
        A1["PaySim transactions<br/>CSV, synthetic"]
        A2["Frankfurter FX API<br/>daily rates"]
    end

    subgraph LAKE["S3 data lake (MinIO locally)"]
        R["raw/"]
        B["bronze/"]
        S["silver/"]
        G["gold/"]
    end

    subgraph SPARK["PySpark jobs (implemented)"]
        J1["bronze<br/>schema and ingest metadata"]
        J2["silver<br/>clean, deduplicate, data quality"]
        J3["gold<br/>facts and dimensions"]
    end

    subgraph WH["DuckDB warehouse (implemented)"]
        RAWD["RAW"]
        STG["STAGING"]
        MART["MARTS"]
    end

    subgraph SN["Snowflake (planned)"]
        RAW["RAW"]
        SNMART["MARTS"]
    end

    A1 --> R
    A2 --> R
    R --> J1 --> B
    B --> J2 --> S
    S --> J3 --> G
    G --> RAWD
    RAWD --> DBT["dbt staging and marts"]
    DBT --> STG --> MART --> BI["Daily fraud analytics"]
    G -. "COPY INTO (planned)" .-> RAW
    RAW -.-> SNMART

    AF["Airflow fraud_pipeline DAG"] -. orchestrates .-> J1
    AF -.-> J2
    AF -.-> J3
    AF -.-> RAWD
    AF -.-> DBT

    DQ["Data quality checks"] -.-> J2
    DQ -.-> DBT
    CI["GitHub Actions CI (planned)"] -.-> DBT
```

## Tech stack

| Layer | Implemented | Planned |
|---|---|---|
| Storage | MinIO (S3-compatible) | AWS S3 |
| Processing | PySpark | N/A |
| Data warehouse | DuckDB | Snowflake |
| Transformation and testing | dbt, Pytest | CI dashboards |
| Orchestration | Apache Airflow with DockerOperator | Cloud scheduling |
| Packaging | Docker Compose | N/A |

## Data sources

- **PaySim**: synthetic financial transactions used for fraud and anti-fraud experimentation.
- **Frankfurter**: public daily foreign-exchange rates used to normalize transaction values.

The pipeline uses synthetic PaySim transactions and public daily foreign-exchange rates from Frankfurter.

## Data model

- **Bronze:** validated source records with ingest metadata.
- **Silver:** cleaned, deduplicated, standardized transactions and currencies.
- **Gold:** dimensional facts and dimensions, including:
  - `fct_transactions`
  - `dim_account`
  - `dim_date`
  - `dim_currency`
- **Implemented dbt marts:** `mart_daily_fraud` and `mart_high_risk_accounts`.

## Repository layout

| Directory | Purpose |
|---|---|
| `airflow/dags/` | Airflow orchestration DAGs |
| `data/sample/` | Small local sample data |
| `dbt/` | dbt models and tests |
| `docker/` | Container configuration |
| `docs/` | Progress log, decisions, and implementation evidence |
| `docs/decisions/` | Architecture decision records |
| `infra/` | AWS and Snowflake infrastructure |
| `ingestion/` | Source ingestion code |
| `quality/` | Shared data-quality checks |
| `scripts/` | Local setup and utility scripts |
| `spark/jobs/` | PySpark pipeline jobs |
| `spark/common/` | Shared PySpark utilities |
| `tests/` | Automated tests |

## Implementation status

Implemented:

- Ingest PaySim and FX data into local MinIO-backed storage.
- Create partitioned Bronze Parquet data with an explicit schema and ingestion metadata.
- Deduplicate and standardize Silver data, normalize currencies, and quarantine hard-rule failures.
- Build a Gold star schema with transaction facts and account, date, and currency dimensions.
- Run seven Gold reconciliation checks before writing output.
- Load Gold Parquet data into DuckDB raw tables.
- Build dbt staging models and marts with uniqueness, relationship, accepted-value, and singular tests.
- Orchestrate Bronze, Silver, Gold, DuckDB loading, and dbt build through an Airflow DAG.
- Repartition Silver and Gold fact data by `event_date` and limit Spark shuffle partitions to 8.

Planned:

- Load Gold data into Snowflake.
- Add cloud scheduling and environment promotion.
- Add dashboard queries and further analytics.

## Data quality

Implemented data-quality checks include:

- Schema and required-value validation
- Duplicate detection
- Quarantine storage for hard-rule failures and flags for soft-rule issues
- Transaction balance checks and Gold-layer reconciliation

The current sample processes 489,433 transactions across 31 daily partitions. The project has 15 passing unit tests and the dbt build passes 30 checks. Silver writes one Parquet file per event date after repartitioning. A 4.2% destination-balance mismatch remains under investigation; details are recorded in the progress log.

The Airflow pipeline includes retries and failure isolation between tasks. A failure in Silver stops downstream Gold, DuckDB, and dbt tasks.

## CI/CD

GitHub Actions CI is planned. Docker Compose runs local S3 and Airflow services, pytest covers Python jobs, and dbt build runs staging models and marts with their tests.

## Future work

- Configure Snowflake cost controls and dbt CI.
- Add streaming ingestion.
- Add slowly changing account dimensions.
- Add infrastructure as code.

## Author

Tuhin Subhra Das

- [GitHub](https://github.com/TuhinSubhraDas17)
