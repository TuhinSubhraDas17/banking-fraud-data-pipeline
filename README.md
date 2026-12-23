# Banking Fraud Data Pipeline

An end-to-end batch data pipeline for synthetic PaySim banking transactions. The local ingestion and PySpark Bronze/Silver/Gold layers run against MinIO. Snowflake, dbt, and Airflow integrations are planned.

> **Project status:** The local Bronze, Silver, and Gold pipeline is implemented. Warehouse loading, dbt marts, and scheduled orchestration are planned.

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

    subgraph WH["Snowflake (planned)"]
        RAW["RAW"]
        STG["STAGING"]
        MART["MARTS"]
    end

    A1 --> R
    A2 --> R
    R --> J1 --> B
    B --> J2 --> S
    S --> J3 --> G
    G -->|"COPY INTO"| RAW
    RAW --> DBT["dbt models and tests (planned)"]
    DBT --> STG --> MART --> BI["Analytics SQL"]

    AF["Airflow DAG (planned)"] -. orchestrates .-> J1
    AF -.-> J2
    AF -.-> J3
    AF -.-> RAW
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
| Data warehouse | N/A | Snowflake |
| Transformation and testing | Pytest | dbt |
| Orchestration | N/A | Apache Airflow |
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
- **Planned dbt marts:** daily fraud-rate metrics and high-risk account metrics.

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

Planned:

- Load Gold data into Snowflake.
- Build dbt staging models, marts, and tests.
- Add Airflow scheduling, retries, and end-to-end orchestration.
- Add dashboard queries and further analytics.

## Data quality

Implemented data-quality checks include:

- Schema and required-value validation
- Duplicate detection
- Quarantine storage for hard-rule failures and flags for soft-rule issues
- Transaction balance checks and Gold-layer reconciliation

The current sample processes 489,433 transactions across 31 daily partitions. The project has 15 passing unit tests. A 4.2% destination-balance mismatch remains under investigation; details are recorded in the progress log.

dbt uniqueness, relationship, accepted-value, and freshness tests are planned alongside CI.

## CI/CD

GitHub Actions CI is planned. Docker Compose runs local services, and pytest runs the unit tests.

## Future work

- Configure Snowflake cost controls and dbt CI.
- Add streaming ingestion.
- Add slowly changing account dimensions.
- Add infrastructure as code.

## Author

Tuhin Subhra Das

- [GitHub](https://github.com/TuhinSubhraDas17)
