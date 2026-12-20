# Banking Fraud Data Pipeline

An end-to-end batch data pipeline for synthetic banking transactions. The target design uses an S3-compatible data lake (bronze/silver/gold), Apache Spark transformations, Snowflake, dbt, and Airflow.

> **Project status:** The repository is currently in the architecture and scaffolding phase. The pipeline components and runnable configuration are still being added.

## Why this project

Fraud monitoring requires reliable transaction history, consistent account and currency dimensions, and explainable business metrics. This project demonstrates how to build a layered data platform that can ingest synthetic transaction data, normalize exchange rates, apply data quality checks, and prepare daily fraud and account-risk marts.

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

    subgraph SPARK["PySpark jobs"]
        J1["bronze<br/>schema and ingest metadata"]
        J2["silver<br/>clean, deduplicate, data quality"]
        J3["gold<br/>facts and dimensions"]
    end

    subgraph WH["Snowflake"]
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
    RAW --> DBT["dbt models and tests"]
    DBT --> STG --> MART --> BI["Analytics SQL"]

    AF["Airflow DAG"] -. orchestrates .-> J1
    AF -.-> J2
    AF -.-> J3
    AF -.-> RAW
    AF -.-> DBT

    DQ["Data quality checks"] -.-> J2
    DQ -.-> DBT
    CI["GitHub Actions CI"] -.-> DBT
```

## Tech stack

| Layer | Tool |
|---|---|
| Storage | Amazon S3 or MinIO |
| Processing | PySpark |
| Warehouse | Snowflake |
| Transformation and testing | dbt |
| Orchestration | Apache Airflow |
| Packaging and CI | Docker and GitHub Actions |

## Data sources

- **PaySim**: synthetic financial transactions used for fraud and anti-fraud experimentation.
- **Frankfurter**: public daily foreign-exchange rates used to normalize transaction values.

Source licensing and data acquisition details will be documented before the ingestion implementation is completed.

## Target data model

- **Bronze:** validated source records with ingest metadata.
- **Silver:** cleaned, deduplicated, standardized transactions and currencies.
- **Gold:** dimensional facts and dimensions, including:
  - `fct_transactions`
  - `dim_account`
  - `dim_date`
  - `dim_currency`
- **dbt marts:** daily fraud-rate metrics and high-risk account metrics.

## Repository layout

| Directory | Purpose |
|---|---|
| `airflow/dags/` | Airflow orchestration DAGs |
| `data/sample/` | Small local sample data |
| `dbt/` | dbt models and tests |
| `docker/` | Container configuration |
| `docs/decisions/` | Architecture decision records |
| `infra/` | AWS and Snowflake infrastructure |
| `ingestion/` | Source ingestion code |
| `quality/` | Shared data-quality checks |
| `scripts/` | Local setup and utility scripts |
| `spark/jobs/` | PySpark pipeline jobs |
| `spark/common/` | Shared PySpark utilities |
| `tests/` | Automated tests |

## Planned pipeline stages

1. Ingest PaySim and FX data into object storage.
2. Add metadata and create bronze tables.
3. Clean, deduplicate, standardize, and validate silver records.
4. Build transaction facts and dimensions in the gold layer.
5. Load gold records into Snowflake.
6. Build dbt staging and mart models.
7. Run orchestration and scheduled data-quality checks.

## Data quality

Planned checks include:

- Schema and required-value validation
- Duplicate detection
- Quarantine storage for invalid records
- Transaction balance reconciliation
- dbt uniqueness, relationship, accepted-value, and freshness tests

## CI/CD

The planned GitHub Actions workflow will run linting, unit tests, dbt builds against DuckDB for local/CI validation, and Docker builds.

## Cost controls

Planned cost controls include an XS Snowflake warehouse, 60-second auto-suspend, a Snowflake resource monitor, AWS budget alerts, and DuckDB for CI transformations that do not require a cloud warehouse.

## Roadmap

- Implement bronze, silver, and gold Spark jobs
- Add Airflow scheduling and retries
- Configure local MinIO and Docker Compose
- Add Snowflake and dbt models
- Add sample dashboard queries
- Add streaming ingestion
- Add slowly changing account dimensions
- Add infrastructure as code

## Author

Tuhin Subhra Das

- [GitHub](https://github.com/TuhinSubhraDas17)
