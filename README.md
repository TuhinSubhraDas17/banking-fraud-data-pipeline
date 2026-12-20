# \# Banking Fraud Data Pipeline

# 

# End-to-end batch pipeline on synthetic banking transactions: S3 lake (bronze/silver/gold) → Snowflake → dbt → Airflow, containerized with CI and data quality checks.

# 

# \## Why this project

# One short paragraph: the business problem (fraud monitoring, FX-normalized reporting) and what it demonstrates.

# 

# \## Architecture

# ```mermaid

# flowchart LR

# &#x20;   subgraph SRC\["Sources"]

# &#x20;       A1\["PaySim transactions<br/>CSV, synthetic"]

# &#x20;       A2\["Frankfurter FX API<br/>daily rates"]

# &#x20;   end

# 

# &#x20;   subgraph LAKE\["S3 data lake (MinIO locally)"]

# &#x20;       R\["raw/"]

# &#x20;       B\["bronze/"]

# &#x20;       S\["silver/"]

# &#x20;       G\["gold/"]

# &#x20;   end

# 

# &#x20;   subgraph SPARK\["PySpark jobs (Docker)"]

# &#x20;       J1\["bronze<br/>schema + ingest metadata"]

# &#x20;       J2\["silver<br/>clean, dedupe, DQ checks"]

# &#x20;       J3\["gold<br/>facts and dims, FX-enriched"]

# &#x20;   end

# 

# &#x20;   subgraph WH\["Snowflake"]

# &#x20;       RAW\["RAW"]

# &#x20;       STG\["STAGING"]

# &#x20;       MART\["MARTS"]

# &#x20;   end

# 

# &#x20;   A1 --> R

# &#x20;   A2 --> R

# &#x20;   R --> J1 --> B --> J2 --> S --> J3 --> G

# &#x20;   G -- "COPY INTO" --> RAW

# &#x20;   RAW --> DBT\["dbt: models + tests"]

# &#x20;   DBT --> STG --> MART --> BI\["Dashboard / analytics SQL"]

# 

# &#x20;   AF\["Airflow DAG (Docker)"] -. orchestrates .-> J1

# &#x20;   AF -.-> J2

# &#x20;   AF -.-> J3

# &#x20;   AF -.-> RAW

# &#x20;   AF -.-> DBT

# &#x20;   AF -- "failure alerts" --> SNS\["SNS email (optional)"]

# &#x20;   DQ\["DQ: PySpark checks + dbt tests"] -.-> J2

# &#x20;   DQ -.-> DBT

# &#x20;   CI\["GitHub Actions CI<br/>lint, pytest, dbt build on DuckDB, docker build"] -.-> DBT

# ```

# 

# \## Tech stack

# | Layer | Tool |

# |---|---|

# | Storage | S3 (MinIO locally) |

# | Processing | PySpark |

# | Warehouse | Snowflake |

# | Transform/test | dbt |

# | Orchestration | Airflow |

# | Packaging/CI | Docker, GitHub Actions |

# 

# \## Data sources

# PaySim (synthetic transactions), Frankfurter API (FX rates). Links and licenses.

# 

# \## Data model

# Bronze / silver / gold definitions. Gold tables: fct\_transactions, dim\_account, dim\_date, dim\_currency. Marts: daily fraud rate, high-risk accounts.

# 

# \## Quickstart (local, free)

# 1\. Prerequisites

# 2\. Copy .env.example to .env

# 3\. docker compose up

# 4\. Trigger the DAG

# 5\. Run dbt build

# 

# \## Pipeline stages

# Ingestion, bronze, silver, gold, load to Snowflake, dbt marts.

# 

# \## Data quality

# PySpark checks, quarantine table, dbt tests, balance reconciliation, freshness.

# 

# \## Orchestration

# DAG diagram/screenshot, schedule, retries, backfill example.

# 

# \## CI/CD

# What runs on every push: lint, pytest, dbt build on DuckDB, docker build.

# 

# \## Cost controls

# XS warehouse, 60s auto-suspend, resource monitor, AWS budget alert, DuckDB for CI.

# 

# \## Design decisions

# Why Spark and dbt both, why DuckDB in CI, partitioning choice, idempotency approach.

# 

# \## Results

# Screenshots: DAG run, dbt docs lineage, sample dashboard query.

# 

# \## Roadmap

# Streaming ingestion, SCD2 on dim\_account, Terraform.

# 

# \## Author

# Tuhin Subhra Das · LinkedIn · GitHub

