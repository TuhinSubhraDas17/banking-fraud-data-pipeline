# \# Banking Fraud Data Pipeline

# 

# End-to-end batch pipeline on synthetic banking transactions: S3 lake (bronze/silver/gold) → Snowflake → dbt → Airflow, containerized with CI and data quality checks.

# 

# \## Why this project

# One short paragraph: the business problem (fraud monitoring, FX-normalized reporting) and what it demonstrates.

# 

# \## Architecture

# (Mermaid diagram goes here)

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

