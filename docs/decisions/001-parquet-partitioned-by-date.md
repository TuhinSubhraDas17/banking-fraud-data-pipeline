# 1. Store the lake as Parquet, partitioned by event_date

**Status:** accepted

## Context

Most questions about this data are about a day or a range of days, such as "how much fraud was there on 5 January?". With one big CSV, Spark has to read every row to answer them.

## Decision

Bronze, silver and the gold fact table are Parquet, split into one folder per `event_date`.

## Why

- A filter on the date reads only the matching folders, so less data is processed.
- Parquet stores data by column, so a query reads only the columns it needs. It also keeps the data types, which CSV does not.

## Trade-offs

- Too many small files make reads slow. Silver once had 5,866 files and gold hit its 20-minute timeout. Silver and gold now repartition by `event_date` before writing, which gives one file per day.
- `event_date` is stored only in the folder name, so the Snowflake load has to add it back as a column.
