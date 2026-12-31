# 2. Replace each Snowflake table in one transaction

**Status:** accepted

## Context

Gold is rebuilt in full on every run. `COPY INTO` adds rows and does not overwrite, so loading twice would create duplicates.

## Decision

For each table, the load runs `DELETE` and `COPY INTO` in one transaction, then compares the row count with the lake.

## Why

- `DELETE` before the copy avoids duplicates when the load is rerun.
- The transaction protects against a failure between the two steps. If the copy fails, the delete is rolled back and the old rows stay. Readers never see an empty or half-loaded table.

## Trade-offs

- Every run reloads the whole table. That is fine for about 490,000 rows. A much larger table would need an incremental load, for example a `MERGE` of new days only.
- Each table has its own transaction, so for a short time one table can be newer than another.
