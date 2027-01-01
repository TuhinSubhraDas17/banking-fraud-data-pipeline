# Progress log


## Day 1 (Dec 20): Setup

- Toolchain verified (Git, Python 3.12, Java 17, Docker with WSL2).
- Repo scaffolded and pushed; README skeleton and architecture diagram live.
- PaySim downloaded; 5k-row sample committed, larger samples kept local.

## Day 2 (Dec 21): Raw and bronze

- Local S3-compatible store running in Docker Compose.
- FX rates fetched from the Frankfurter API and landed untouched in raw/.
- Bronze layer: explicit schema, event timestamps from PaySim steps, ingest metadata, Parquet partitioned by event_date.
- Sample fix: first-N-rows covered only one day, so switched to every 13th row (489,433 rows across 31 days).

## Day 3 (Dec 22): Silver

- Silver: dedupe, transaction_id hash, EUR conversion with weekend/holiday FX forward-fill, hard rules to quarantine, soft rules flagged.
- First run flagged 59.4% sender-balance mismatches. Investigated by transaction type and opening balance.
- Cause: the simulator floors balances at zero when the amount exceeds the balance. Split into orig_balance_floored (56.6%) and orig_balance_mismatch (3 rows); widened rounding tolerance to 0.02.
- 4.2% destination-balance mismatches remain unexplained (open item).
- 10 unit tests pass. Evidence in docs/evidence/.

## Day 4 (Dec 23): Gold

- Star schema: fct_transactions (489,433 rows, 31 daily partitions), dim_account (861,070 accounts, derived from transactions), dim_date (31 days), dim_currency (6).
- Seven reconciliation checks run before any write; a failed check stops the job. All pass.
- Cross-check: fraud appears only in TRANSFER (341) and CASH_OUT (318), matching silver's 659.
- 15 unit tests pass. Daily fraud marts deferred to dbt (Day 5).

## Day 5 (Dec 24): dbt on DuckDB

- Loader script copies gold Parquet from the local S3 store into a DuckDB raw schema; counts match gold exactly (489,433 / 861,070 / 31 / 6).
- dbt project: 3 staging views, 2 marts (mart_daily_fraud, mart_high_risk_accounts) and 25 tests, including 2 singular tests. dbt build: PASS=30 WARN=0 ERROR=0.
- Daily mart: 31 days, 29 reportable (minimum 500 transactions per day). The two excluded days have 21 and 83 transactions (fraud rate 100% and 28.9%), so the volume rule keeps them out of the headline numbers.
- Watchlist: 659 accounts (641 fraud plus drain pattern, 18 fraud only, 0 drain only). In PaySim the drain pattern coincides with the fraud label, so the list does not surface unlabelled accounts. Documented as a limitation, not a detection result.
- Open: 4.2% destination-balance mismatches from Day 3 are still unexplained.

## Day 8 (Dec 27): Airflow

- Airflow DAG `fraud_pipeline` runs bronze, silver, gold, the DuckDB load and dbt build, each in its own container (DockerOperator). All five tasks green, triggered by hand.
- Problem: gold hit its 20-minute timeout while writing. Silver had 5,866 small files (141 MB), about 200 per event_date.
- Fix: repartition by event_date before the silver and gold writes, and spark.sql.shuffle.partitions lowered from 200 to 8. Silver now has 31 files. Run on their own, silver took 143 seconds and gold 93 seconds.
- Spark is limited to 4 CPUs in the DAG, because using all 8 made the laptop unusable.
- Failure test: silver was given an unknown currency. It failed after three tries and the later tasks did not run. After the fix, silver and its downstream tasks were cleared and went green without rerunning bronze.
- Evidence in docs/evidence/ (day08_*).

## Day 9 (Dec 28): Snowflake load

- Database `CAPSTONE` with a `RAW` schema, an internal stage and four tables. SQL is in infra/snowflake/.
- A service user signs in with a key pair. Its role, `capstone_loader`, can only use the capstone objects and one warehouse. The private key stays outside the repo.
- `scripts/load_gold_to_snowflake.py` writes each gold table to one Parquet file, uploads it with PUT, then runs DELETE and COPY INTO in one transaction. A failed load rolls back and a rerun does not create duplicates.
- event_date exists only in the lake folder names, so the script adds it back as a column before the upload.
- Row counts match gold in all four tables (489,433 / 861,070 / 31 / 6), also after a second run.

## Day 11 (Dec 30): dbt on Snowflake and the full DAG

- The same dbt project now runs on two targets: `dev` (DuckDB) and `snowflake`. Results go to a separate `ANALYTICS` schema. dbt build on Snowflake: PASS=30 WARN=0 ERROR=0.
- One model needed a change: the quoted column "date" became date, because quoted names are case-sensitive in Snowflake.
- The marts have 31 and 659 rows, the same as in DuckDB.
- The Airflow DAG has two new tasks, `load_snowflake` and `dbt_snowflake`. After gold it splits into a DuckDB branch and a Snowflake branch, so a failure in one does not stop the other.
- The key reaches the containers through a read-only Docker volume, not through an image.
- Full run: 7 tasks green in 6 min 20 s, triggered by hand. The Snowflake load took 72 seconds and dbt on Snowflake 21 seconds.
- Open: 4.2% destination-balance mismatches from Day 3 are still unexplained.
- Evidence in docs/evidence/ (day09_* and day11_*).

## Day 12 (Dec 31): CI and Snowflake fraud alerts

- Every push to main and every pull request now builds both Docker images, runs the 15 unit tests, builds small gold tables from the 5k sample, runs the 7 gold checks, loads DuckDB and runs dbt build.
- CI uses the real silver and gold functions with a fixed exchange rate, so it needs no S3 store, no API call and no Snowflake keys.
- Test gap found: a wrong weekend rule (Friday and Saturday) passed all tests, because only Thursday and Saturday were checked. Added checks for Sunday and Friday.
- Proved it on a pull request: CI went red with the wrong rule and green after the fix.
- Snowflake fraud alerts: an append-only stream on `raw.fct_transactions` and a task that starts when the stream has data (no schedule). The task merges fraud rows into `alerts.fraud_alerts`.
- First load created 659 alerts, one per fraud transaction. A second load of the same data started the task again and added none, because the MERGE inserts only new transaction ids.
- Evidence in docs/evidence/ (day12_*).

## Day 13 (Jan 1): Destination-balance mismatch explained

- The open item from Day 3 (20,679 flagged rows, 4.2% of the sample) is now mostly explained.
- Cause: in PaySim the old balance moves row by row, but the new balance is the same for a whole batch of rows. It is the balance after the account's last transaction in the batch, so old balance + amount matches the new balance only at the end of a batch.
- Checked on the full PaySim file with `scripts/explain_dest_mismatch.py`, because the sample keeps only every 13th row and breaks the batches.
- Result for the sample's 20,679 rows: 90.8% batch balance, 2.3% receiver balance never updated, 6.9% not explained (1,435 rows, 0.3% of all transactions).
- Decision: keep the soft flag and document it. The rows are valid, so nothing is dropped or corrected.
- Evidence in docs/evidence/ (day13_*).
