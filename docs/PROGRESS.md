\# Progress log



\## Day 1 (Dec 20): Setup

\- Toolchain verified (Git, Python 3.12, Java 17, Docker with WSL2).

\- Repo scaffolded and pushed; README skeleton and architecture diagram live.

\- PaySim downloaded; 5k-row sample committed, larger samples kept local.



\## Day 2 (Dec 21): Raw and bronze

\- Local S3-compatible store running in Docker Compose.

\- FX rates fetched from the Frankfurter API and landed untouched in raw/.

\- Bronze layer: explicit schema, event timestamps from PaySim steps, ingest metadata, Parquet partitioned by event\_date.

\- Sample fix: first-N-rows covered only one day, so switched to every 13th row (489,433 rows across 31 days).



\## Day 3 (Dec 22): Silver

\- Silver: dedupe, transaction\_id hash, EUR conversion with weekend/holiday FX forward-fill, hard rules to quarantine, soft rules flagged.

\- First run flagged 59.4% sender-balance mismatches. Investigated by transaction type and opening balance.

\- Cause: the simulator floors balances at zero when the amount exceeds the balance. Split into orig\_balance\_floored (56.6%) and orig\_balance\_mismatch (3 rows); widened rounding tolerance to 0.02.

\- 4.2% destination-balance mismatches remain unexplained (open item).

\- 10 unit tests pass. Evidence in docs/evidence/.



\## Day 4 (Dec 23): Gold

\- Star schema: fct\_transactions (489,433 rows, 31 daily partitions), dim\_account (861,070 accounts, derived from transactions), dim\_date (31 days), dim\_currency (6).

\- Seven reconciliation checks run before any write; a failed check stops the job. All pass.

\- Cross-check: fraud appears only in TRANSFER (341) and CASH\_OUT (318), matching silver's 659.

\- 15 unit tests pass. Daily fraud marts deferred to dbt (Day 5).

