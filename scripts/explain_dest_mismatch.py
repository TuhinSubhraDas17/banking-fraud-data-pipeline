"""Explain the destination-balance mismatches, using the full PaySim file.

Idea: the old balance moves row by row, but the new balance is the same for a whole
batch of rows. It is the balance after the account's last transaction in the batch.
"""
import argparse
from pathlib import Path

import duckdb

parser = argparse.ArgumentParser(description="Explain destination-balance mismatches")
parser.add_argument("--file", default="data/raw/PS_20174392719_1491204439457_log.csv")
args = parser.parse_args()
if not Path(args.file).exists():
    raise SystemExit(f"File not found: {args.file}")

con = duckdb.connect()
con.execute("SET threads = 4")
con.execute("SET memory_limit = '3GB'")

# after_row: the balance right after this one transaction. In PaySim a CASH_IN lowers
# the receiver's balance, and a balance never goes below zero.
con.execute(
    f"""
    CREATE TABLE tx AS
    SELECT row_number() OVER () AS row_id, type, nameDest, oldbalanceDest, newbalanceDest,
           greatest(oldbalanceDest + CASE WHEN type = 'CASH_IN' THEN -amount ELSE amount END, 0) AS after_row,
           type IN ('TRANSFER', 'CASH_OUT')
               AND abs(oldbalanceDest + amount - newbalanceDest) > 0.02 AS is_mismatch
    FROM read_csv('{args.file}', header = true)
    WHERE nameDest LIKE 'C%' OR nameDest LIKE 'M%'
    """
)

# A batch = rows of one account with the same new balance. It is explained when one row
# in the batch really ends at that balance.
con.execute(
    """
    CREATE TABLE explained AS
    SELECT row_id, is_mismatch,
           CASE
               WHEN oldbalanceDest = 0 AND newbalanceDest = 0 THEN 'receiver balance never updated'
               WHEN bool_or(abs(after_row - newbalanceDest) <= 0.05)
                    OVER (PARTITION BY nameDest, newbalanceDest) THEN 'new balance is the end of a batch'
               ELSE 'not explained'
           END AS reason
    FROM tx
    WHERE nameDest LIKE 'C%'
    """
)


def report(title: str, condition: str) -> None:
    rows = con.execute(
        f"""
        SELECT reason, count(*) AS n, round(100.0 * count(*) / sum(count(*)) OVER (), 1) AS pct
        FROM explained WHERE is_mismatch AND {condition}
        GROUP BY reason ORDER BY n DESC
        """
    ).fetchall()
    print(f"\n{title}: {sum(r[1] for r in rows):,} mismatches")
    for reason, n, pct in rows:
        print(f"  {pct:5.1f}%  {n:>9,}  {reason}")


report("Full file", "true")
report("Capstone sample (every 13th row)", "(row_id - 1) % 13 = 0")
