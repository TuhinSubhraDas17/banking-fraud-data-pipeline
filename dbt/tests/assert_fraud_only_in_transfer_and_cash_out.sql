-- Day 3 finding as a permanent test: fraud labels exist only on TRANSFER and CASH_OUT.
-- Returns the offending rows; zero rows means the test passes.
select transaction_id, txn_type
from {{ ref('stg_transactions') }}
where is_fraud
  and txn_type not in ('TRANSFER', 'CASH_OUT')