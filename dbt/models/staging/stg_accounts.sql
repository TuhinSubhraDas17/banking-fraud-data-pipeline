select
    account_id,
    account_type,
    first_seen_ts,
    last_seen_ts,
    txn_count_sent,
    txn_count_received,
    total_sent_eur,
    total_received_eur,
    fraud_txn_count,
    is_ever_in_fraud
from {{ source('gold', 'dim_account') }}