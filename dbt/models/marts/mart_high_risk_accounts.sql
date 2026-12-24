-- Sender accounts that either appear in a labelled fraud transaction or show the
-- "drain" pattern: a TRANSFER or CASH_OUT that empties the whole balance.
-- This is a rule-based watchlist, not a trained model.
with sender_activity as (
    select
        account_orig as account_id,
        count(*) as txn_count_sent,
        sum(case when is_fraud then 1 else 0 end) as fraud_txn_count,
        sum(
            case
                when txn_type in ('TRANSFER', 'CASH_OUT')
                     and old_balance_orig > 0
                     and new_balance_orig = 0
                     and abs(amount - old_balance_orig) <= 0.02
                then 1 else 0
            end
        ) as drain_txn_count,
        round(sum(amount_eur), 2) as total_sent_eur,
        max(event_ts) as last_txn_ts
    from {{ ref('stg_transactions') }}
    group by account_orig
)

select
    account_id,
    txn_count_sent,
    fraud_txn_count,
    drain_txn_count,
    total_sent_eur,
    last_txn_ts,
    case
        when fraud_txn_count > 0 and drain_txn_count > 0 then 'FRAUD_AND_DRAIN'
        when fraud_txn_count > 0 then 'FRAUD_ONLY'
        else 'DRAIN_ONLY'
    end as risk_reason
from sender_activity
where fraud_txn_count > 0 or drain_txn_count > 0