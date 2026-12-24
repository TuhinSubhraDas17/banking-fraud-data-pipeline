-- One row per day. Days with very few transactions give noisy fraud rates,
-- so is_reportable marks days at or above the minimum volume (project var).
with daily as (
    select
        event_date,
        count(*) as txn_count,
        sum(case when is_fraud then 1 else 0 end) as fraud_count,
        round(sum(amount_eur), 2) as total_amount_eur,
        round(sum(case when is_fraud then amount_eur else 0 end), 2) as fraud_amount_eur
    from {{ ref('stg_transactions') }}
    group by event_date
)

select
    d.event_date,
    dt.day_name,
    dt.is_weekend,
    d.txn_count,
    d.fraud_count,
    round(100.0 * d.fraud_count / d.txn_count, 3) as fraud_rate_pct,
    d.total_amount_eur,
    d.fraud_amount_eur,
    d.txn_count >= {{ var('min_daily_transactions') }} as is_reportable
from daily d
join {{ ref('stg_dates') }} dt on dt.calendar_date = d.event_date
order by d.event_date