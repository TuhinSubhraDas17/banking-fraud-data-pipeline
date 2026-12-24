-- The daily mart must account for every fact row.
select mart_total, fact_total
from (
    select
        (select sum(txn_count) from {{ ref('mart_daily_fraud') }}) as mart_total,
        (select count(*) from {{ ref('stg_transactions') }}) as fact_total
)
where mart_total != fact_total