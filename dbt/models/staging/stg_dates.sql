select
    date_key,
    "date" as calendar_date,
    year,
    month,
    month_name,
    day,
    iso_week,
    day_of_week,
    day_name,
    is_weekend
from {{ source('gold', 'dim_date') }}