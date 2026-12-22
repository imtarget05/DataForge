select event_date, currency_code, count(*) as row_count
from {{ source('warehouse', 'cdc_gold_daily_revenue') }}
group by event_date, currency_code
having count(*) > 1
