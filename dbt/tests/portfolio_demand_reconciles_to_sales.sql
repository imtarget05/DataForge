with sales as (
    select date_key, product_key, sum(ordered_units)::bigint as ordered_units
    from {{ source('portfolio', 'current_mart_sales_performance') }}
    group by date_key, product_key
), bounds as (
    select product_key, min(date_key) as first_date, max(date_key) as last_date
    from sales group by product_key
), expected as (
    select calendar.date_key, bounds.product_key,
           coalesce(sales.ordered_units, 0) as ordered_units
    from bounds
    join {{ source('portfolio', 'current_dim_date') }} calendar
      on calendar.date_key between bounds.first_date and bounds.last_date
    left join sales on sales.date_key = calendar.date_key
                   and sales.product_key = bounds.product_key
), demand as (
    select date_key, product_key, ordered_units
    from {{ source('portfolio', 'current_mart_demand_daily') }}
)
select
    coalesce(e.date_key, d.date_key) as date_key,
    coalesce(e.product_key, d.product_key) as product_key,
    e.ordered_units as expected_ordered_units,
    d.ordered_units as demand_ordered_units
from expected e
full outer join demand d using (date_key, product_key)
where e.date_key is null or d.date_key is null
   or e.ordered_units <> d.ordered_units
