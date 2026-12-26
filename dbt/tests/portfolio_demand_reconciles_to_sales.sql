with sales as (
    select date_key, product_key, sum(ordered_units)::bigint as ordered_units
    from {{ source('portfolio', 'current_mart_sales_performance') }}
    group by date_key, product_key
), demand as (
    select date_key, product_key, ordered_units
    from {{ source('portfolio', 'current_mart_demand_daily') }}
)
select
    coalesce(s.date_key, d.date_key) as date_key,
    coalesce(s.product_key, d.product_key) as product_key,
    s.ordered_units as sales_ordered_units,
    d.ordered_units as demand_ordered_units
from sales s
full outer join demand d using (date_key, product_key)
where s.ordered_units is null or d.ordered_units is null
   or s.ordered_units <> d.ordered_units
