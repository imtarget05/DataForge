with fact as (
    select
        date_key,
        product_key,
        currency_code,
        sum(quantity)::bigint as ordered_units,
        sum(paid_quantity)::bigint as paid_units,
        sum(paid_revenue_cents)::bigint as revenue_cents,
        count(distinct case when status = 'paid' then order_id end)::bigint as paid_orders,
        sum(case when status = 'cancelled' then 1 else 0 end)::bigint as cancelled_lines
    from {{ source('portfolio', 'current_fact_sales_order_line') }}
    group by date_key, product_key, currency_code
), mart as (
    select date_key, product_key, currency_code, ordered_units, paid_units,
           revenue_cents, paid_orders, cancelled_lines
    from {{ source('portfolio', 'current_mart_sales_performance') }}
)
select
    coalesce(f.date_key, m.date_key) as date_key,
    coalesce(f.product_key, m.product_key) as product_key,
    coalesce(f.currency_code, m.currency_code) as currency_code,
    f.ordered_units as fact_ordered_units,
    m.ordered_units as mart_ordered_units,
    f.paid_units as fact_paid_units,
    m.paid_units as mart_paid_units,
    f.revenue_cents as fact_revenue_cents,
    m.revenue_cents as mart_revenue_cents,
    f.paid_orders as fact_paid_orders,
    m.paid_orders as mart_paid_orders,
    f.cancelled_lines as fact_cancelled_lines,
    m.cancelled_lines as mart_cancelled_lines
from fact f
full outer join mart m using (date_key, product_key, currency_code)
where f.ordered_units is null or m.ordered_units is null
   or f.ordered_units <> m.ordered_units
   or f.paid_units <> m.paid_units
   or f.revenue_cents <> m.revenue_cents
   or f.paid_orders <> m.paid_orders
   or f.cancelled_lines <> m.cancelled_lines
