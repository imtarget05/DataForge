with fact as (
    select
        customer_key,
        currency_code,
        count(distinct case when status = 'paid' then order_id end)::bigint as paid_orders,
        sum(case when status = 'paid' then 1 else 0 end)::bigint as paid_lines,
        sum(paid_revenue_cents)::bigint as paid_revenue_cents,
        sum(case when status = 'cancelled' then 1 else 0 end)::bigint as cancelled_lines
    from {{ source('portfolio', 'current_fact_sales_order_line') }}
    group by customer_key, currency_code
), mart as (
    select customer_key, currency_code, paid_orders, paid_lines,
           paid_revenue_cents, cancelled_lines
    from {{ source('portfolio', 'current_mart_customer_analytics') }}
)
select
    coalesce(f.customer_key, m.customer_key) as customer_key,
    coalesce(f.currency_code, m.currency_code) as currency_code,
    f.paid_orders as fact_paid_orders,
    m.paid_orders as mart_paid_orders,
    f.paid_lines as fact_paid_lines,
    m.paid_lines as mart_paid_lines,
    f.paid_revenue_cents as fact_paid_revenue_cents,
    m.paid_revenue_cents as mart_paid_revenue_cents,
    f.cancelled_lines as fact_cancelled_lines,
    m.cancelled_lines as mart_cancelled_lines
from fact f
full outer join mart m using (customer_key, currency_code)
where f.paid_orders is null or m.paid_orders is null
   or f.paid_orders <> m.paid_orders
   or f.paid_lines <> m.paid_lines
   or f.paid_revenue_cents <> m.paid_revenue_cents
   or f.cancelled_lines <> m.cancelled_lines
