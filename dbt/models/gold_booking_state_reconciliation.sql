with fact_daily as (
    select
        date_key as event_date,
        currency_code,
        sum(case when booking_status = 'paid' then amount_cents else 0 end)::bigint as revenue_cents,
        sum((booking_status = 'paid')::int)::integer as paid_bookings,
        sum((booking_status = 'cancelled')::int)::integer as cancelled_bookings,
        sum(source_events)::integer as source_events
    from {{ source('warehouse', 'fact_booking_state') }}
    group by date_key, currency_code
),
gold as (
    select event_date, currency_code, revenue_cents, paid_bookings, cancelled_bookings, source_events
    from {{ source('warehouse', 'gold_daily_revenue') }}
)
select
    coalesce(f.event_date, g.event_date) as event_date,
    coalesce(f.currency_code, g.currency_code) as currency_code,
    f.revenue_cents as fact_revenue_cents,
    g.revenue_cents as gold_revenue_cents,
    f.paid_bookings as fact_paid_bookings,
    g.paid_bookings as gold_paid_bookings,
    f.cancelled_bookings as fact_cancelled_bookings,
    g.cancelled_bookings as gold_cancelled_bookings,
    f.source_events as fact_source_events,
    g.source_events as gold_source_events
from fact_daily f
full outer join gold g using (event_date, currency_code)
