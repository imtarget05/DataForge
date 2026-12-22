select *
  from {{ ref('cdc_booking_state_reconciliation') }}
 where fact_revenue_cents is distinct from gold_revenue_cents
    or fact_paid_bookings is distinct from gold_paid_bookings
    or fact_cancelled_bookings is distinct from gold_cancelled_bookings
    or fact_source_events is distinct from gold_source_events
    or currency_code is null
    or currency_code not in ('USD','EUR')
