# Synthetic portfolio star-schema marts

`portfolio_marts.py` defines separate order-line and inventory snapshot input
contracts. The current booking CDC envelope has none of the product, customer,
warehouse, quantity or price fields needed for these marts, so no such fields
are inferred from it.

The pure builder emits `dim_date`, `dim_product`, `dim_customer`,
`dim_warehouse`, `fact_sales_order_line`, `mart_sales_performance`,
`mart_customer_analytics`, `mart_demand_daily` and
`mart_inventory_snapshot`. Sales and customer revenue retain currency in
their grain; paid order-line revenue is `quantity * unit_price_cents -
discount_cents`. Demand counts ordered quantity even if a line is later marked
cancelled. Inventory availability is `on_hand_quantity - reserved_quantity`.
Invalid IDs, duplicate line/snapshot grain, conflicting dimensions, negative
or oversized line amounts, signed-bigint aggregate overflow, unsupported
currency and ambiguous timestamps fail closed.

Local synthetic checks on 26 Dec 2026:

```sh
python3 -m unittest tests.test_portfolio_marts -v
python3 scripts/build_portfolio_marts.py --output-dir /private/tmp/dataforge-portfolio-marts-check
```

The seven tests passed. The CLI returned `PASS` with four dimensions, one fact
and four marts: 3 customer, 6 date, 2 product, 2 warehouse, 6 order-line, 4
customer analytics, 5 demand, 4 inventory and 6 sales rows. Outputs are local
CSV files from checked synthetic fixtures. The current code does not load
these marts into PostgreSQL, schedule them in Mage, apply warehouse access
control or connect them to real CommerceX order data. Those remain delivery
work before claiming an integrated enterprise warehouse.
