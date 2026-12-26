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

The eight tests passed. The CLI returned `PASS` with four dimensions, one fact
and four marts: 3 customer, 6 date, 2 product, 2 warehouse, 6 order-line, 4
customer analytics, 5 demand, 4 inventory and 6 sales rows. Outputs are local
CSV files from checked synthetic fixtures. The current code does not load
these marts into PostgreSQL, schedule them in Mage, apply warehouse access
control or connect them to real CommerceX order data. Those remain delivery
work before claiming an integrated enterprise warehouse.

Hosted [DataForge run 51944514536](https://github.com/imtarget05/DataForge/actions/runs/51944514536)
at `ae3fc37` passed **435/435** Python unit tests, including the eight mart
contract tests. The isolated PostgreSQL Gold/Mage fixture, ML lifecycle and
browser jobs passed. The workflow remains red because the strict dependency
audit reports 266 known vulnerabilities in 12 packages from the pinned Mage
chain. This hosted run tests the pure mart builder; the Gold/Mage fixture is
for the separate booking CDC mart, not publication of these synthetic
order-line marts.

## PostgreSQL publisher follow-up, 26 Dec 2026

The new Mage graph has separate order-line and inventory CSV loaders, one
transformer and an exporter. The exporter writes a complete snapshot under
`dataforge_portfolio`, records a content-addressed batch ID, and exposes
`current_*` views. It checks actual row counts for all nine tables in the
same transaction; incomplete inserts fail and roll back. Publisher connections
are closed explicitly after commit or rollback.

Nine local pipeline/exporter contract tests passed with only Mage decorators
stubbed. A real PostgreSQL drill used a uniquely named disposable database in
the local container. Publishing the synthetic fixture twice kept one batch;
changing one discount published a second batch. `current_mart_sales_performance`
kept six rows while revenue changed from **3,350** to **3,400** cents. The
disposable database was dropped after the passing rerun. This verifies direct
publisher behavior, not a production warehouse. Hosted CI on commit `33113d9`
([run 51946245952](https://github.com/imtarget05/DataForge/actions/runs/51946245952))
passed 451 unit tests, the isolated PostgreSQL Mage CLI graph publication and
idempotent replay, ML lifecycle, and public demo browser checks. The overall
workflow remains red because its pinned Mage dependency audit reports known
vulnerabilities; that release gate is still open.

The authenticated BI app now has a portfolio-mart selector backed by
`GET /v1/analytics/portfolio-marts?dataset=<allowlisted-name>&limit=<1..100>`.
It reads only fixed `dataforge_portfolio.current_*` views, sets the PostgreSQL
transaction read-only, applies the configured statement timeout, and fails
closed if the database is not configured. The response identifies the
`portfolio-star-v1` schema contract; the checked-in default files remain
synthetic fixtures. In-process tests cover auth, dataset
allowlisting, bounded limits, injection rejection, read-only query shape and
missing-database behavior; the UI has not been exercised against a deployed
warehouse in this session.

## Remaining acceptance boundary

DATA-06 remains **PARTIAL** until this shape is published through the DataForge
Mage/warehouse path and reconciled against a verified order-line source.
DATA-07 remains **PARTIAL**: the authenticated BI route and dashboard view are
implemented, but this session has not verified them against a deployed
warehouse or live published mart snapshot. DATA-08 now has a defined synthetic target of
gross booked units per UTC order date and product, including cancelled lines;
it remains **PARTIAL** because no demand model, chronological benchmark,
MLflow candidate or serving contract exists for that target. The existing
revenue model remains separate.
