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
CSV files from checked synthetic fixtures. The later publisher section records
separate Mage/PostgreSQL evidence. No fixture or hosted test connects these
product-line rows to verified CommerceX source data.

## Dense daily demand target, contract v2

The demand mart now materializes one row for every product/date from that
product's first through last observed UTC order date. Missing dates within
that interval carry zero `ordered_units` and `distinct_orders`; cancelled
lines still contribute gross ordered quantity. The observed interval is not a
product lifecycle: the builder does not infer launch, retirement or inventory
availability outside those order dates. This dense target is suitable for
synthetic chronological evaluation, while a real demand source still needs
catalog lifecycle and point-in-time history contracts.

Because this changes demand grain and fills implicit dates, the publisher
identity is now `portfolio-star-v2`. The local Python 3.12.13 focused suite
passed **31/31** across mart construction, Mage adapters, publisher contracts,
dbt reconciliation SQL and authenticated route checks. Building the checked-in
synthetic fixture returned `PASS` with 16 date, 22 demand, 6 fact and 6 sales
rows (plus the unchanged customer, product, warehouse and inventory counts).
Hosted [run 51960948528](https://github.com/imtarget05/DataForge/actions/runs/51960948528)
at `233d9eb` passed **466/466** unit tests and the isolated PostgreSQL
Mage publication/replay/version-change step, including the authenticated API
and SQL reconciliation on the dense v2 mart. The disposable MLflow demand
candidate drill passed. The workflow remains red at the Mage dependency
audit, which reports 266 known vulnerabilities in 12 packages.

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

The dbt source catalog now includes the namespaced portfolio facts and current
mart views. Three singular SQL checks reconcile Sales metrics to order-line
facts, Customer metrics to order-line facts, and Demand units to Sales units
across currencies. Their in-process tests execute the SQL against builder
output, then corrupt each mart in turn and confirm its check returns a failure
row. A fourth contract test verifies that every dbt source name is included in
the isolated PostgreSQL harness's macro resolver. These are synthetic SQL
contract checks; the dbt CLI itself was not run.

The CI-only PostgreSQL harness has since been extended to execute these three
SQL checks, verify authenticated API reads against published rows, and publish
a changed second batch to check that current views ignore the prior snapshot.
Hosted [run 51947894129](https://github.com/imtarget05/DataForge/actions/runs/51947894129)
at `3beb61e` passed **454/454** unit tests and the isolated PostgreSQL step
reported `PASS portfolio Mage CLI replay, version change, authenticated API
and reconciliation SQL`. The step published the same fixture twice, then
published a changed discount as batch two; current sales revenue moved from
3,350 to 3,400 cents without counting the first batch twice. The API served
all four current mart datasets with a valid test token, returned 401 for a
wrong token and 404 for an unknown dataset. This is a hosted CI fixture run,
not a public deployment or connection to real CommerceX data. The workflow
as a whole remains red: `pip-audit` found 266 known vulnerabilities in 12
packages of the pinned Mage dependency chain.

## Local portfolio builder CLI rerun, 27 Dec 2026

Ran `scripts/build_portfolio_marts.py --output-dir <temporary-directory>`
with the checked-in synthetic order-line and inventory fixtures. It exited 0
and wrote all nine expected CSV outputs: `dim_customer` (3 rows), `dim_date`
(16), `dim_product` (2), `dim_warehouse` (2), `fact_sales_order_line` (6),
`mart_customer_analytics` (4), `mart_demand_daily` (22),
`mart_inventory_snapshot` (4), and `mart_sales_performance` (6). The temporary
directory was removed on exit. This verifies the documented local CLI and
fixture output shape; it does not add real-source, Mage/PostgreSQL, or deployed
BI evidence.

## Remaining acceptance boundary

DATA-06 remains **PARTIAL**: hosted CI verified synthetic publication through
the DataForge Mage/PostgreSQL path, but there is no verified order-line source
or reconciliation against real CommerceX data.
DATA-07 remains **PARTIAL**: the authenticated BI route read a published
snapshot in hosted CI, but the dashboard has not been exercised against a
deployed warehouse or real order-line source. DATA-08 now has a dense
synthetic target of gross booked units per UTC order date and product,
including cancelled lines and zero-demand dates within the observed product
interval. An isolated synthetic LinearRegression candidate was evaluated
chronologically against a seasonal-naive baseline and registered in temporary
local MLflow state with promotion pending. Its manifest declares gross ordered
units, a one-day rolling horizon, past-only feature cutoff and holdout date
bounds. Hosted [run 51949610990](https://github.com/imtarget05/DataForge/actions/runs/51949610990)
passed 462 unit tests and the disposable MLflow candidate drill: synthetic
baseline WAPE 3.00%, candidate WAPE 0.45%, with the registered version left
`pending_approval`. Demand promotion and an authenticated one-day prediction
route now have synthetic contract and isolated E2E evidence; the route has not
yet been hosted-verified. DATA-08 remains **PARTIAL** because there is no
approved real product-line source, real-label reconciliation, real-data model
approval or deployed serving evidence. The existing revenue model remains
separate. The hosted portfolio run recorded above exercised the earlier v1
sparse contract; the v2 hosted run is linked in the dense demand section
above. Neither hosted run establishes real product demand accuracy, deployment
persistence or a public full-stack demo.
