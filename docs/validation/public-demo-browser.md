# DataForge public demo browser smoke, 26 Dec 2026

Run `npm ci --prefix scripts/browser-demo --ignore-scripts --no-audit --no-fund`
and `npm --prefix scripts/browser-demo test` with Node 24 and Chrome. Set
`PUBLIC_DEMO_URL=https://dataforge-lab-tan.pages.dev` to repeat against the
deployed Pages URL. Without that variable, the test serves only `public-demo/`
on a random loopback port.

Both local and public URL runs passed. Chrome added a late transaction,
reconciled four waiting records, reran reconciliation without increasing the
total, verified session persistence after reload, downloaded CSV, switched
currency, reset the fixture, and checked the mobile viewport for horizontal
overflow and uncaught page errors. Hosted
[DataForge CI run 51929793118](https://github.com/imtarget05/DataForge/actions/runs/51929793118)
at `e95859e` passed `public-demo-browser`; the core Python dependency audit
remains an independent release gate.

The Pages app is a browser-only synthetic simulation. Its JavaScript rules
and session storage are separate from Mage, Kafka, PostgreSQL, dbt and the
authenticated analytics API. The downloaded CSV is generated in the browser.
This smoke test does not establish warehouse persistence, scheduler firing,
CDC recovery or production data quality.

## Public D1 API follow-up, 27 Dec 2026

The browser-only description above applies to the earlier UI smoke. The
deployed site now also has a Pages Function backed by D1 for a separate
synthetic ledger slice. Ran
`EDGE_DEMO_URL=https://dataforge-lab-tan.pages.dev node scripts/edge_demo_smoke.mjs`
against the public URL: PASS. The script checked invalid input and origin
denial, late-event addition, deduplicated reconciliation, a later persisted
read, session isolation, and reset. This is independent of Mage/Kafka/Gold;
it does not prove scheduled pipeline or warehouse persistence. Hosted
[run 52069348832](https://github.com/imtarget05/DataForge/actions/runs/52069348832)
passed functional jobs but failed the enforced core Mage dependency audit.
The same public URL passed Chrome browser smoke again on 27 Dec 2026:
late event, replay, reload persistence, CSV, currency switch, reset, and
mobile layout.
