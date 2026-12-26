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
