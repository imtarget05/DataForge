# No-cost hosting decision, updated 27 Dec 2026

The separate public URL, <https://dataforge-lab-tan.pages.dev/>, now serves a
Pages Function backed by a private D1 database. It accepts only synthetic
reconciliation sessions and does not host Mage, Kafka, Debezium, PostgreSQL,
MLflow or the authenticated Gold analytics API. The owner confirmed the
Cloudflare account is on Workers Free. The new D1 database is the account's
fourth, within the documented Free limit of ten. Pages Functions share the
Workers Free request cap and D1 Free stops reads/writes at its daily cap;
see [D1 pricing](https://developers.cloudflare.com/d1/platform/pricing/) and
[Pages Functions pricing](https://developers.cloudflare.com/pages/functions/pricing/).

The local Compose stack requires PostgreSQL configured for CDC, Kafka, and
Debezium. Render's [Free plan documentation](https://render.com/docs/free)
says that Free web services spin down after 15 minutes and lose local files,
Free Postgres expires after 30 days without backups, and a workspace has only
one Free Postgres and one Free Key Value instance. Free web services cannot
receive private network traffic. Existing active Free web services share the
workspace's 750 monthly Free instance hours. Supplementary bandwidth/build
usage may be billed when a payment method is configured; payment and
spend-limit state have not been verified here.

Do not equate a single Free web service with the CDC, warehouse, ML and
recovery stack. Its lack of durable local storage and the unverified billing
state prevent this route from satisfying the current full-stack demo gates.
Hosted CI verifies synthetic Mage/PostgreSQL behavior independently. The Pages
URL demonstrates a live API and database for a narrower quality/reconciliation
slice; it does not satisfy the full Mage/CDC deployment gate.

A separate [read-only analytics entry point](validation/public-analytics-entrypoint.md)
now runs locally with a minimal, independently audited dependency set. It
still needs a durable private warehouse and a verified no-charge hosting path
before its URL can be published as a full-stack CV demo.

The [API+D1 edge slice](validation/edge-demo-d1.md) passed local and public
URL checks using synthetic transactions. It must be described separately
from the local Gold-backed analytics service.
