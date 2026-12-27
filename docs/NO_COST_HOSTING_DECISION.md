# No-cost hosting decision, 26 Dec 2026

The separate public URL, <https://dataforge-lab-tan.pages.dev/>, returned HTTP
200 on 26 Dec 2026. Its checked-in `public-demo/` code runs a synthetic browser
interaction. It does not host Mage, Kafka, Debezium, PostgreSQL, MLflow, or the
authenticated analytics API.
Cloudflare's [Pages pricing](https://developers.cloudflare.com/pages/functions/pricing/)
states that static asset requests do not invoke Functions and are free and
unlimited; this demo currently has no Pages Functions.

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
Hosted CI verifies synthetic Mage/PostgreSQL behavior; the Pages URL remains a
browser interaction preview.

A separate [read-only analytics entry point](validation/public-analytics-entrypoint.md)
now runs locally with a minimal, independently audited dependency set. It
still needs a durable private warehouse and a verified no-charge hosting path
before its URL can be published as a full-stack CV demo.

An [API+D1 edge slice](validation/edge-demo-d1.md) now passes local Pages
Function and browser checks using synthetic transactions. Remote deployment
waits for verification that this account is on Workers Free; its OAuth scope
cannot read subscription details. This slice does not run Mage or CDC and
must be described separately from the local Gold-backed analytics service.
