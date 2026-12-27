# DATA-08 daily demand candidate

The separate `DataForgeDailyDemand` target is gross `ordered_units` per UTC
date and product, including cancelled order lines. `portfolio-star-v2` fills
zero-order dates only between a product's first and last observed order dates.
This does not establish catalog launch/retirement dates or point-in-time
CommerceX source history.

`train_demand_forecast.py` requires one product and at least 60 consecutive
daily labels. It rejects gaps, duplicate dates, invalid or negative units,
and mixed products. Features use earlier complete days only: day index, day of
week, lag 1, lag 7 and weekly delta. It scores a rolling **one-day-ahead**
chronological holdout against a seasonal lag-7 baseline. Each later holdout
prediction may use labels observed on earlier holdout dates; the result is not
a multi-day forecast from one frozen origin.

In an isolated MLflow environment:

```sh
python -m train_demand_forecast --synthetic-fixture --artifacts-dir /tmp/dataforge-demand-check
python -m train_demand_forecast --database-url "$DATAFORGE_DATABASE_URL" \
  --product-key 1 --artifacts-dir /tmp/dataforge-demand-check
```

The PostgreSQL command reads the **current** demand mart in a read-only
transaction with a 5-second statement timeout. The checked-in order-line
fixture has fewer than 60 days per product, so it correctly cannot train a
candidate from that mart. The 120-day training fixture is explicitly
synthetic. Its candidate is registered only when holdout WAPE is strictly
below the seasonal baseline; it remains `pending_approval`.

The offline operator command requires an observed champion alias revision,
a reviewer identity and the exact SHA-256 digest of the reviewed candidate:

```sh
python -m scripts.promote_demand_candidate /path/to/candidates/RUN_ID.json \
  --approved-by reviewer@example.test --expected-current-alias none \
  --acceptance-report-ref sha256:REVIEWED_CANDIDATE_DIGEST
```

Promotion reuses the existing alias-revision lock, metric gate, immutable
candidate identity check, compensation and audit record. It writes a separate
`demand_model.json` and a `DataForgeDailyDemand` champion alias. A CLI string
does not establish a trusted approver; production use still needs an identity
provider, an independently reviewed acceptance report, serving validation,
rollback drill and real labels. The synthetic E2E rejects missing approval,
wrong digest and stale alias revision before committing a synthetic approval.

The authenticated `POST /v1/predict/demand` route accepts only a product key,
target date, history start/end dates and exactly 14 integer daily labels. It
requires the 14-day history window to be consecutive and the target to follow
it by one day, checks the product and history against a promoted manifest,
verifies the registered MLflow run identity, and returns 503 when a valid
promoted model is unavailable. Its feature vector follows the training lag-1,
lag-7, weekly-delta and day-index contract. `/readyz/demand` loads and verifies
the promoted model before reporting ready. Model loading shares the promotion
lock and rechecks the manifest before registry access. Demand request, feature
and API tests passed **26/26** with synthetic manifests/models. No service was
started.

Hosted [run 51949610990](https://github.com/imtarget05/DataForge/actions/runs/51949610990)
verified the candidate drill: baseline WAPE 3.00%, candidate WAPE 0.45% on the
deterministic fixture. The later promotion E2E passed locally in an isolated
temporary MLflow registry; it also seeded a revenue manifest and confirmed
that demand promotion leaves it byte-for-byte unchanged. Hosted
[run 51975796609](https://github.com/imtarget05/DataForge/actions/runs/51975796609)
passed **470/470** unit tests, the isolated demand promotion gate, the
portfolio Mage/PostgreSQL step, and the browser demo job. The full workflow
still fails its strict dependency audit: 266 advisories in 12 Mage-chain
packages. The revenue-manifest sentinel was added after that hosted run and
has only local evidence until the next run. The promoted-model WSGI demand
prediction call passed in the same isolated local E2E on the next synthetic
fixture date, and `/readyz/demand` returned ready after registry identity
verification. Hosted CI has not covered the serving route or sentinel yet.
Neither number is a production accuracy claim. DATA-08 remains **PARTIAL**.

## Gold-backed one-day inference, 27 Dec 2026

`POST /v1/predict/demand/gold` accepts an authenticated JSON product key only.
It reads the 14 latest dates for that product from
`dataforge_portfolio.current_mart_demand_daily` using a bound SQL parameter,
read-only transaction and statement timeout. It requires consecutive dates,
nonnegative integer units, a history end at least as recent as the promoted
model's last observed date, and the model's product key. The next-day target
and feature vector are derived on the server. The response names the Gold
source, history end, target date, model version and run ID; it does not return
raw history. Invalid or unavailable Gold history returns 503 without a
prediction. The existing caller-supplied synthetic route remains separate.

A disposable PostgreSQL 16 drill passed authentication denial, product scope,
Gold query, prediction, stable replay and a missing-day rejection. The Python
suite passed **489/489** tests and the separate MLflow demand promotion E2E
still passed. The PostgreSQL drill uses a synthetic view and a stub prediction
model; the MLflow drill uses the actual registered model with supplied fixture
history. Hosted CI for the combined change is pending. Neither drill proves
real-label accuracy, a multi-host service or a public full-stack deployment.

Hosted [run 52035564483](https://github.com/imtarget05/DataForge/actions/runs/52035564483)
for `a74da5d` passed **489/489** Python tests, the new Gold-backed demand API
drill against disposable PostgreSQL, Mage Gold and portfolio mart publication,
ML lifecycle and the public browser demo. The workflow result remains failed
only at the enforced dependency audit. The Gold drill used synthetic rows and
a stub prediction model; real labels and hosted full-stack service remain open.

The FastAPI surface now forwards the Gold POST to the same WSGI contract,
limits the request body to 128 bytes, rejects duplicate authorization headers,
and persists an outcome audit. Focused ASGI and WSGI tests passed **10/10**.
The disposable PostgreSQL drill also passed locally with FastAPI against the
same synthetic Gold fixture: wrong token and product denied, prediction and
replay stable, missing day rejected. It used a temporary PostgreSQL 16
container on loopback port 55476 and a test-only URL validator substitution
to preserve the CI fixture identity guard. The container was removed after
the drill. Hosted [run 52036926313](https://github.com/imtarget05/DataForge/actions/runs/52036926313)
at `f06abe1` passed the full Python suite, the FastAPI/Gold drill on isolated
PostgreSQL, Gold/Mage publication, ML lifecycle and browser jobs. Its overall
result remains failed solely at the enforced Mage dependency `pip-audit` step.
