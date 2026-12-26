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
has only local evidence until the next run.
Neither number is a production accuracy claim. DATA-08 remains **PARTIAL**.
