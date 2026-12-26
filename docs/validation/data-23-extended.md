# DATA-23 extended acceptance status

This note reconciles candidate promotion, approval and serving evidence. The
recorded E2Es use synthetic history and local disposable MLflow/artifact state;
they do not establish real-world forecast quality or production identity.

## Verified locally

- `tests/test_retraining_gate.py` verifies promotion blocks a candidate that
  ties or loses to baseline WAPE, rejects non-finite/negative/non-numeric
  metrics before lock or MLflow access, and waits for explicit approval even
  when candidate metrics beat baseline.
- The local approval endpoint denies analytics-only credentials, rejects a
  caller-supplied approver, checks configured admin identity and revision, and
  records a synthetic operator. `scripts/e2e_forecast_rollback.py` trains two
  candidates on a chronological synthetic split, checks prediction version/run
  identity, corrupts a manifest to fail readiness, then rolls back to the prior
  model and verifies prediction recovery. See `data-23-lifecycle.md`.
- Release export now validates manifest model/version/run/feature/date fields
  before MLflow lookup. Its in-process tests reject malformed identities and
  preserve existing output bytes.
- A separate loopback HTTP inference process was historically compared with
  the registry-backed application for one synthetic input per version. This is
  limited independent-process evidence, not Kubernetes serving evidence.
- Equal-metric and worse-metric manifest cases are exercised through direct
  and authenticated in-process promotion paths. A separate training E2E uses a
  synthetic step-decline series and verifies that the genuinely
  underperforming trainer result is rejected before registry or candidate
  artifact mutation. Hosted run
  [51913274440](https://github.com/imtarget05/DataForge/actions/runs/51913274440)
  passed the `ml-lifecycle` job with this case. This is negative quality-gate
  evidence, not a deployment E2E or production-data evidence.

## Still open

- Approval identity is a locally configured synthetic admin identity. External
  identity integration, operator membership governance, rotation and
  revocation remain unverified.
- The recorded independent-process comparison covers one input per version;
  arbitrary-input parity, process-restart behavior under load and cluster
  rollout/rollback are not proven.
- Synthetic temporal holdout metrics do not prove representative forecast
  quality, actual business labels or performance at production scale.
