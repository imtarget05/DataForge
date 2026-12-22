# DATA-23 · Local forecast lifecycle

Run `.venv/bin/python -m scripts.e2e_forecast_rollback` from the repository root. Uses a synthetic daily series, disposable MLflow registry and monitoring database, and in-process WSGI requests.

- The first run logged the dataset digest and a chronological 156/40 split. Changing holdout revenue preserved all training features and the first holdout row's inputs. Later forecasts use already observed lagged values. This is one-day-ahead evaluation. Seasonal naive WAPE was 2.924% and linear regression WAPE was 0.411%.
- For both versions the promotion endpoint denied analytics credentials (401), an injected approver field (422), a changed report digest (409) and a stale alias (409). Admin requests returned 200. Predictions matched the expected run and version before and after promotion.
- Corrupting the local manifest run ID caused readiness and prediction to return 503. Unauthenticated rollback returned 401. Authorized rollback from v2 to v1 recorded an audit entry, cleared one monitoring window and restored successful prediction with the original run ID.

Both versions were trained on the same fixture. The configured local operator is synthetic. This does not establish production identity, a negative quality-gate deployment test, real traffic, cross-process serving or Kubernetes rollback.
