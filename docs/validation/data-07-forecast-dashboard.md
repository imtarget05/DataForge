# DATA-07 — forecast evidence in the BI dashboard

## Local contract evidence, 26 Dec 2026

The revenue training report now contains rounded chronological holdout pairs
only when `train_forecast.main()` uses the repository's built-in deterministic
fixture with no input overrides. Reports trained from a caller-supplied frame,
CSV, daily rows, or database have no point-level series. The existing
`candidate_wape` and `baseline_wape` remain computed on the same unrounded
holdout predictions as before.

Authenticated `GET /v1/analytics/forecast` reads the promoted serving manifest
and returns the revenue target, source, validated WAPE metrics and at most 366
strictly ordered point pairs. It rejects pending models and malformed metrics
or points. It omits tracking URI, model URI, candidate path and run ID. The
dashboard shows the WAPE card and an actual-versus-forecast holdout chart only
for the deterministic fixture. With no promoted model, the existing revenue
and quality views continue to load and the forecast card reports unavailable.

The targeted in-process UI/manifest tests passed **8/8**:

```sh
PYTHONPATH=/private/tmp/df-g03-venv/lib/python3.12/site-packages \
MLFLOW_DISABLE_AGENT_HINT=1 \
/private/tmp/dataforge-mlflow3-review/bin/python -m unittest \
  tests.test_forecast_dashboard_contract tests.test_dashboard_pagination \
  tests.test_dashboard_shell -q
```

The curated Python 3.12 local contract suite passed **239/239** after adding
the dashboard route and chart. `tests.test_retraining_exporter_contract`
passed **14/14** with only its Mage decorators stubbed in memory. A full local
synthetic training run in temporary MLflow/artifact storage produced **40**
holdout points, retained `promotion_status=pending_approval`, and created no
serving manifest. An additional **13/13** retraining alert, label loader and
exporter redaction tests passed with only their Mage decorator import boundary
stubbed; the tests mock network/database calls. No model was promoted and no
service was started.

Hosted [DataForge run 51938337630](https://github.com/imtarget05/DataForge/actions/runs/51938337630)
at `d684776` passed **423/423** Python unit tests, Gold publication and all
four bounded/full/delete/retry Mage CLI checks on isolated PostgreSQL. The ML
lifecycle and public browser jobs passed. The Python job and overall workflow
remain red because the strict dependency audit reports 266 known
vulnerabilities in 12 packages from the pinned Mage chain; DATA-07 functional
checks passing does not close the supply-chain gate.

This is revenue holdout reporting on a synthetic fixture, not the open DATA-08
demand target. It does not establish real-data accuracy, deployed rendering,
live warehouse behavior, or production model quality.
