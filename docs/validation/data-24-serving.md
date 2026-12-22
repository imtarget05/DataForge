# DATA-24 · Forecast serving

## Local evidence

Run `.venv/bin/python -m scripts.e2e_forecast_rollback` and `.venv/bin/python -m unittest discover -s tests`. Both approved MLflow versions were exported from a disposable registry after checking champion identity, approval tags, WAPE and the trained linear feature order. Only weights, intercept, feature metadata and run identity enter the bundle. The export command must only consume trusted local manifests and registry artifacts. A digest checks integrity against a separately supplied value and does not authenticate a publisher.

Separate loopback HTTP processes matched the registry-backed application's full prediction JSON on one synthetic input per version. Unauthorized requests returned 401 and invalid input returned 422. A deliberately wrong digest emitted forecast_release_rejected, left health at 200 and returned 503 for readiness and authorized inference. Responses carried request IDs matching structured logs. Both versions used the same training fixture. Rounding parity on arbitrary inputs is unproven.

371 local tests passed including manifest rendering for two versioned bundles. The rendered ConfigMaps are immutable. Model and identity references change together. Static assertions cover the internal Service selector, probes, limits and zero unavailable rolling strategy.

## Local kind release procedure

Only use a dedicated authorized local kind cluster. No kind cluster was running at inspection. No cloud context was used. From the repository root, export a trusted promoted manifest to a new file and keep the returned digest with the release record.

```sh
digest=$(.venv/bin/python -m scripts.export_forecast_release "$manifest" "$bundle") || exit 1
image="dataforge-forecast:$release_tag"
.venv/bin/python infra/forecast/render.py "$bundle" "$digest" "$image" > "$release_yaml" || exit 1
docker build -t "$image" infra/forecast
kind load docker-image "$image" --name dataforge-demo
kubectl --context kind-dataforge-demo -n dataforge apply -f "$release_yaml"
kubectl --context kind-dataforge-demo -n dataforge rollout status deployment/forecast --timeout=150s
```

Use a unique image tag for each build. Provision namespace dataforge and Secret forecast-auth with key token privately before applying. Keep previous images and immutable ConfigMaps for rollback. Verify through an internal port forward with both missing and valid credentials. Compare the run ID, model version and prediction with the source. Repeat with a new approved version, then inject an incorrect expected digest in a test revision. Check that old ready endpoints remain available and the rejection alert reaches the configured monitoring receiver. Undo to the last verified revision with kubectl rollout undo using explicit context, namespace and --to-revision. Recheck predictions and logs.

**Local Docker verification.** Built the pinned image with Docker networking disabled during build steps. The command below exercised four containers with two approved MLflow versions, digest rejection and rollback from version 2 to 1. Checks covered non-root UID 10001, read-only filesystem, dropped capabilities, 96 MiB memory, 0.25 CPU, health, readiness, 401, 422, admin 404, traces and prediction parity.

```sh
docker build --network=none -t dataforge-forecast:local-508c3188 infra/forecast
DATAFORGE_TEST_LOCAL_IMAGE=dataforge-forecast:local-508c3188 MLFLOW_DISABLE_AGENT_HINT=1 .venv/bin/python -m scripts.e2e_forecast_rollback
```

**Kubernetes acceptance NOT_RUN.** Cluster admission, scheduling, rolling updates, receiver delivery, cluster rollback and capacity remain unverified.
