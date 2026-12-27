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

**DATA-24-T passed on disposable kind, 2026-12-22.** [Actions run 51068845386](https://github.com/imtarget05/DataForge/actions/runs/51068845386) at public commit 4f45d23 completed in 3m10s. The trace showed versions 1 → 2 → 2 during failed promotion → 1. The first and restored MLflow run ID was `4a9133c3177b489396e059252c292c84`. The v2 run ID remained `806a861c5dac4b64aab04c4b5e59cd62` during rejection. GitHub received the forecast_release_rejected annotation and the runner deleted the kind node. Resource configuration was 25m/32Mi requested and 250m/96Mi limited per pod. No load saturation was attempted.

The same disposable kind workflow passed again on current `b4755a1` in
[Actions run 52036583804](https://github.com/imtarget05/DataForge/actions/runs/52036583804)
on 2026-12-27. The `rollout` job concluded success. This refreshes hosted
rollout/rollback evidence at the current repository head before the FastAPI
Gold route change; it does not establish production availability or RTO/RPO.

## Disposable GitHub Actions drill

Run `gh workflow run forecast-kind.yml --ref main -R imtarget05/DataForge` for a manual drill on a standard Ubuntu runner. The workflow has read-only repository permissions. It creates a fresh kind cluster, builds an unpushed image tagged with the commit SHA and provisions a synthetic forecast model through the MLflow rollback test. Only a loopback port forward reaches the ClusterIP service. A short-lived token is supplied to a Kubernetes Secret over stdin. The runner deletes the cluster on exit.

The drill compares predictions with the two approved in-process versions. For each check, it verifies both ready endpoints, HTTP health and readiness, an unauthenticated 401, prediction equality and the request ID in pod logs. It changes the expected digest, checks for a rejection event plus HTTP 503 on the new pod and emits a GitHub Actions warning. The two prior endpoints must remain ready and serve the second approved version. Finally, the script rolls back to the first deployment revision and checks the original output and model identity again.

This exercises an isolated disposable cluster. Sampling ready endpoints at each checkpoint does not quantify transient downtime, capacity or production RTO. A GitHub annotation only verifies the configured Actions warning path. Production alert forwarding is separate.

## Local manifest and cluster-guard unit recheck, 26 Dec 2026

`/private/tmp/dataforge-mlflow3-review/bin/python -m unittest
tests.test_forecast_deployment -q` passed **4/4** and
`/private/tmp/dataforge-mlflow3-review/bin/python -m unittest
tests.test_forecast_kind_guard -q` passed **4/4**. These tests validate the
rendered manifest contract and the guard's response to synthetic kubeconfig
inputs. They did not run `kubectl`, create a kind cluster, build an image, or
start a container. Cluster acceptance remains the historical hosted evidence
above; this local recheck does not extend it.
