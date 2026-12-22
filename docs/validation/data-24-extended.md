# DATA-24 extended acceptance status

DATA-24 is Kubernetes inference serving for the versioned forecast bundle; it
does not mean deploying Mage itself on Kubernetes. See
[DATA-24 serving](data-24-serving.md) for the exact guarded procedure.

## Verified locally

- Rendered manifests use immutable digest-addressed ConfigMaps for bundle and
  identity, a private ClusterIP Service, two replicas, rolling update with zero
  unavailable replicas, readiness/liveness probes, resource requests/limits,
  non-root execution, RuntimeDefault seccomp, no service-account token, dropped
  capabilities, disabled privilege escalation, read-only root filesystem and
  a read-only model mount. The prediction token is referenced through a
  Kubernetes Secret.
- Unit tests check bundle digest/schema, image reference form and the rendered
  deployment security contract. Inference startup independently checks bundle
  digest and model identity before becoming ready.
- The Dockerfile pins the official Python 3.12 slim OCI index digest. Local
  metadata showed an active linux/arm64 manifest. The image was not pulled or
  built during this restricted session.
- Historical loopback HTTP evidence covers versioned prediction, unauthorized
  access, invalid payload, bad-digest readiness failure and structured request
  IDs. It is not cluster execution.
- A later recorded local Docker check built the pinned image with build-time
  networking disabled, then exercised four disposable containers for two
  approved model versions and bad-digest rejection/rollback. It reports UID
  10001, read-only root/model filesystems, dropped capabilities, no-new-
  privileges, 0.25 CPU/96 MiB limits, health/readiness, auth and payload
  denials, prediction parity, trace IDs and redacted logs. Containers were
  removed after each check. This is local Docker evidence; it does not prove
  Kubernetes admission, scheduling or rollout behavior. See
  `data-24-serving.md` for the recorded command and caveats.

## Kubernetes acceptance remains NOT_RUN

- No Kubernetes admission, scheduling, rollout, in-cluster service reachability,
  Secret provisioning, cluster model update/rollback, alert delivery or cluster
  capacity measurement has been performed in the current evidence set. The
  Docker image build and container behavior are now recorded as local evidence.
- Static resources and probes do not prove the cluster enforces them or that
  previous ready replicas remain available during a failed rollout.
- Do not infer production availability, RTO/RPO or alerting from render/unit
  tests or the separate-process local HTTP check.
