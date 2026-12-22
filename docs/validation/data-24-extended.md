# DATA-24 extended: Kubernetes rollout/rollback, probes, resource limits, alerts

This note records the open DATA-24 acceptance work.

## Kubernetes rollout/rollback

DataForge pipelines run on Mage AI, not Kubernetes directly. Open work:

- Mage deployment rollout strategy (rolling update, blue/green)
- Rollback to previous version on failure
- Version pinning for Mage and pipeline blocks
- Canary deployment for new pipeline versions

## Probes

Health checks for Mage components:

- Liveness probe: Mage process is running
- Readiness probe: Mage can accept pipeline runs
- Startup probe: Mage has finished initialization
- Database connectivity check
- Kafka connectivity check

## Resource limits

Resource constraints for Mage workers:

- CPU limits and requests per pipeline block
- Memory limits and requests
- Ephemeral storage limits
- GPU limits (if ML training uses GPU)

## Alerts

Alerting rules for DataForge:

- Pipeline failure alert
- CDC lag alert (source-to-sink delay)
- Gold mart freshness alert
- Quarantine rate alert
- Dead letter queue depth alert

## Deployment scope

Keep Mage, Kafka, MLflow, registries and databases private. Expose only an authenticated or read-only analytics demo. Do not claim live CDC/scheduling unless it passes on the deployed URL with real runtime evidence.
