# Codex instructions — DataForge

DataForge is the portfolio data engineering project extending Mage AI. This standalone public repo does not include the historical shared `specifications/` workspace. Read this repo's `README.md`, [candidate walkthrough](docs/G12_WALKTHROUGH.md), and relevant `docs/` evidence before implementation. Reconcile any separately supplied original spec with current code and CI before treating its traceability or backlog as current.

## Scope and architecture
- Preserve Mage AI as the pipeline and scheduler platform. Keep `.upstream/mage-ai` separate; use supported Mage blocks/connectors and document any local compatibility adaptations.
- Keep DataForge independently deployable with synthetic data. Preserve Mage-generated/untracked files, `.venv`, existing Gold artifacts, triggers, and user changes; inspect before modifying anything.
- Model CDC source positions, operation types, tombstones, schema versions, deduplication, and replay explicitly. Use database constraints and deterministic reconciliation; do not call batch fixtures CDC.
- Keep raw/source events distinguishable from canonical facts and Gold aggregates. Avoid direct cross-repo database access. Keep credentials local and out of logs/commits.

## Required engineering behavior
- Prioritize acceptance gaps in DATA-01..DATA-18 and applicable G01..G12 gates. The exact weekly 03:00 UTC Mage firing remains unproven until a genuine scheduled occurrence is observed.
- For pipeline changes, verify source-to-sink counts/hashes, quarantine reasons, replay stability, mart reconciliation, and late/update/delete behavior as applicable.
- For ML, use temporal splits, compare against a baseline, preserve feature point-in-time parity, and label synthetic efficacy as synthetic. Keep candidate promotion separate from approval and serving rollback.
- Add or update tests when changing behavior; run narrow relevant checks and record exact commands/results in workspace evidence docs. Do not force dependency overrides without compatibility evidence.
- Commit locally only when the workspace task calls for it; never publish or deploy paid resources without explicit authorization.

## Interview readiness
Separate Mage functionality from original contracts, CDC handling, quality, marts, and ML lifecycle work. Retain reproducible evidence and the limitations needed to explain the pipeline and debug replays personally.

## Local AWS API evaluation
If DataForge code actually calls AWS APIs, inventory concrete operations/resources and check pinned emulator/evaluation-suite fidelity before local contract tests with synthetic data, loopback endpoints, dummy credentials, ephemeral state, and telemetry off. Do not treat MinIO as AWS Emulator evidence. If DataForge has no AWS API calls, record `NOT_APPLICABLE`; do not add an AWS integration for this test. Emulator tests do not prove IAM/security, persistence across restart, production AWS behavior, or load capacity. Never use real AWS credentials/endpoints.

## Public CV demo deployment
Follow the [no-cost hosting decision](docs/NO_COST_HOSTING_DECISION.md). Evaluate Mage/Kafka/Debezium/Spark service count, storage, persistent state, scheduled execution and monthly cost before selecting Render plans. Keep Mage, Kafka, MLflow, registries and databases private; expose only an authenticated or read-only analytics demo. Do not claim live CDC/scheduling unless it passes on the deployed URL with real runtime evidence.
