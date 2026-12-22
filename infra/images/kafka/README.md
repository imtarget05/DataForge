# Hardened local Kafka image

This Compose profile builds Apache Kafka 4.4.0 from its digest-pinned upstream
image (`sha256:833b867a…f777e0f`). The build refreshes Alpine packages and
replaces Kafka's LZ4 and Snappy Java libraries with checksum-pinned releases:

- `at.yawk.lz4:lz4-java:1.11.4`
- `org.xerial.snappy:snappy-java:1.1.10.12`

Build with `docker compose -f infra/docker-compose.yml build --no-cache kafka`
to refresh Alpine packages. Alpine repositories move over time, so scan every
built image before using it. The
Maven artifacts are verified against the SHA-256 values in the Dockerfile.
The current candidate passed Trivy 0.74.0 with zero Critical, High, Medium or
Low findings and passed a disposable PostgreSQL → Debezium → Kafka CDC test;
see the workspace evidence log for the exact run context.
