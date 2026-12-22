# Hardened Debezium Connect image

This profile derives from the digest-pinned official Debezium Connect
3.8.0.Final image (built against Kafka Connect 4.4.0). It refreshes Fedora
packages, replaces the Netty 4.1.x module sets used by the Apicurio and Oracle
plugins with 4.1.142.Final, and updates LZ4/Snappy Java to 1.11.4/1.1.10.12.
SHA-256 values for all Maven artifacts are checked during the build.

Build with `docker compose -f infra/docker-compose.yml build --no-cache
connect`, then scan every output image. The derived image must pass both
Debezium connector tests and a live CDC smoke before replacing an active
Connect worker. Package repositories can change over time; rebuild and scan
again before rollout.

The active local image is `dataforge-connect:3.8.0-r2`. Trivy 0.74.0 reports
0 critical, 14 high and 20 medium findings (down from r1's 0/20/27 and the
upstream image's 2/35). Active connector and task were RUNNING after rollout;
CDC replay/quality, mart reconciliation and BI API E2Es passed. Remaining
Guava, gRPC and Jackson high findings are still open.
