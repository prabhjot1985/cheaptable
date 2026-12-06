# Integration tests

Multi-node cluster tests against LocalStack S3 + 3-node etcd (`deploy/local/docker-compose.yml`).

Planned coverage (spec §13 M1–M2): CRUD, EGT atomicity, TTL expiry, Non-HA crash recovery
(intact-NVMe tail replay and lost-NVMe cold S3 recovery), `CreateTable` placement across 3 AZs,
`DrainNode` reassignment.
