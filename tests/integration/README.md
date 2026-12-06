# Integration tests

Single-node (M1) tests live with the node, in `crates/cheaptable-node/tests/`, because they
need its binary (`CARGO_BIN_EXE_cheaptable-node`):

* `dataplane.rs` – CRUD, ETag / `If-Match`, Merge / Upsert, Query paging, EGT atomicity,
  TTL expiry, routing / stale-epoch errors, concurrent optimistic-concurrency increments
* `recovery.rs` – intact-NVMe restart (WAL replay, 0 loss), wiped-NVMe restart (cold S3
  recovery, loss bounded by the un-flushed tail), WAL truncation after S3 flush, idle
  parking, `BUFFERED` graceful restart; `s3_compatible_crash_recovery` runs against
  LocalStack when `CT_TEST_S3_ENDPOINT` is set
* `crash.rs` – real `SIGKILL` of the node binary under concurrent writes and EGTs, with
  intact and wiped NVMe, plus `SIGTERM` graceful shutdown

This directory is for multi-node cluster tests against LocalStack S3 + 3-node etcd
(`deploy/local/docker-compose.yml`), starting in M2: `CreateTable` placement across 3 AZs,
`DrainNode` reassignment.
