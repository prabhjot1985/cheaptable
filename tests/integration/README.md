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

This crate (`cheaptable-integration-tests`, M2+) runs multi-node clusters in process:
controllers and nodes from the library crates, one local-directory object store, and a real
etcd with a fresh key root per test. Set `CT_TEST_ETCD_ENDPOINTS` (CI's Linux job runs an etcd
service); without it the tests print a notice and pass.

```sh
docker compose -f deploy/local/docker-compose.yml up -d etcd-1 etcd-2 etcd-3
CT_TEST_ETCD_ENDPOINTS=http://127.0.0.1:2379 cargo test -p cheaptable-integration-tests
```

* `cluster.rs` – M2 exit criteria: 6 nodes over 3 AZs, a 6-shard HA table (3 AZs per shard,
  2 primaries per AZ, 1 primary + 3 copies per node) and a 1-shard Non-HA table, data through
  the routing table, graceful `DrainNode` of the Non-HA owner (release + flush, then epoch + 1,
  no data lost), `DeleteTable` cleanup; graceful and crash node restarts (WAL replay, nothing lost); a dead
  node needs a forced drain
* `admin.rs` – `CreateTable` idempotency / validation / quotas / dedicated pools, List paging,
  `UpdateTable` propagation to nodes, delete semantics, provisioning timeout (`FAILED` +
  teardown + GC record), leader failover and follower redirects
* `partition.rs` – a node cut off from etcd (TCP relay `EtcdLink`) keeps serving reads and
  writes past its lease and re-registers on reconnect. A graceful drain releases it over its
  API port first, so even writes it took after its lease lapsed survive; if its API is
  unreachable too the graceful drain writes nothing and reports why, and a forced drain moves
  the shard (SlateDB fences the old node). A release whose move is never committed is served
  again after the hold; a release naming another node is refused
