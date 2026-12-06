# CheapTable

Multi-tenant, S3-backed, partitioned key-value store — Azure Table Storage semantics at
object-storage economics, with sub-10 ms durable writes.

* **Hot path:** group-committed NVMe WAL (`io_uring` + `O_DIRECT`), 2-of-3 cross-AZ quorum for HA tables
* **Cold path:** SlateDB on S3 (L0 flush, remote compaction, `EpochClaim` fencing)
* **Control plane:** 3-node `etcd` + leader-elected `cheaptable-control`
* **Edge:** [`valkv-apg`](https://github.com/VALKV-LABS/valkv-apg) in `etcd` shard-aware mode

Full design: [docs/spec.md](docs/spec.md).

## Layout

```text
proto/                      Protobuf contracts (common, dataplane, control, replication)
crates/
  cheaptable-proto/         Generated tonic/prost bindings
  cheaptable-core/          Entity model, key/value codecs, MergeOperator, xxh3 shard router
  cheaptable-wal/           CTWL frame format, group-commit journal, ring-buffer segments
  cheaptable-storage/       Per-shard SlateDB wrapper, FoyerCache, EpochClaim, idle parking
  cheaptable-node/          Partition Node daemon (Primary / Backup sink / Non-HA owner)
  cheaptable-control/       etcd schema, AZ-aware placement, table sagas, failover
  cheaptable-compactor/     Spot CompactionWorker binary
tests/integration/          MinIO + etcd cluster tests
tests/chaos/                Fault-injection suite
deploy/local/               Local dev stack (3-node etcd + MinIO)
```

## Getting started

Requires Rust (stable, edition 2024) and `protoc`.

```sh
cargo build --workspace
cargo test --workspace

# local dependencies
docker compose -f deploy/local/docker-compose.yml up -d
```

## Status

Scaffolding for **M0 (Foundation & Wire Contracts)**. Implemented so far: protobuf contracts,
order-preserving key codec, xxh3 contiguous shard ranges, CTWL frame codec with torn-tail
recovery scan, etcd key layout, placement scoring. See [docs/spec.md §13](docs/spec.md#13-milestones--build-plan)
for the milestone plan.

| Milestone | Focus |
| :--- | :--- |
| M0 | Foundation & wire contracts |
| M1 | Single-node engine (Non-HA E2E) |
| M2 | Control plane & table lifecycle |
| M3 | Cross-AZ HA replication & failover |
| M4 | `valkv-apg` proxy & multi-tenancy |
| M5 | Remote compaction, backups/PITR, hardening |

## License

Apache-2.0
