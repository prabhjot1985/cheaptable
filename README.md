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
tests/integration/          LocalStack S3 + etcd cluster tests
tests/chaos/                Fault-injection suite
Dockerfile                  Container image per binary (BIN=cheaptable-node|cheaptable-control|cheaptable-compactor)
deploy/local/               Local dev stack (3-node etcd + LocalStack S3)
deploy/aws/                 AWS: Terraform for a Valkvork cell + Valkvork workload manifests
```

## Getting started

Requires Rust (stable, edition 2024) and `protoc`.

```sh
cargo build --workspace
cargo test --workspace

# local dependencies
docker compose -f deploy/local/docker-compose.yml up -d
```

## Deploying to AWS

CheapTable runs on [Valkvork](https://github.com/VALKV-LABS/valkvork): Terraform builds the
machines (VPC across 3 AZs, etcd / storage / edge node classes, NLB, S3, ECR), and Valkvork
manifests run the services. See [deploy/aws/README.md](deploy/aws/README.md) and
[docs/spec.md §14](docs/spec.md#14-deployment-on-aws-valkvork).

```sh
cd deploy/aws
cp terraform.tfvars.example terraform.tfvars   # region, sizes, admin access
make init plan apply                           # infrastructure (asks before applying)
make images IMAGE_TAG=dev-$(git rev-parse --short HEAD)   # build + push to ECR
make deploy IMAGE_TAG=dev-$(git rev-parse --short HEAD)   # valkvork apply, in order
```

## Status

**M0 (Foundation & Wire Contracts)** is done: protobuf contracts, order-preserving key codec,
xxh3 contiguous shard ranges, CTWL frame codec, etcd key layout, placement scoring.
**M1** is in progress: the `cheaptable-wal` shard journal is done (group commit, `io_uring` +
`O_DIRECT` with a portable fallback, ring-buffer segments, crash recovery, epoch fencing), and
so is `cheaptable-storage` (per-shard SlateDB with its WAL off, WAL-ordered batch apply, merge
operator, lazy TTL, range queries, `FoyerCache`, idle parking, cold S3 recovery); the node data
plane is next. See [docs/spec.md §13](docs/spec.md#13-milestones--build-plan)
for the milestone plan.

| Milestone | Focus |
| :--- | :--- |
| M0 | Foundation & wire contracts |
| M1 | Single-node engine (Non-HA E2E) |
| M2 | Control plane & table lifecycle |
| M3 | Cross-AZ HA replication & failover |
| M4 | `valkv-apg` proxy & multi-tenancy |
| M5 | Remote compaction, observability, AWS deployment, hardening (MVP) |
| M6 | Backups, snapshots & PITR (post-MVP) |

## License

Apache-2.0
