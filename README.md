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
  cheaptable-meta/          etcd schema: /cheaptable/v1/ keys, JSON records, fenced CAS txns, leases, watches
  cheaptable-node/          Partition Node daemon (Primary / Backup sink / Non-HA owner)
  cheaptable-control/       Leader election, AZ-aware placement, table sagas, drains (+ cheaptable-ctl CLI)
  cheaptable-compactor/     Spot CompactionWorker binary
  cheaptable-portal/        Web portals: /cheaptable (tenants) and /ops (operators), React frontend in web/
tests/integration/          Multi-node cluster tests against etcd; node tests live in crates/cheaptable-node/tests
tests/chaos/                Fault-injection suite
Dockerfile                  Container image per binary (BIN=cheaptable-node|cheaptable-control|cheaptable-compactor)
deploy/local/               Local dev stack (3-node etcd + LocalStack S3; `--profile cluster`: control + 6 nodes)
deploy/aws/                 AWS: Terraform for a Valkvork cell + Valkvork workload manifests
```

## Getting started

Requires Rust (stable, edition 2024) and `protoc`.

```sh
cargo build --workspace
cargo test --workspace

# local dependencies
docker compose -f deploy/local/docker-compose.yml up -d

# single node against LocalStack S3, static shard config (M1)
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
  cargo run -p cheaptable-node -- --node-id n1 --az local-a --listen 127.0.0.1:7400 \
    --shards-config deploy/local/shards.json --wal-dir ./data/wal \
    --s3-bucket cheaptable --s3-region us-east-1 --s3-endpoint http://127.0.0.1:4566
```

`--object-store-dir <dir>` replaces S3 with a local directory (no Docker needed).

### A local cluster (M2)

```sh
# etcd + LocalStack + cheaptable-control + 6 nodes in 3 simulated AZs
docker compose -f deploy/local/docker-compose.yml --profile cluster up -d --build

alias ctl='cargo run -q -p cheaptable-control --bin cheaptable-ctl --'
ctl list-nodes
ctl create-table --tenant dev --table events --mode ha --shards 6
ctl create-table --tenant dev --table cache --mode non-ha
ctl shard-map --tenant dev --table events
ctl drain-node node-1            # moves its shards; `undrain-node` returns it to service
ctl delete-table --tenant dev --table events
```

Nodes join a cluster with `--etcd-endpoints` (instead of `--shards-config`) and host whatever
the control plane assigns them. The multi-node integration tests need an etcd:

```sh
docker compose -f deploy/local/docker-compose.yml up -d etcd-1 etcd-2 etcd-3
CT_TEST_ETCD_ENDPOINTS=http://127.0.0.1:2379 cargo test -p cheaptable-integration-tests
```

### Portals

`cheaptable-portal` serves two web portals and their JSON API on one port:

* **`/cheaptable/`**: for tenants. Sign in with the tenant id and a `TENANT_ADMIN` API key to
  create and delete tables, browse and edit entities, mint and revoke API keys, and see each
  table's shard and replica health. Tables and data go through the public edge (`valkv-apg`)
  with the tenant's own key.
* **`/ops/`**: for operators (`CT_PORTAL_OPS_TOKEN`). Shows etcd members and quorum, the
  controller election, nodes (drain / undrain), every shard's health, and tenants with their
  quotas, keys and tables.

The whole stack in Docker, seeded with tenant `demo` (the seed prints its key):

```sh
make up      # etcd + LocalStack + control + 6 nodes + valkv-apg + portal, then seed
open http://localhost:8090/cheaptable/   # tenant: demo, key: printed by `make up` / data/demo-tenant.env
open http://localhost:8090/ops/          # token: dev-ops-token
make down    # or `make clean` to drop volumes; `make help` for the rest
```

`make web-dev` runs the frontend with hot reload against the stack, and `make portal-dev` runs
the portal binary natively on :8091.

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
**M1 (Single-node Non-HA E2E)** is done: the `cheaptable-wal` shard journal (group commit,
`io_uring` + `O_DIRECT` with a portable fallback, ring-buffer segments, crash recovery, epoch
fencing), `cheaptable-storage` (per-shard SlateDB with its WAL off, WAL-ordered batch apply,
merge operator, lazy TTL, range queries, `FoyerCache`, idle parking, cold S3 recovery), and the
`cheaptable-node` data plane: the `DataPlane` gRPC service (Insert / Get / Update / Merge /
Upsert / Delete / Query / EGT) with ETag optimistic concurrency, Non-HA `FSYNC` and `BUFFERED`
modes, WAL replay on restart, and WAL truncation after S3 flush.
**M2 (Control plane & table lifecycle)** is done: the etcd schema (`cheaptable-meta`), node
registration with 3 s leases and shard assignment watches, leader-elected `cheaptable-control`
with AZ-aware placement (HA triplets over 3 AZs with rotated primaries, Non-HA single owners),
the `CreateTable` saga (`CREATING -> ACTIVE`), Get / List / Update / DeleteTable, ListNodes,
DrainNode (graceful: a shard moves only after its node confirmed over its API port that it
flushed to S3 and stopped serving it; `--force` to move without) and GetShardMap. Nodes keep
serving through an etcd outage. HA tables are placed as triplets but are not replicated until
M3. See [docs/spec.md §13](docs/spec.md#13-milestones--build-plan) for the milestone plan.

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
