# CheapTable Component Index

[architecture.md](../architecture.md) shows how these fit together: every process, its ports, where state lives, and the path of a write, a read and a failover. [spec.md](../spec.md) holds the requirements; IDs such as `FR-3.5` refer to it.

## Binaries

| Crate | Doc | Purpose |
|-------|-----|---------|
| `cheaptable-node` | [node.md](node.md) | Partition node: hosts shards as Non-HA owner, HA primary or HA backup; data plane over gRPC and REST |
| `cheaptable-control` | [control.md](control.md) | Leader-elected control plane: placement, table sagas, failover, healing, drains, tenants and keys, proxy config |
| `cheaptable-ctl` | [cli.md](cli.md) | Operator CLI for the control plane (ships in the `cheaptable-control` crate and image) |
| `cheaptable-compactor` | [compactor.md](compactor.md) | Remote SlateDB compaction, TTL purge and S3 garbage collection of deleted tables |
| `cheaptable-portal` | [portal.md](portal.md) | The `/cheaptable` tenant portal and `/ops` operator portal, with their JSON APIs |

## Libraries

| Crate | Doc | Purpose |
|-------|-----|---------|
| `cheaptable-wal` | [wal.md](wal.md) | Per-shard group-commit NVMe journal: CTWL frames, ring-buffer segments, recovery, `io_uring` |
| `cheaptable-storage` | [storage.md](storage.md) | Per-shard SlateDB wrapper: WAL-ordered apply, TTL, range queries, cache, parking, epoch claims, compaction |
| `cheaptable-meta` | [meta.md](meta.md) | The etcd keyspace, its JSON records, fenced transactions, leases and watches |
| `cheaptable-core` | [core.md](core.md) | Entity model, key / value / merge codecs, `xxh3_64` shard router |
| `cheaptable-net` | [net.md](net.md) | Internal listeners and gRPC channels, mutual TLS |
| `cheaptable-obs` | [obs.md](obs.md) | Prometheus metrics, OpenTelemetry traces, audit log |
| `cheaptable-proto` | [proto.md](proto.md) | Generated tonic / prost bindings for `proto/*.proto` |

## Tests

| Path | Covers |
|------|--------|
| `crates/*/src`, `crates/*/tests` | Unit tests and single-node crash tests (`SIGKILL` mid-write) |
| `tests/integration` | Multi-process clusters against a real etcd (`CT_TEST_ETCD_ENDPOINTS`): cluster, HA failover, drains, compactor, isolation, mTLS, observability, proxy (`CT_TEST_APG_BIN`) |
| `tests/chaos` | Seeded fault schedules (kill primary or backup, zombie primary, AZ partition, slow disk) under concurrent writers, checked per key (`CT_CHAOS_SEEDS`) |

## Building, Running and Deploying

| Doc | Covers |
|-----|--------|
| [local-development.md](../local-development.md) | `make up`: the whole stack in Docker, the portals, running pieces natively, tests |
| [deployment.md](../deployment.md) | Images and binaries, configuration, the CI / tag / release workflows, versioning |
| [aws-deployment.md](../aws-deployment.md) | A CheapTable cell on AWS under Valkvork: Terraform, images, manifests, operations |
| [releases.md](../releases.md) | Release notes |

## Ports at a Glance

| Port | Process | Serves |
|------|---------|--------|
| `7300` | `cheaptable-control` | `Admin`, `TenantAdmin`, `ClusterAdmin` gRPC; REST table API; `/healthz`, `/metrics` |
| `7400` | `cheaptable-node` | `DataPlane`, `NodeControl`, `Replication` gRPC; REST data plane; `/healthz`, `/metrics` |
| `7401` | `cheaptable-node` (optional, `--wal-listen`) | `Replication` only |
| `7500` | `cheaptable-compactor` | `/healthz`, `/metrics` |
| `8090` | `cheaptable-portal` | Portals, `/api/customer`, `/api/ops`, `/healthz` |
| `2379` | etcd | Cluster metadata |
| `8080` / `443` | `valkv-apg` | The public edge |
