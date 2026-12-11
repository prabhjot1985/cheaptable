# Release Notes

Every commit merged to `main` that passes CI is tagged `vX.Y.Z` automatically; a tag becomes a release when it is released with `gh workflow run release.yml -f tag=vX.Y.Z` ([deployment.md](deployment.md#releasing)). Each release publishes:

```sh
docker pull prabhjot1985/cheaptable-node:X.Y.Z
docker pull prabhjot1985/cheaptable-control:X.Y.Z      # + cheaptable-ctl
docker pull prabhjot1985/cheaptable-compactor:X.Y.Z
docker pull prabhjot1985/cheaptable-portal:X.Y.Z
```

plus `cheaptable-X.Y.Z-linux-{x86_64,aarch64}.tar.gz` and `SHA256SUMS` on the [GitHub release](https://github.com/prabhjot1985/cheaptable/releases), whose page also lists every merged pull request.

This page records what changed for operators and clients: new features, changed behaviour, and anything an upgrade needs. Add a section when you release; changes not yet released go under **Unreleased**.

## Unreleased

Nothing yet.

## v0.1.0

The first release: milestones M0 to M5 of [spec §13](spec.md#13-milestones--build-plan) (the MVP), the web portals, and the release pipeline. Backups, snapshots and PITR (M6) are not included.

### Storage engine (M0, M1)

- Entity model with typed properties, ETags and TTL; order-preserving `(PartitionKey, RowKey)` key codec, canonical binary values, an associative merge operator, `xxh3_64` contiguous shard ranges with golden vectors checked on x86_64 and aarch64.
- `cheaptable-wal`: per-shard group-commit NVMe journal (CTWL frames with CRC32C, ring-buffer segments, `io_uring` + `O_DIRECT` on Linux with a portable fallback), crash recovery, epoch fencing, truncation after S3 flush.
- `cheaptable-storage`: one SlateDB database per shard in S3 with SlateDB's WAL off, WAL-ordered apply, lazy TTL, range queries, a node-wide RAM + NVMe block cache, idle shard parking and cold recovery from S3.
- `cheaptable-node` data plane: Insert, Get, Update (`If-Match`), Merge, Upsert, Delete, Query with continuation, and entity group transactions (up to 100 entities of one partition); Non-HA `FSYNC` and `BUFFERED` modes.

### Control plane (M2)

- etcd schema under `/cheaptable/v1/` with fenced, revision-guarded transactions.
- Leader-elected `cheaptable-control`: AZ-aware placement (HA triplets over 3 AZs with rotated primaries, Non-HA single owners), the `CreateTable` saga, `Get/List/Update/DeleteTable`, `ListNodes`, `GetShardMap`.
- Graceful drains: a shard moves only after its node confirmed it flushed to S3 and stopped serving it; `--force` to move without.
- Nodes keep serving through an etcd outage.
- `cheaptable-ctl` operator CLI.

### HA replication and failover (M3)

- 2-of-3 cross-AZ WAL replication: a write is acknowledged once it is on the primary's disk and one backup's.
- Automatic failover (fence a majority, promote the longest log) with no acknowledged write lost; S3 epoch claims fence a zombie primary's SlateDB writes. Backup healing, forced failover (`force-failover`).
- Chaos suite: seeded kills, zombie primaries, AZ partitions and slow disks under concurrent writers.

### Edge and multi-tenancy (M4)

- `valkv-apg` (0.1.6+) in etcd mode as the public edge: the controller publishes tenants, keys, shard maps, services and routes; the proxy routes by shard and replays on a moved primary.
- REST data plane beside gRPC on the node; REST table API through the edge.
- Tenants with quotas, API keys (`READ_ONLY`, `READ_WRITE`, `TENANT_ADMIN`; only hashes stored), JWT settings, dedicated node pools.
- Per-tenant fair admission on nodes; per-tenant MemTable and cache caps.
- Internal mutual TLS between every process, and from the proxy to nodes.

### Operations (M5)

- `cheaptable-compactor`: remote SlateDB compaction and GC on cheap capacity, TTL purge, S3 garbage collection of deleted tables (honouring checkpoint pins).
- Prometheus metrics on every process (WAL sync latency, replication quorum lag, per-tenant requests and admission wait, SlateDB object-store and cache metrics), OpenTelemetry traces from proxy to node to replica, and an audit log.
- Optional Non-HA failover from S3 (`--non-ha-failover-sec`).
- AWS deployment under Valkvork: Terraform for a 3-AZ cell and Valkvork manifests ([aws-deployment.md](aws-deployment.md)).

### Portals

- `cheaptable-portal`: `/cheaptable/` for tenants (tables, data explorer, API keys, health) and `/ops/` for operators (etcd, controllers, nodes and drains, shards, tenants).
- `make up` runs the whole stack locally and seeds a demo tenant.

### Release pipeline

- Multi-arch images on Docker Hub (`prabhjot1985/cheaptable-{node,control,compactor,portal}`), `edge` from every push to `main`; every green merge tagged automatically; releases on demand with binaries and checksums.
