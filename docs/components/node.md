# `cheaptable-node`

The partition node. It hosts shards and serves their data. Each hosted shard is one of:

| Role | Holds | Serves |
|---|---|---|
| Non-HA owner | WAL + SlateDB | Reads and writes |
| HA primary | WAL + SlateDB, plus a replicator to two backups | Reads and writes |
| HA backup | WAL only (sink mode: no SlateDB, no MemTable) | Replication from its primary, fencing |

A shard is hosted one way at a time. Primary and backup share the shard's WAL directory, so a backup becomes the primary (and back) by closing one and opening the other under the shard's transition lock.

## Modes

- **Cluster** (`--etcd-endpoints`): registers `nodes/<node_id>` under a 3 s lease (renewed every second), watches `shards/` for its assignments, opens and closes shards as the control plane says, and reports each one under `reports/<node_id>/…`.
- **Static** (`--shards-config file.json`): no control plane; opens the shards listed in the file. For single-node development and tests.

## Write pipeline (`shard`)

1. Take the PartitionKey's lock (striped), held until the write is applied: a read-check-write on one entity is serialized with every other write to its partition, in WAL order.
2. Read the current entities and plan the mutations (`ops::plan`: Insert-exists, `If-Match`, size limits). An entity group transaction (EGT, up to 100 entities of one PartitionKey) is planned as a whole and fails before anything is logged.
3. Under the shard's sequencer lock: assign the next LSN, build the CTWL frame, queue it on the WAL.
4. `FSYNC`: wait for the frame's `fdatasync`. `BUFFERED`: don't (a background task fails the shard if the sync errors). HA: also wait for one backup's `fdatasync`.
5. Apply the frame to SlateDB as one `WriteBatch`, in LSN order, then acknowledge.

A WAL or apply failure leaves a hole in the LSN sequence, so it fails the shard: requests get `Unavailable` until the shard is reopened from disk (the cluster agent does that).

**Recovery.** Opening a shard reads SlateDB's applied position (the last LSN in S3) and replays every WAL frame above it. With an intact NVMe nothing acknowledged is lost; with a wiped one, a Non-HA shard restarts from S3 and loses at most its unflushed tail.

**Truncation.** `maintain` truncates the WAL up to the LSN durable in S3 and parks the shard when idle (`--idle-park-after-sec`). A primary passes the point on to its backups.

## HA (`primary`, `backup`, `replication`)

- **Fan-out.** One task per backup holds a `ReplicateBatch` stream. On (re)connect the backup reports its last frame `(epoch, lsn)`; the primary resumes after it, or resets the backup to the primary's S3 point. Frames come from memory, or from disk (`TailReader`) for a backup that fell behind.
- **Quorum.** A frame is applied, and acknowledged, only once it is durable locally and on one backup: 2 of 3 disks in different AZs. Only such frames reach S3, so S3 never gets ahead of the log that survives a failover.
- **Opening.** A primary writes new frames at an epoch only in its first open at that epoch (S3 epoch claim). A reopen reports `NEEDS_EPOCH`, and the controller fails the shard over. Frames found above S3 go to the backups first, followed by a promotion marker; the tail is applied once a backup synced the marker.
- **Serving** requires a backup to have confirmed the epoch within the read lease.
- **Fencing.** `FenceAndQueryTail` (controller failover) or a backup reporting a newer epoch makes every request fail with `STALE_EPOCH`. A backup's accepted epoch only rises.

## Routing

Behind `valkv-apg` the proxy tells the node which shard and epoch it routed by, in headers it sets itself (client copies are dropped):

| Header | Value |
|---|---|
| `x-ct-shard` | `<table_id>:<shard_id>` |
| `x-ct-epoch` | The shard's epoch in the proxy's map |
| `x-ct-tenant` | The tenant of the proxy workspace |

A request routed at an epoch the node has not opened yet waits up to `--route-wait-ms` for it.

## APIs

**gRPC `DataPlane`:** `Insert`, `Update`, `Merge`, `Upsert`, `Delete`, `GetEntity`, `Query`, `Batch` (EGT).

**REST** (beside gRPC on the same port; the PartitionKey is a path segment so the proxy routes without reading the body):

| Operation | Request |
|---|---|
| Insert | `POST /v1/tables/{t}/partitions/{pk}/entities` `{"RowKey", "properties", "expires_at_ms"?}` |
| Get | `GET …/partitions/{pk}/entities/{rk}?select=a,b` |
| Replace / upsert | `PUT …/entities/{rk}[?mode=upsert]` |
| Merge / upsert | `PATCH …/entities/{rk}[?mode=upsert]` |
| Delete | `DELETE …/entities/{rk}` |
| Query | `GET …/partitions/{pk}/entities?rk_start&rk_end&limit&cursor` |

ETags and `If-Match` give optimistic concurrency.

**Errors:**

| Condition | gRPC | `x-ct-code` |
|---|---|---|
| Entity exists (Insert) | `ALREADY_EXISTS` | `EntityAlreadyExists` |
| Entity missing or expired | `NOT_FOUND` | `ResourceNotFound` |
| `If-Match` mismatch | `FAILED_PRECONDITION` | `PreconditionFailed` |
| Route epoch ≠ shard epoch, shard not hosted or closed | `FAILED_PRECONDITION` | `STALE_EPOCH` (+ `x-ct-current-epoch`) |
| PartitionKey not in the routed shard | `FAILED_PRECONDITION` | `WRONG_SHARD` |
| Bad input | `INVALID_ARGUMENT` | `InvalidInput` |
| Shard failed | `UNAVAILABLE` | `ShardUnavailable` |

**`NodeControl.ReleaseShards`:** the first step of a graceful drain. The node stops serving each shard and flushes it to S3 as one step, before anything is written to etcd. It works whether or not the node can reach etcd.

**`Replication`:** `ReplicateBatch`, `FenceAndQueryTail`, `TruncateWal`, `StreamWalTail`.

## Fair admission (`admission`)

At most `--max-inflight` requests run at once. Beyond that, requests queue per tenant and are let in by start-time fair queueing, so a tenant flooding the node queues behind its own backlog while other tenants' latency does not grow with it.

## etcd loss

A node cannot tell "etcd is down" from "I am cut off", so it keeps serving what it hosts and lets go of a shard only when a fresh view of `shards/` says so, or SlateDB reports that another writer claimed the shard. Once lease renewals stall, cached assignments are distrusted: nothing is opened, reopened or reported until a fresh snapshot.

## Configuration

Every flag also reads an environment variable.

| Flag | Env | Default | |
|---|---|---|---|
| `--node-id` | `CT_NODE_ID` | required | |
| `--az` | `CT_AZ` | required | Availability zone, for placement |
| `--listen` | `CT_LISTEN` | `0.0.0.0:7400` | API port |
| `--wal-listen` | `CT_WAL_LISTEN` | — | Separate replication port |
| `--advertise-addr` / `--wal-advertise-addr` | `CT_ADVERTISE_ADDR` / `CT_WAL_ADVERTISE_ADDR` | the listen address | Published for the proxy and peers |
| `--wal-dir` | `CT_WAL_DIR` | `./data/wal` | NVMe in production |
| `--wal-io` | `CT_WAL_IO` | `auto` | `auto`, `std` or `uring` |
| `--etcd-endpoints` | `CT_ETCD_ENDPOINTS` | — | Cluster mode (comma-separated) |
| `--etcd-prefix` | `CT_ETCD_PREFIX` | `/cheaptable/v1` | |
| `--shards-config` | `CT_SHARDS_CONFIG` | — | Static mode |
| `--pool` / `--dedicated-tenant-id` | `CT_POOL` / `CT_DEDICATED_TENANT_ID` | `shared` | Placement pool |
| `--max-shards` / `--max-primaries` | `CT_MAX_SHARDS` / `CT_MAX_PRIMARIES` | `512` / `256` | Placement limits |
| `--s3-bucket`, `--s3-region`, `--s3-endpoint` | `CT_S3_*` | — | `--s3-endpoint` for LocalStack |
| `--object-store-dir` | `CT_OBJECT_STORE_DIR` | — | Local directory instead of S3 (dev) |
| `--cache-memory-mb` | `CT_CACHE_MEMORY_MB` | `256` | Block cache, RAM tier |
| `--cache-disk-dir` / `--cache-disk-mb` | `CT_CACHE_DISK_DIR` / `CT_CACHE_DISK_MB` | — / `4096` | Block cache, NVMe tier |
| `--memtable-flush-age-ms` / `--memtable-flush-mb` | `CT_MEMTABLE_FLUSH_*` | `30000` / `32` | When to flush L0 to S3 |
| `--idle-park-after-sec` | `CT_IDLE_PARK_AFTER_SEC` | `300` | |
| `--remote-compaction` | `CT_REMOTE_COMPACTION` | off | Leave compaction and GC to `cheaptable-compactor` |
| `--max-inflight` | `CT_MAX_INFLIGHT` | `512` | Fair-admission limit |
| `--route-wait-ms` | `CT_ROUTE_WAIT_MS` | `1000` | |

Plus the TLS flags ([net.md](net.md)) and observability flags ([obs.md](obs.md)).
