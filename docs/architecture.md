# CheapTable Architecture

How the processes fit together: what each one does, the ports it listens on, where state lives, and what happens on a write, a read, a failover and a table's lifecycle. [spec.md](spec.md) holds the requirements; IDs such as `FR-2.2` refer to it. Each crate has its own page under [components/](components/index.md).

## Processes

```
            clients (REST / gRPC, API key or JWT)
                              │
                 ┌────────────▼────────────┐
                 │  valkv-apg (edge)       │  auth, ACLs, rate limits, shard-aware routing
                 │  etcd mode, 2+ behind   │  (config published by cheaptable-control)
                 │  an NLB                 │
                 └─────┬──────────────┬────┘
        x-ct-shard / x-ct-epoch       │ /v1/tables → admin service
                       │              │
     ┌─────────────────▼───┐   ┌──────▼──────────────┐      ┌───────────────────┐
     │ cheaptable-node     │   │ cheaptable-control  │◄────►│ etcd (3 members)  │
     │ primary / owner     │   │ leader-elected      │      │ /cheaptable/v1/   │
     │ NVMe WAL + SlateDB  │   │ placement, sagas,   │      └─────────▲─────────┘
     └───┬──────────┬──────┘   │ failover, healing   │                │
         │ WAL      │          └─────────────────────┘     leases, assignments,
         │ frames   │ L0 flush                              reports, claims
  ┌──────▼─────┐    │                                               │
  │ node (AZ B)│    │      ┌───────────────────────┐                │
  │ node (AZ C)│    └─────►│ S3 (one bucket/cell)  │◄──── cheaptable-compactor
  │ WAL sinks  │           │ SlateDB per shard     │      compaction, TTL purge, GC
  └────────────┘           └───────────────────────┘
                                                      cheaptable-portal (/cheaptable, /ops)
                                                      reads etcd, writes via control,
                                                      tenant data via the edge
```

| Process | Crate | Listens on | State |
|---|---|---|---|
| `cheaptable-node` | [node](components/node.md) | `7400`: `DataPlane`, `NodeControl`, `Replication` gRPC, REST data plane, `/healthz`, `/metrics` (HTTP/1.1 + h2c, or mTLS). Optional separate replication port (`--wal-listen`, `7401` on AWS) | Per-shard WAL on local NVMe (`--wal-dir`), SlateDB in S3, block cache in RAM + NVMe |
| `cheaptable-control` | [control](components/control.md) | `7300`: `Admin`, `TenantAdmin`, `ClusterAdmin` gRPC, REST table API, `/healthz`, `/metrics` | None of its own: everything is in etcd |
| `cheaptable-compactor` | [compactor](components/compactor.md) | `7500`: `/metrics`, `/healthz` | None: claims in etcd, data in S3 |
| `cheaptable-portal` | [portal](components/portal.md) | `8090`: `/cheaptable/`, `/ops/`, `/api/*`, `/healthz` | In-memory sessions only |
| `cheaptable-ctl` | [cli](components/cli.md) | — | — |
| `etcd` | — | `2379` / `2380` | Cluster metadata ([meta](components/meta.md)) |
| `valkv-apg` | external ([VALKV-LABS/valkv-apg](https://github.com/VALKV-LABS/valkv-apg)) | `80` / `443` (`8080` locally), mgmt `9100` | Its own `fjall` cache of the config in etcd |

## Where state lives

| What | Where | Owner |
|---|---|---|
| Nodes, tables, shards, routing, tenants, API key hashes, drains, GC queue, compactor claims | etcd under `/cheaptable/v1/` ([key layout](components/meta.md#keyspace)) | `cheaptable-control` writes desired state; nodes write their registration and reports under their lease |
| Proxy configuration (workspaces, shard maps, services, routes, keys) | etcd under the proxy's prefix (`/cheaptable/apg/v1/`) | The control leader derives and publishes it |
| Acknowledged writes not yet in S3 | Each shard's WAL on NVMe: the primary's, and for HA tables both backups' | `cheaptable-wal` |
| Table data | S3: one SlateDB database per shard under `tenants/<tenant_id>/tables/<table_id>/…` | The shard's current writer (fenced by epoch claims); compaction by the compactor |
| Hot blocks | Node-wide RAM + NVMe cache (`FoyerCache`) | `cheaptable-storage` |

## A write

1. The client sends `PUT /v1/tables/orders/partitions/p1/entities/r1` to `https://<tenant>.<base domain>` with its API key.
2. `valkv-apg` authenticates the key, checks the role and the tenant's rate limit, picks the table's shard map from path segment 3, hashes the PartitionKey (segment 5) with `xxh3_64`, and forwards to that shard's primary with `x-ct-shard`, `x-ct-epoch` and `x-ct-tenant` set ([routing](components/node.md#routing)).
3. The node checks that it hosts the shard at that epoch (else `STALE_EPOCH`, and the proxy waits for the map to move and replays), admits the request through per-tenant fair queueing, takes the PartitionKey's lock and plans the mutation (`If-Match`, Insert-exists, size limits).
4. The mutation is framed (CTWL: epoch, LSN, CRC32C) and group-committed to the shard's WAL: one block-aligned write and one `fdatasync` per batch, `io_uring` + `O_DIRECT` on Linux.
5. **HA:** the frame also streams to both backups in the other two AZs; the write waits for the local sync *and* one backup's (2 of 3 disks). **Non-HA `FSYNC`:** the local sync. **Non-HA `BUFFERED`:** nothing.
6. The frame is applied to SlateDB's MemTable as one `WriteBatch`, in LSN order, and the client is answered with the new ETag.
7. Later, SlateDB flushes the MemTable to S3 as an L0 SSTable (by age, 30 s, or size, 32 MiB). The frame's `(epoch, lsn)` travels in the same batch, so after the flush the node truncates its WAL, and the primary tells its backups to do the same.

## A read

The proxy routes it like a write. The node reads from SlateDB (MemTable, then the block cache, then S3), drops expired entities lazily, and answers. An HA primary serves only while a backup confirmed its epoch within the read lease, so a deposed primary cannot serve stale reads.

## Failover (HA tables)

1. A primary's node lease (3 s) expires, or the primary reopened and reports `NEEDS_EPOCH`, or it is force-drained.
2. The control leader sets the shard `FENCING` at epoch + 1. Every member serves as a backup at that epoch; the controller calls `Replication.FenceAndQueryTail` on each. A fenced member refuses anything from a lower epoch, which is what stops a zombie primary from reaching quorum.
3. Once a majority answered and the read lease has passed, the live member with the longest log (by last epoch, last LSN) becomes primary; the shard and its routing entry change in one fenced etcd transaction, and the proxy's shard map moves in one write.
4. The new primary ships its tail to the backups followed by a promotion marker, applies it once a backup synced the marker, and serves. Its first open at the new epoch writes an S3 epoch claim, so the old primary's SlateDB writes are fenced too.
5. A backup that stays down for `heal_grace` is replaced; the new one copies the log from the primary.

No acknowledged write is lost (RPO 0); the integration suite asserts failover under 5 s.

## Table lifecycle

Admin calls only record intent in etcd; the leader's reconciler takes the next step each pass, so a crash or leader change resumes where it stopped.

| State | What happens |
|---|---|
| `CREATING` | Placement picks nodes (HA: a triplet over 3 AZs, primary AZ rotated per shard; Non-HA: one owner). Once every member reports `READY` at the shard's epoch, shards and routing are published `ACTIVE`, then the table |
| `ACTIVE` | Settings follow `UpdateTable`; routing is repaired; drains move shards (flush-then-handoff); failover and healing as above |
| `DELETING` / `FAILED` | Routing is withdrawn, shards set `DELETING`; a shard key goes once no node holds it; then the table key goes and `gc/<table_id>` queues its S3 prefix |
| GC | A compactor waits out `table_gc_grace`, then deletes each unpinned shard (checkpoints from backups or clones keep it) and finally the prefix |

## Drains

`DrainNode` is graceful by default: for every primary on the node, nothing is written to etcd until the node confirmed over its API port (`NodeControl.ReleaseShards`) that it stopped serving the shard and flushed it to S3. Then one transaction moves it at epoch + 1. `--force` moves shards of a node that cannot confirm; for an HA primary that is a failover (no loss), for a Non-HA owner what it had not flushed is lost.

## etcd outages

Nodes keep serving what they host when etcd is unreachable: they let go of a shard only when a fresh view of `shards/` says so, or SlateDB reports another writer fenced them. The portal still shows the cluster from etcd while the controller is down. Writes to the control plane (new tables, drains, failovers) wait for etcd.

## Security

- **Edge:** tenants authenticate to `valkv-apg` with API keys (`ct_live_<id>_<secret>`, only the SHA-256 is stored) or JWTs; roles `READ_ONLY`, `READ_WRITE`, `TENANT_ADMIN`. The proxy strips any client-sent `x-ct-*` routing headers.
- **Internal:** with `--tls-ca/--tls-cert/--tls-key` every connection between nodes, controllers and the proxy is mutual TLS against the cluster's internal CA ([net](components/net.md)). Without them traffic is plain text (local stack, tests).
- **Operators:** `cheaptable-ctl` talks to the controller directly; the ops portal uses a shared token.
- **Audit:** every change through the control plane is an audit event, optionally appended as JSON lines with `--audit-log` ([obs](components/obs.md)).
