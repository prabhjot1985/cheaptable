# `cheaptable-compactor`

Remote compaction and S3 garbage collection (spec FR-3.5, §6.2). It is meant for cheap, interruptible capacity (Spot): it holds no state of its own, and whatever it was doing is picked up by another compactor when it dies.

Nodes started with `--remote-compaction` run no compactor or garbage collector of their own; compactors do that work for them. A node without that flag compacts its shards in-process and needs no compactor.

## Shards

Each compactor holds an etcd lease (`--lease-sec`) and claims shards under it, at `compactors/shards/<table_id>/<shard_id>` (created only if absent), up to `--max-shards`. For each claim it runs SlateDB's compactor coordinator and worker and its garbage collector against the shard's S3 prefix (`cheaptable_storage::run_shard_maintenance`).

- A compactor that dies loses its lease and with it its claims; another one picks the shards up.
- SlateDB's `compactor_epoch` fences a compactor that kept running past its claim, and manifest compare-and-swap keeps every L0 a writer flushed in the meantime. The writer and the compactor share nothing but the manifest.
- A shard is maintained until its record is gone, `DELETING` included: a node closing a deleted table's shard flushes once more, and that flush may wait for a compaction.

## TTL purge

Reads filter expired entities lazily. During compaction, the `TtlPurge` filter removes them physically: an expired entity becomes a tombstone, or disappears when the compaction writes the oldest sorted run. An entity is purged only once it expired `--ttl-purge-grace-sec` before the compactor's clock (absorbing clock skew), and only below SlateDB's retention sequence. Merge operands whose base is unknown are kept.

## Deleted tables

When a table is deleted (or its creation failed), the controller queues its S3 prefix under `gc/<table_id>` once every node released its shards. Once no compactor still maintains one of its shards, a compactor claims the record (`compactors/gc/<table_id>`), waits out `--table-gc-grace-sec` after the deletion, and then, per shard:

- if a checkpoint pins the shard (a live backup, or a table cloned from it), keeps it and lets SlateDB's garbage collector drop only what nothing references; the record stays and is retried later;
- otherwise deletes the shard with `Admin::delete_db`, which also releases the checkpoints a cloned shard holds in its source.

When no shard is pinned any more it deletes everything left under the prefix (epoch claims, archives) and then the record.

## Metrics

`GET /metrics` on `--listen` (default `:7500`): `ct_compactor_shards` (shards maintained), `ct_compactor_errors_total`, `ct_gc_queue_tables`, `ct_gc_tables_deleted_total`, `ct_gc_objects_deleted_total`, plus SlateDB's own compaction, GC and object-store metrics (`slatedb_*`). `GET /healthz` answers `ok`.

## Configuration

| Flag | Env | Default | |
|---|---|---|---|
| `--compactor-id` | `CT_COMPACTOR_ID` | required | Unique per process; shown in its claims |
| `--etcd-endpoints` | `CT_ETCD_ENDPOINTS` | required | |
| `--etcd-prefix` | `CT_ETCD_PREFIX` | `/cheaptable/v1` | |
| `--s3-bucket`, `--s3-region`, `--s3-endpoint` | `CT_S3_*` | — | |
| `--object-store-dir` | `CT_OBJECT_STORE_DIR` | — | Local directory instead of S3 (dev) |
| `--max-shards` | `CT_COMPACTOR_MAX_SHARDS` | `64` | Shards maintained at once |
| `--concurrency` | `CT_COMPACTOR_CONCURRENCY` | `4` | Compactions at once per shard |
| `--lease-sec` | `CT_COMPACTOR_LEASE_SEC` | `10` | |
| `--ttl-purge-grace-sec` | `CT_TTL_PURGE_GRACE_SEC` | `60` | |
| `--table-gc-grace-sec` | `CT_TABLE_GC_GRACE_SEC` | `60` | |
| `--listen` | `CT_LISTEN` | `0.0.0.0:7500` | `/metrics`, `/healthz` |

Plus the observability flags ([obs.md](obs.md)).
