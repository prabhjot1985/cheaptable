# `cheaptable-storage`

The cold path (spec FR-3, §10.2): one SlateDB database per shard, in S3, fed from the shard's WAL.

| Module | Does |
|---|---|
| `store` | `ShardStore`: per-shard `slatedb::Db` lifecycle, WAL-ordered batch apply, lazy TTL reads, range queries, idle parking, epoch claims |
| `batch` | WAL frame payload codec: one batch of mutations per frame |
| `merge` | Wires `CheapTableMergeOperator` ([core.md](core.md#merge-records)) into SlateDB |
| `cache` | The node-wide block cache (RAM, or RAM + NVMe) and object-store construction |
| `compaction` | TTL purge compaction filter; remote compactor + GC per shard |

## Applied position

SlateDB's own WAL is disabled (FR-3.1): the shard's NVMe journal is the only log. Every applied frame writes its `(epoch, lsn)` under a reserved key in the same `WriteBatch` as its mutations, so whatever L0 SSTable carries a frame's data also carries its position. After a crash or a cold S3 recovery, reading that key gives the last LSN already in S3: WAL replay starts after it, and truncation may reclaim everything at or below it. The reserved key (`0x00 0x00 …`) cannot collide with entity keys, because the key codec always follows `0x00` with `0xFF` or `0x01`.

## Batch format

```text
[format: u8 = 1][count: u32]
then per mutation: [kind: u8][pk_len: u16][pk][rk_len: u16][rk][body_len: u32][body]
```

The body is a Value record (`Put`), a one-operand Ops record (`Merge`), or empty (`Delete`): the same bytes that end up in SlateDB. One frame is one `WriteBatch`, so an EGT is all-or-nothing on replay.

## Reads

Point reads and range queries (`rk_start`, `rk_end`, `limit`, continuation cursor) over the order-preserving key codec; expired entities are filtered as they are read. `select` projections are applied after decoding.

## Epoch claims

An HA primary's first open at an epoch writes `claims/<epoch>` under the shard's prefix with put-if-absent. SlateDB's `Fenced` error is final only under a higher claim; otherwise the store is `Superseded` and reopens and replays. A reopen at an epoch already claimed returns "needs epoch", and the controller fails the shard over.

## Cache

One cache per node, shared by every shard: RAM (`--cache-memory-mb`) and optionally an NVMe tier (`--cache-disk-dir`, `--cache-disk-mb`). Each shard isolates its entries by an id derived from its S3 prefix, so a reopened (unparked) shard finds its blocks again in the NVMe tier. A tenant can get a cache of its own on each node (tenant quota `max_cache_bytes`).

## Parking

A shard idle for `idle_park_after_seconds` (per table, node default 300 s) is flushed and its SlateDB handle closed; the next request reopens it from S3 and the cache.

## Compaction

By default a shard's `Db` runs SlateDB's compactor and garbage collector in-process. With remote compaction both are off, and `cheaptable-compactor` runs them via `run_shard_maintenance` ([compactor.md](compactor.md)). The writer and compactor share nothing but the manifest: compaction output is committed with a manifest compare-and-swap, a stale compactor is fenced by `compactor_epoch` as a stale writer is by `writer_epoch`.

**TTL purge.** `TtlPurge` turns entities that expired at least the grace before the compaction's clock into tombstones, or drops them in the oldest sorted run. Records whose base is unknown are kept. The node never writes a merge operand onto a live entity with a TTL (it writes the merged entity in full), so dropping an expired base can never change what a later operand sees.
