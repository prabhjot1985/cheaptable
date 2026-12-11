# `cheaptable-wal`

The hot-path write-ahead log (spec §10.1, FR-2.1, FR-2.3, FR-3.4): one journal per shard on local NVMe. It is the only log a shard has: SlateDB's own WAL is off, and a write is durable once its frame is synced here (and, for HA, on a backup).

| Module | Does |
|---|---|
| `frame` | CTWL frame header + CRC32C encode / decode, torn-tail scan |
| `journal` | `Wal`: per-shard group-commit journal, epoch fencing, truncation |
| `segment` | Ring-buffer segment files and spares |
| `reader` | `TailReader`: reads frames back by LSN, for replication catch-up |
| `recovery` | Startup scan |
| `io` | `io_uring` + `O_DIRECT` backend (Linux) and a portable fallback |

```rust
// `flushed_lsn` comes from the shard's SlateDB applied position (0 for a new shard).
let (wal, recovery) = Wal::open("/nvme/wal/shard-7", WalConfig::default(), 0).await?;
for frame in recovery.frames { /* replay frame.payload into the MemTable */ }
let lsn = wal.append(1, FrameFlags::default(), "batch".into()).await?; // durable
wal.truncate(lsn).await?; // once SlateDB has flushed up to `lsn` to S3
```

## Frame format

```text
| Magic 4B | Version 2B | Flags 2B | Epoch 8B | LSN 8B | TimestampMs 8B | Len 4B | HeaderCRC 4B |
| payload (Len bytes) | PayloadCRC32C 4B |
```

All integers little-endian; `HeaderCRC` covers the first 36 bytes. The payload is one batch of mutations ([storage.md](storage.md#batch-format)), applied as one SlateDB `WriteBatch`.

## Group commit

One writer thread per journal. Appenders enqueue and await an acknowledgement; the writer takes everything queued (up to `max_bytes`), assigns LSNs and a commit timestamp, writes the batch with one block-aligned write and one `fdatasync`, then acknowledges the whole batch. While a flush is in flight new requests queue, so batches grow with load. Under sustained concurrency the writer lingers up to `max_delay` to fill a batch; a lone writer is never delayed.

Every write is whole 4 KiB blocks at an aligned offset from an aligned buffer, so the same stream works with `O_DIRECT`. Each flush pads its last block and the next flush starts on the following block: a write never touches a block holding acknowledged frames, so a torn write cannot damage data already acknowledged.

**Backends.** `StdIo`: `pwrite` + `fdatasync` (`F_FULLFSYNC` on macOS), portable, the development backend and the fallback. `UringIo` (Linux): `IORING_OP_WRITE` linked to `IORING_OP_FSYNC(DATASYNC)`, one submission per flush, on `O_DIRECT` files. `cheaptable-node --wal-io auto|std|uring` picks.

## Segments

- `wal_<start_lsn:020>.seg`: a live segment whose first frame has LSN `start_lsn`.
- `spare_<n:020>.seg`: a full-size segment ready to be renamed into service, freshly pre-zeroed or recycled after `TRUNCATE`. Recycled spares keep stale frames; recovery ignores them because their LSNs are below the segment's start.
- `*.tmp`: a spare being pre-zeroed; removed on startup.

## Recovery

Segments are read in LSN order. Frames are accepted while both CRCs match, they carry exactly the next LSN, and they do not lower the epoch. The first frame that fails ends the log: the rest of that segment is zeroed (so a torn batch is never stitched onto later frames), and later segments are deleted. Because a batch is acknowledged only after every segment it touched is synced, nothing past the first bad frame was ever acknowledged.

## Epochs

The journal's accepted epoch only rises. Replicated frames keep their own epoch (≤ the writer's). A backup's journal opens in sink mode and rejects frames, streams and fences from a lower epoch: that is what stops a deposed primary from reaching quorum.

## Metrics

`ct_wal_fdatasync_seconds` (write + sync latency), `ct_wal_frames_per_sync`, `ct_wal_written_bytes_total`, `ct_wal_poisoned_total` (journals failed by an I/O error).
