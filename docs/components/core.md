# `cheaptable-core`

The data model and codecs every component shares. Pure code: no I/O.

| Module | Does |
|---|---|
| `entity` | Entity model, typed properties, validation limits (FR-5.1, FR-5.3) |
| `key` | Order-preserving `(PartitionKey, RowKey)` key codec (§10.2) |
| `value` | Canonical binary entity value codec (§10.2) |
| `merge` | `CheapTableMergeOperator` records, operand codec, merge function (§10.2) |
| `shard` | `xxh3_64` contiguous hash-range shard router (§4.1) |

## Entities

An entity is a PartitionKey, a RowKey and typed properties: `String`, `Int64`, `Double`, `Boolean`, `Binary`, `DateTime` (epoch ms), `Guid`. Each carries an ETag, created / updated timestamps and an optional expiry. An entity group transaction (EGT) holds 1 to 100 operations on one PartitionKey, each RowKey once, up to 4 MiB.

## Key codec

```text
[escape(pk)][0x00 0x01][rk]        escape: every 0x00 in pk becomes 0x00 0xFF
```

Byte order of encoded keys equals `(PartitionKey, RowKey)` tuple order, including across partitions: a `0x00` inside a PartitionKey is followed by `0xFF`, the terminator by `0x01`, so the terminator sorts below any continuation. Every row of a partition shares one prefix that no other partition's keys start with. (A length prefix was rejected: it orders partitions by length first, so `"b"` would sort before `"aa"`.)

## Value codec

```text
[format_ver: u8 = 1][flags: u8][etag: u64][created_at_ms: i64][updated_at_ms: i64]
[expires_at_ms: i64 (0 = none)][prop_count: u16][properties...]
property: [name_len: u16][name: UTF-8][type: u8][payload]
```

Little-endian, names strictly ascending. Encoding is canonical: equal values give identical bytes, and decoding rejects non-canonical input.

## Merge records

A SlateDB key holds one of three records, by leading byte:

| Byte | Record | Meaning |
|---|---|---|
| `0x01` | Value | A fully materialised entity |
| `0x02` | Absent | Resolved: no entity exists (its base is known) |
| `0x81` | Ops | An ordered list of merge operands whose base is unknown |

The node writes every `Merge` / `InsertOrMerge` as an Ops record with one operand. SlateDB calls `merge(existing, operand)` both on reads (where no `existing` means the key is absent) and in compaction (where it only means "nothing older in this run"), and the two cannot be told apart, so the merge never resolves Ops without a base: Ops + Ops concatenates, Value/Absent + Ops applies. That makes the operator exactly associative, byte for byte. (Folding operands pairwise was rejected: TTL interacts with operand order.)

## Shard router

A table's `u64` hash space is cut into contiguous ranges, one per shard; a PartitionKey's shard is the range holding `xxh3_64(pk)`. Golden vectors pin the mapping, and CI runs them on x86_64 Linux and aarch64 macOS so it is identical on both.
