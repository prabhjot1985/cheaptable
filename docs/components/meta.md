# `cheaptable-meta`

The cluster's metadata in etcd (spec §5.1): the key layout, the JSON records stored there, and typed reads, guarded transactions, leases and watches. `cheaptable-control` writes the desired state; `cheaptable-node` registers itself, follows its assignments and reports what it hosts; `cheaptable-compactor` claims work; `cheaptable-portal` reads it all.

## Keyspace

Every key lives under a root, `/cheaptable/v1` by default (`--etcd-prefix`). Tests use a unique root per run so they can share one etcd. Every prefix helper ends in `/`, so a scan for table `a` never matches `ab`.

| Key | Value | Lease |
|---|---|---|
| `control/leader/<lease>` | `LeaderRecord` | The controller's election lease |
| `nodes/<node_id>` | `NodeRecord` | The node's lease (3 s) |
| `drains/<node_id>` | `DrainRecord` | None: survives restarts |
| `tenants/<tenant_id>` | `TenantRecord` | None |
| `apikeys/<tenant_id>/<key_id>` | `ApiKeyRecord` (SHA-256 of the key) | None |
| `tables/<tenant_id>/<table_name>` | `TableRecord` | None |
| `shards/<table_id>/<shard_id>` | `ShardRecord` (range, epoch, state, primary, backups) | None |
| `routing/<tenant_id>/<table_name>/<shard_id>` | `RoutingEntry` | None |
| `reports/<node_id>/<table_id>/<shard_id>` | `ShardReport` (what the node hosts, at which epoch, `READY` / `NEEDS_EPOCH` / …) | The node's lease |
| `gc/<table_id>` | `GcRecord` | None |
| `compactors/shards/<table_id>/<shard_id>` | `CompactorClaim` | The compactor's lease |
| `compactors/gc/<table_id>` | `CompactorClaim` | The compactor's lease |

The proxy's own configuration lives under a separate prefix (`/cheaptable/apg/v1/` in the local stack and on AWS), written by the control leader ([control.md](control.md#proxy-configuration-apg)).

## Records

JSON, so they are readable with `etcdctl` and decodable by `valkv-apg`'s generic etcd mode. Enums use the proto's `SCREAMING_SNAKE_CASE` names. Readers ignore unknown fields, so later versions can add some without a migration.

```sh
etcdctl get --prefix /cheaptable/v1/tables/ --print-value-only | jq .
```

## Store

- **Versioned reads and consistent snapshots** (one revision across prefixes), so the controller decides on one view of the cluster.
- **Guarded transactions:** every write compares the `ModRevision` of what it read, and the controller's writes also compare its election key (the fence), so a deposed leader cannot write. Large transactions are chunked to etcd's operation limit.
- **Leases** for node registration, reports, election and compactor claims.
- **Watches** for assignments (nodes) and the controller's wake-ups.
