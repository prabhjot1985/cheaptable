# `cheaptable-proto`

Generated tonic / prost bindings for the contracts in [`proto/`](../../proto), under `cheaptable_proto::v1`. `build.rs` runs `protoc`, so building the workspace needs it (`brew install protobuf`, `apt install protobuf-compiler libprotobuf-dev`).

| File | Services | Used between |
|---|---|---|
| `common.proto` | — | Shared messages: entities, properties, tenant context, errors |
| `dataplane.proto` | `DataPlane`: `Insert`, `Update`, `Merge`, `Upsert`, `Delete`, `GetEntity`, `Query`, `Batch` | Proxy or clients → node |
| `control.proto` | `Admin`: `CreateTable`, `GetTable`, `ListTables`, `UpdateTable`, `DeleteTable` | Proxy / tenants → controller |
| | `TenantAdmin`: tenants, API keys, `GetTenantUsage` | Operators → controller |
| | `ClusterAdmin`: `ListNodes`, `DrainNode`, `UndrainNode`, `GetShardMap`, `ForceFailover` | Operators → controller |
| | `NodeControl`: `ReleaseShards` | Controller → node |
| | `ControlPlaneInternal`: `RegisterNode`, `ReportShardTelemetry` | Reserved (nodes register through etcd) |
| `replication.proto` | `Replication`: `ReplicateBatch`, `FenceAndQueryTail`, `TruncateWal`, `StreamWalTail` | Primary → backups; controller → members on failover |

Errors carry a CheapTable code in the `x-ct-code` metadata key next to the gRPC status ([node.md](node.md#apis)).
