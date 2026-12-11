# `cheaptable-control`

The control plane. Any number of controllers run; one is leader. Admin calls record intent in etcd, and the leader's reconciler moves the cluster towards it one step at a time, so a crash or leader change at any point resumes where it stopped. The controller keeps no state of its own.

## Leader election (`leader`)

Each controller campaigns on `control/leader` with a lease (`--election-ttl-sec`, renewed every third of it). The winner's election key is the fence every controller write compares, so a deposed leader cannot write even before it notices. A leader steps down when its lease cannot be renewed or its key disappears, and campaigns again.

Writes go to the leader. A follower answers `UNAVAILABLE` with the leader's endpoint in `x-ct-leader-endpoint`; `cheaptable-ctl` and the portal retry there once. Reads are served by any controller straight from etcd.

## Reconciler (`controller`)

| Shard / table state | Next step |
|---|---|
| `CREATING` | Once every primary and backup reports `READY` at the shard's epoch: publish shards `ACTIVE` with their routing entries, then the table `ACTIVE` last. Past `--create-timeout-ms`: `FAILED` |
| `DELETING` / `FAILED` | Withdraw routing; shards `DELETING`; a shard key goes once no node reports holding it; then the table key goes and `gc/<table_id>` queues the S3 prefix for the compactor |
| `ACTIVE`, `MOVING` | A force-moved shard becomes `ACTIVE` once its previous primary withdrew its report or is gone |
| `ACTIVE` | Shard settings follow the table (`UpdateTable`); routing entries are repaired (e.g. a restarted node's new address) |
| HA primary down, `NEEDS_EPOCH`, or force-drained | Failover: `FENCING` at epoch + 1, `FenceAndQueryTail` on every member, and once a majority answered and `failover_lease_wait` passed, the longest log becomes primary |
| HA backup's node down for `heal_grace` | Replace the backup; the new one copies the log from the primary |
| Non-HA owner's node down for `--non-ha-failover-sec` (opt-in) | Reopen the shard from S3 elsewhere; unflushed writes are lost |

Every write is a fenced etcd transaction guarded by the `ModRevision` of what it read; a shard and its routing entry always change together. Mutations, including reconciler passes, run one at a time on the leader.

**Drains.** For a primary on a draining node, nothing is written until the node confirmed (`NodeControl.ReleaseShards`) that it stopped serving the shard and flushed it to S3; then one transaction moves it at epoch + 1. An HA primary hands over to a backup and a new backup joins in the drained node's AZ; a Non-HA owner moves to another node, preferably in the same AZ; a backup is swapped directly. A node that cannot confirm keeps the shard and `DrainNode` says why. `--force` moves anyway: an HA primary fails over, a Non-HA owner loses its unflushed writes.

## Placement (`placement`)

1. **Filter:** live, `READY`, not draining, NVMe free above the watermark, below `max_shards`, in the tenant's pool (`DEDICATED` tenants only on their own nodes, everyone else only on `SHARED` nodes). A primary also needs `primaries < max_primaries`.
2. **Score** (lower is better), plus a soft anti-affinity penalty per shard of the same table already on the node.
3. **HA triplets:** the primary AZ rotates as `azs[(seed + k) % azs.len()]`; the two backups go to the two other AZs with the best candidates.
4. **Non-HA:** rotate the target AZ the same way and take its best node.

Loads are updated after every pick, so one table's shards spread out.

## Tenants and keys (`tenants`)

Tenants carry quotas (tables, shards, read and write rates, unflushed bytes, cache) and optional JWT settings. An API key is `ct_live_<key_id>_<secret>` (16 hex digits of id, 64 of secret); only its SHA-256 is stored at `apikeys/<tenant_id>/<key_id>`, and the key is shown once.

## Proxy configuration (`apg`)

With `--apg-prefix`, the leader publishes `valkv-apg`'s configuration (etcd mode) under that prefix, derived from tenants, keys, tables and routing. Per tenant `T`, one workspace `ct.T` on host `T.<--apg-base-domain>`:

- **Shard maps**, one per `ACTIVE` table: each shard with its hash range, epoch and primary address. A failover moves a table's map in one write.
- **Services** `rest` and `grpc` (partition strategy: table from path segment 3 or `x-ct-table`, PartitionKey from segment 5 or `x-ct-partition-key`), and `admin`, which forwards table management to the leader.
- **Routes** for reads and writes separately, so ACLs and rate limits differ. Tenant rate quotas are divided by `--apg-proxy-count`.

It owns every resource whose id starts with `ct.`; anything else under the prefix (the proxy's node keys, ACME state) is left alone.

## APIs

| Service | Calls | Reached |
|---|---|---|
| `Admin` | `CreateTable`, `GetTable`, `ListTables`, `UpdateTable`, `DeleteTable` | Through the proxy (tenant from `x-ct-tenant`), or directly |
| REST table API | `POST/GET /v1/tables`, `GET/PATCH/DELETE /v1/tables/{t}` | Through the proxy at `https://<tenant>.<base domain>/v1/tables` |
| `TenantAdmin` | `CreateTenant`, `GetTenant`, `ListTenants`, `UpdateTenant`, `DeleteTenant`, `CreateApiKey`, `RevokeApiKey`, `ListApiKeys`, `GetTenantUsage` | Operators only, not through the proxy |
| `ClusterAdmin` | `ListNodes`, `DrainNode`, `UndrainNode`, `GetShardMap`, `ForceFailover` | Operators only |

Every change is an audit event; the actor is whoever the proxy authenticated, or the operator tool's `x-ct-actor`.

## Configuration

| Flag | Env | Default | |
|---|---|---|---|
| `--controller-id` | `CT_CONTROLLER_ID` | required | |
| `--etcd-endpoints` | `CT_ETCD_ENDPOINTS` | required | Comma-separated |
| `--etcd-prefix` | `CT_ETCD_PREFIX` | `/cheaptable/v1` | |
| `--listen` | `CT_LISTEN` | `0.0.0.0:7300` | |
| `--advertise-addr` | `CT_ADVERTISE_ADDR` | the listen address | Published in the leader record |
| `--create-timeout-ms` | `CT_CREATE_TIMEOUT_MS` | `10000` | |
| `--election-ttl-sec` | `CT_ELECTION_TTL_SEC` | `5` | |
| `--default-max-tables` / `--default-max-shards` | `CT_DEFAULT_MAX_*` | unlimited | For tenants without their own quota |
| `--apg-prefix` | `CT_APG_PREFIX` | off | Publish proxy config here |
| `--apg-base-domain` | `CT_APG_BASE_DOMAIN` | — | Tenant `T` at `T.<this>` |
| `--apg-base-domain-tls` | `CT_APG_BASE_DOMAIN_TLS` | `acme` | `acme` (wildcard, DNS-01), `http01` or `none` |
| `--apg-proxy-count` | `CT_APG_PROXY_COUNT` | `1` | |
| `--apg-failover-wait-ms` | `CT_APG_FAILOVER_WAIT_MS` | `1000` | |
| `--apg-upstream-tls`, `--apg-upstream-ca`, `--apg-client-cert`, `--apg-client-cert-file`, `--apg-client-key-file` | `CT_APG_*` | — | Proxy → node mTLS |
| `--apg-secret-key` | `APG_SECRET_KEY` | — | Seals the proxy's client key |
| `--s3-bucket`, `--s3-region`, `--s3-endpoint`, `--object-store-dir` | `CT_S3_*`, `CT_OBJECT_STORE_DIR` | — | For `GetTenantUsage` |
| `--non-ha-failover-sec` | `CT_NON_HA_FAILOVER_SEC` | `0` (off) | |

Plus the TLS flags ([net.md](net.md)) and observability flags ([obs.md](obs.md)).
