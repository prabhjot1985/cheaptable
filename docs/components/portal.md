# `cheaptable-portal`

Two web portals and the JSON API behind them, on one port (default `:8090`). The frontend is React + Vite in `crates/cheaptable-portal/web`; the image serves the built files from `/web` (`CT_PORTAL_WEB_DIR`).

| Path | Who | What |
|---|---|---|
| `/cheaptable/` | A tenant (tenant id + a `TENANT_ADMIN` API key) | Tables, data explorer, API keys, shard and replica health |
| `/ops/` | An operator (`--ops-token`) | etcd, the controller election, nodes (drain / undrain), every shard's health, tenants with quotas, keys and tables |
| `/api/customer/*` | The tenant portal | Below |
| `/api/ops/*` | The ops portal, or scripts | Below |
| `/healthz` | Load balancers | `ok` |

**Where data comes from.** Reads come straight from etcd, so the ops portal still shows the cluster while the controller is down. Writes go to `cheaptable-control` over gRPC, following the leader. A tenant's tables and data go through the public edge (`valkv-apg`) with the tenant's own key, so the proxy's authentication, ACLs and quotas apply exactly as they do to the tenant's own clients.

**Sessions** are in memory behind an opaque cookie; a restart signs everyone out. `--secure-cookies` marks them `Secure` behind HTTPS.

## `/api/customer`

Signed in with the tenant id and one of its `TENANT_ADMIN` keys. The key is checked against etcd on every request, so revoking it or suspending the tenant ends the session.

| Request | Does |
|---|---|
| `POST /login` `{"tenant_id", "api_key"}`, `POST /logout`, `GET /session` | Session |
| `GET /overview` | The tenant, its tables with health, keys, the edge |
| `GET /tables/{t}/health` | A table's shards and replicas (node ids hidden) |
| `GET/POST /keys`, `DELETE /keys/{k}` | The tenant's API keys |
| `ANY /edge/v1/tables…` | Forwarded to the edge as the tenant: table management and data |

## `/api/ops`

Signed in with the ops token: a cookie session from `POST /login`, or `Authorization: Bearer <token>` for scripts (`deploy/local/seed.sh` uses this).

| Request | Does |
|---|---|
| `POST /login` `{"token"}`, `POST /logout`, `GET /session` | Session |
| `GET /overview` | Controllers, etcd, nodes, shards, tenants, tables, edge at a glance |
| `GET /etcd` | Per-endpoint status, members, alarms |
| `GET /controllers` | The election, leader first |
| `GET /nodes`, `GET /nodes/{id}` | Nodes; one node's shards |
| `POST /nodes/{id}/drain` `{"force"?, "timeout_sec"?}`, `POST /nodes/{id}/undrain` | Drains |
| `GET /shards` | Every shard with its health |
| `GET/POST /tenants`, `GET/PATCH/DELETE /tenants/{t}` | Tenants |
| `GET/POST /tenants/{t}/keys`, `DELETE /tenants/{t}/keys/{k}` | API keys |

## Configuration

| Flag | Env | Default | |
|---|---|---|---|
| `--listen` | `CT_PORTAL_LISTEN` | `0.0.0.0:8090` | |
| `--etcd-endpoints` | `CT_ETCD_ENDPOINTS` | required | |
| `--etcd-prefix` | `CT_ETCD_PREFIX` | `/cheaptable/v1` | |
| `--control` | `CT_CONTROL_ENDPOINT` | `http://127.0.0.1:7300` | Any controller; writes follow the leader |
| `--ops-token` | `CT_PORTAL_OPS_TOKEN` | required | |
| `--edge-url` | `CT_PORTAL_EDGE_URL` | — | e.g. `http://apg:8080`; without it the tenant portal cannot reach tables |
| `--base-domain` | `CT_APG_BASE_DOMAIN` | `ct.localhost` | Tenant `T` at `T.<this>` |
| `--public-endpoint` | `CT_PORTAL_PUBLIC_ENDPOINT` | `http://{tenant}.<base domain>` | What tenants are shown |
| `--web-dir` | `CT_PORTAL_WEB_DIR` | — | The built frontend (`/web` in the image) |
| `--secure-cookies` | `CT_PORTAL_SECURE_COOKIES` | off | |

Plus the TLS flags ([net.md](net.md)) for reaching the controller.

## Developing

`make web-dev` runs Vite with hot reload against the running stack; `make portal-dev` runs the portal binary natively on `:8091`; `make test` runs the portal's unit tests, clippy and the frontend typecheck. See [local-development.md](../local-development.md).
