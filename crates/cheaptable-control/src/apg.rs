//! Publishes the proxy's configuration for `valkv-apg` in etcd mode
//! (`APG_CONFIG_SOURCE=etcd`, spec §7, §8).
//!
//! The leader derives, from tenants, API keys, tables and `routing/`, the
//! resources every proxy node applies, and writes them under the proxy's own
//! prefix (`<prefix>resources/<kind>/<id>`, JSON `{ workspace_id, data }`).
//! It owns every resource whose id starts with `ct.`, and the
//! `workspace_base_domains` setting (the proxy finds a tenant's workspace by
//! its host only through it); anything else under the
//! prefix (the proxy's node keys, ACME state, an operator's own resources) is
//! left alone.
//!
//! Per tenant `T`, one apg workspace `ct.T`, reached on host `T.<base_domain>`:
//!
//! * **Shard maps**, one per `ACTIVE` table (`name` = table name): each shard
//!   `<table_id>:<shard_id>` with its hash range, epoch and primary address.
//!   A table's map is one key, so a failover moves it in one write.
//! * **Services** `rest` and `grpc` (`strategy: partition`): the shard map is
//!   picked by the table name (path segment 3, or `x-ct-table`), the
//!   PartitionKey hashed from path segment 5 (or `x-ct-partition-key`). The
//!   proxy sets `x-ct-shard` / `x-ct-epoch`, and on a node's refusal carrying
//!   `x-ct-stale-epoch` waits for the map to move and replays the request on
//!   the new primary. Service `admin` forwards table management to the leader.
//! * **Routes**: reads (`GET`, `GetEntity`, `Query`, `GetTable`, `ListTables`)
//!   and writes separately, so the ACL and the rate limit differ.
//! * **Consumers** `readonly`, `readwrite`, `admin` (groups of the same names;
//!   also the JWT role claim values) and **credentials** (API keys by SHA-256).
//! * **Plugins**: `key_auth` (`x-api-key`), `jwt_auth` when the tenant has an
//!   identity provider, `acl` per route, `request_transformer` setting
//!   `x-ct-tenant: T` and the caller's `x-ct-role` / `x-ct-key-id`, and the tenant's quotas as `rate_limit` (reads:
//!   `max_rcu`, writes: `max_wcu`), `concurrency_limit` and `bandwidth_limit`,
//!   each divided by the number of proxies (limits are counted per node).
//!
//! A suspended tenant's workspace is `suspended`: the proxy answers `403`.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use cheaptable_meta::{
    ApiKeyRecord, ApiRole, RoutingEntry, TableRecord, TableStatus, TenantRecord, TenantStatus,
};
use serde_json::{Value, json};

use crate::controller::Controller;
use crate::error::Result;

/// Proxy-facing names: the routing headers the proxy sets and the node reads.
pub const SHARD_HEADER: &str = "x-ct-shard";
pub const EPOCH_HEADER: &str = "x-ct-epoch";
pub const TENANT_HEADER: &str = "x-ct-tenant";
/// The caller's role (`readonly`, `readwrite`, `admin`) and API key id, for
/// the nodes' logs, traces and metrics.
pub const ROLE_HEADER: &str = "x-ct-role";
pub const KEY_ID_HEADER: &str = "x-ct-key-id";
pub const STALE_HEADER: &str = "x-ct-stale-epoch";
/// gRPC clients name the table and PartitionKey in these metadata entries.
pub const TABLE_HEADER: &str = "x-ct-table";
pub const PARTITION_KEY_HEADER: &str = "x-ct-partition-key";
pub const API_KEY_HEADER: &str = "x-api-key";

/// Ids of the resources this controller owns start with this.
const OWNED: &str = "ct.";
const BASE_DOMAINS_SETTING: &str = "workspace_base_domains";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApgConfig {
    /// The proxies' `APG_ETCD_PREFIX`, ending in `/`. Keep it outside the
    /// cluster root so the controller's snapshots stay small.
    pub prefix: String,
    /// Tenant `T` is served at `T.<base_domain>`.
    pub base_domain: String,
    /// Certificates for tenant hosts:
    /// * `acme` (default): one wildcard `*.<base_domain>` by DNS-01; the
    ///   proxies need a DNS provider (`APG_ACME_DNS_PROVIDER`).
    /// * `http01`: one certificate per tenant host by HTTP-01 (a `domain`
    ///   resource each); works behind a TCP load balancer with no DNS access,
    ///   the proxies coordinating the orders through etcd.
    /// * `none`: TLS ends in front of the proxy (or plain HTTP in tests).
    pub base_domain_tls: String,
    /// How the proxy reaches nodes and controllers.
    pub upstream: UpstreamTls,
    /// Proxies sharing the load; quotas are divided by it.
    pub proxy_count: u32,
    /// How long a proxy waits for a moved shard map before giving up.
    pub failover_wait_ms: u64,
    pub failover_attempts: u32,
    /// Rewrite everything at least this often (repairs manual edits).
    pub resync_interval: Duration,
}

impl ApgConfig {
    pub fn new(prefix: impl Into<String>, base_domain: impl Into<String>) -> Self {
        let mut prefix = prefix.into();
        if !prefix.ends_with('/') {
            prefix.push('/');
        }
        Self {
            prefix,
            base_domain: base_domain.into(),
            base_domain_tls: "acme".into(),
            upstream: UpstreamTls::default(),
            proxy_count: 1,
            failover_wait_ms: 1000,
            failover_attempts: 2,
            resync_interval: Duration::from_secs(30),
        }
    }

    pub fn resources(&self) -> String {
        format!("{}resources/", self.prefix)
    }

    /// The host a tenant is served on.
    pub fn tenant_host(&self, tenant_id: &str) -> String {
        format!("{tenant_id}.{}", self.base_domain)
    }
}

/// TLS from the proxy to nodes and controllers (spec §8.2: internal mTLS).
/// The ids name `ca_certificate` / `certificate` resources in the proxy's
/// prefix: the operator's own, or the ones the controller publishes from
/// [`UpstreamMaterial`] ([`UPSTREAM_CA_ID`], [`UPSTREAM_CLIENT_ID`]).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct UpstreamTls {
    pub enabled: bool,
    pub ca_certificate: Option<String>,
    pub client_certificate: Option<String>,
    /// The name node and controller certificates carry (SNI and hostname
    /// check), e.g. `cheaptable.internal`; unset: the backend's host.
    pub server_name: Option<String>,
    /// Published by the controller when set.
    pub material: Option<UpstreamMaterial>,
}

/// Global resources the controller publishes for [`UpstreamMaterial`].
pub const UPSTREAM_CA_ID: &str = "ct.upstream-ca";
pub const UPSTREAM_CLIENT_ID: &str = "ct.upstream-client";

/// The proxy's trust and identity toward nodes: the internal CA, and a
/// client certificate it signed. The key is published sealed with the
/// proxies' `APG_SECRET_KEY` (AES-256-GCM, apg's `v1:` format, bound to the
/// resource by its associated data), never in clear.
#[derive(Clone, PartialEq, Eq)]
pub struct UpstreamMaterial {
    pub ca_pem: String,
    pub cert_pem: String,
    pub key_pem: String,
    /// `APG_SECRET_KEY`: 32 bytes.
    pub secret_key: [u8; 32],
}

impl std::fmt::Debug for UpstreamMaterial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpstreamMaterial").finish_non_exhaustive()
    }
}

impl UpstreamMaterial {
    /// `APG_SECRET_KEY` as the proxies take it: 32 bytes, base64.
    pub fn parse_secret_key(b64: &str) -> std::result::Result<[u8; 32], String> {
        use base64::Engine;
        let b = base64::engine::general_purpose::STANDARD
            .decode(b64.trim())
            .map_err(|_| "APG_SECRET_KEY is not valid base64".to_owned())?;
        b.as_slice().try_into().map_err(|_| {
            format!(
                "APG_SECRET_KEY must be 32 bytes, base64-encoded (got {})",
                b.len()
            )
        })
    }
}

/// Seals `plaintext` for apg resource `aad` (`certificate:<id>`) under `key`:
/// `v1:<nonce>:<ciphertext>:<tag>`, each base64. The nonce is synthetic
/// (HMAC-SHA256 of the associated data and plaintext under the key), so the
/// same input seals to the same value and the projection stays stable; a
/// nonce repeats only for an identical message.
pub fn seal(key: &[u8; 32], plaintext: &[u8], aad: &str) -> String {
    use base64::Engine;
    use ring::{aead, hmac};
    let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
    let mac_key = hmac::Key::new(hmac::HMAC_SHA256, key);
    let mut ctx = hmac::Context::with_key(&mac_key);
    ctx.update(b"ct-apg-seal-nonce\0");
    ctx.update(aad.as_bytes());
    ctx.update(b"\0");
    ctx.update(plaintext);
    let tag = ctx.sign();
    let mut nonce = [0u8; 12];
    nonce.copy_from_slice(&tag.as_ref()[..12]);
    let sealing = aead::LessSafeKey::new(
        aead::UnboundKey::new(&aead::AES_256_GCM, key).expect("a 32-byte key"),
    );
    let mut body = plaintext.to_vec();
    let t = sealing
        .seal_in_place_separate_tag(
            aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::from(aad.as_bytes()),
            &mut body,
        )
        .expect("AES-256-GCM seals");
    format!("v1:{}:{}:{}", b64(&nonce), b64(&body), b64(t.as_ref()))
}

/// What the resources are derived from.
pub struct Inputs<'a> {
    pub tenants: &'a HashMap<String, TenantRecord>,
    pub api_keys: &'a [ApiKeyRecord],
    pub tables: &'a [TableRecord],
    /// Routing entries of every table.
    pub routes: Vec<&'a RoutingEntry>,
    /// The leader's admin address (`host:port`).
    pub admin: Option<&'a str>,
}

/// A tenant id the proxy can serve: one DNS label.
pub fn valid_tenant_id(id: &str) -> bool {
    let b = id.as_bytes();
    !b.is_empty()
        && b.len() <= 63
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
        && b[0] != b'-'
        && b[b.len() - 1] != b'-'
}

fn per_proxy(v: u64, proxies: u32) -> u64 {
    (v / proxies.max(1) as u64).max(1)
}

/// Every resource the proxy should hold, by `<kind>/<id>`.
pub fn desired(cfg: &ApgConfig, inp: &Inputs<'_>) -> BTreeMap<String, Value> {
    let mut out = BTreeMap::new();
    // The setting is what maps `<tenant>.<base_domain>` to the workspace.
    let wildcard = if cfg.base_domain_tls == "acme" {
        "acme"
    } else {
        "none"
    };
    out.insert(
        format!("setting/{BASE_DOMAINS_SETTING}"),
        json!({ "data": { "value": [ {
            "domain": cfg.base_domain,
            "tls": { "mode": wildcard, "challenge": "dns01" },
        } ] } }),
    );
    let mut by_table: HashMap<&str, Vec<&RoutingEntry>> = HashMap::new();
    for r in &inp.routes {
        by_table.entry(r.table_id.as_str()).or_default().push(r);
    }
    if let Some(m) = &cfg.upstream.material {
        out.insert(
            format!("ca_certificate/{UPSTREAM_CA_ID}"),
            json!({ "data": { "name": "cheaptable internal CA", "cert_pem": m.ca_pem } }),
        );
        out.insert(
            format!("certificate/{UPSTREAM_CLIENT_ID}"),
            json!({ "data": {
                "name": "cheaptable proxy client",
                "cert_pem": m.cert_pem,
                "key_ciphertext": seal(
                    &m.secret_key,
                    m.key_pem.as_bytes(),
                    &format!("certificate:{UPSTREAM_CLIENT_ID}"),
                ),
            } }),
        );
    }
    let mut tenants: Vec<&TenantRecord> = inp.tenants.values().collect();
    tenants.sort_by(|a, b| a.tenant_id.cmp(&b.tenant_id));
    for t in tenants {
        if !valid_tenant_id(&t.tenant_id) {
            tracing::warn!(tenant = %t.tenant_id, "tenant id is not a DNS label; not published to the proxy");
            continue;
        }
        tenant_resources(cfg, inp, t, &by_table, &mut out);
    }
    out
}

fn tenant_resources(
    cfg: &ApgConfig,
    inp: &Inputs<'_>,
    t: &TenantRecord,
    by_table: &HashMap<&str, Vec<&RoutingEntry>>,
    out: &mut BTreeMap<String, Value>,
) {
    let tid = &t.tenant_id;
    let ws = format!("ct.{tid}");
    // Workspace (no workspace_id of its own).
    let status = match t.status {
        TenantStatus::Active => "active",
        TenantStatus::Suspended => "suspended",
    };
    out.insert(
        format!("workspace/{ws}"),
        json!({ "data": { "name": tid, "slug": tid, "status": status } }),
    );

    let id = |what: &str| format!("ct.{tid}.{what}");
    let mut put = |kind: &str, id: String, data: Value| {
        out.insert(
            format!("{kind}/{id}"),
            json!({ "workspace_id": ws, "data": data }),
        );
    };
    let host = cfg.tenant_host(tid);
    if cfg.base_domain_tls == "http01" {
        put(
            "domain",
            id("domain"),
            json!({ "hostname": host, "tls": { "mode": "acme", "challenge": "http01" } }),
        );
    }

    // Consumers: one per role, for JWT role claims, and one per API key in
    // its role's group. Their labels name the role and key, which the proxy
    // forwards to the nodes (ROLE_HEADER, KEY_ID_HEADER).
    for role in ApiRole::ALL {
        let g = role.group();
        put(
            "consumer",
            id(g),
            json!({ "name": g, "custom_id": g, "groups": [g], "labels": { "role": g } }),
        );
    }
    put(
        "consumer",
        id("anonymous"),
        json!({ "name": "anonymous", "groups": ["anonymous"] }),
    );
    for k in inp.api_keys.iter().filter(|k| k.tenant_id == *tid) {
        let g = k.role.group();
        let consumer = id(&format!("key.{}", k.key_id));
        put(
            "consumer",
            consumer.clone(),
            json!({
                "name": format!("key.{}", k.key_id),
                "custom_id": k.key_id,
                "groups": [g],
                "labels": { "role": g, "key_id": k.key_id },
            }),
        );
        let mut c = json!({
            "type": "key",
            "consumer_id": consumer,
            "key_hash": k.key_sha256,
        });
        if let Some(ms) = k.expires_at_ms {
            c["expires_at"] = json!(rfc3339(ms));
        }
        put("credential", id(&format!("key.{}", k.key_id)), c);
    }

    // Shard maps.
    for table in inp
        .tables
        .iter()
        .filter(|tb| tb.tenant_id == *tid && tb.status == TableStatus::Active)
    {
        let mut routes = by_table
            .get(table.table_id.as_str())
            .cloned()
            .unwrap_or_default();
        routes.sort_by_key(|r| r.shard_id);
        let shards: Vec<Value> = routes
            .iter()
            .filter(|r| !r.primary_grpc_addr.is_empty())
            .map(|r| {
                json!({
                    "id": format!("{}:{}", r.table_id, r.shard_id),
                    "range": [r.hash_start.to_string(), r.hash_end.to_string()],
                    "epoch": r.epoch,
                    "primary": r.primary_grpc_addr,
                })
            })
            .collect();
        put(
            "shard_map",
            id(&format!("map.{}", table.table_id)),
            json!({ "name": table.table_name, "hash": "xxh3_64", "shards": shards }),
        );
    }

    // Services.
    let tls = upstream_tls(&cfg.upstream);
    let scheme = if cfg.upstream.enabled {
        "https"
    } else {
        "http"
    };
    let partition = |namespace: &str, key: &str| {
        json!({
            "name": "",
            "scheme": scheme,
            "http_version": "2",
            "backends": [],
            "tls": tls,
            "timeouts": { "connect_ms": 1000, "read_ms": 30000, "write_ms": 30000 },
            // A stale answer is 503: not a sign of an unhealthy node.
            "health_check": { "passive": { "statuses": [502, 504] } },
            "load_balancing": { "strategy": "partition", "partition": {
                "namespace": namespace,
                "key": key,
                "read_preference": "primary",
                "headers": { "shard": SHARD_HEADER, "epoch": EPOCH_HEADER, "tenant": null },
                "failover": {
                    "statuses": [503],
                    "grpc_statuses": [9, 14],
                    "header": STALE_HEADER,
                    "attempts": cfg.failover_attempts,
                    "wait_ms": cfg.failover_wait_ms,
                },
            } },
        })
    };
    let mut rest = partition("path_segment:3", "path_segment:5");
    rest["name"] = json!("rest");
    put("service", id("rest"), rest);
    let mut grpc = partition(
        &format!("header:{TABLE_HEADER}"),
        &format!("header:{PARTITION_KEY_HEADER}"),
    );
    grpc["name"] = json!("grpc");
    put("service", id("grpc"), grpc);
    if let Some(admin) = inp.admin {
        put(
            "service",
            id("admin"),
            json!({
                "name": "admin",
                "scheme": scheme,
                "http_version": "2",
                "tls": tls,
                "backends": [ { "target": admin } ],
            }),
        );
    }

    // Routes: (name, service, paths, methods, priority, write?, admin?).
    let data_path = json!({ "type": "regex", "value": "/v1/tables/[^/]+/partitions/[^/]+/(entities(/[^/]+)?|batch)" });
    let dp = "/cheaptable.v1.DataPlane/";
    let ap = "/cheaptable.v1.Admin/";
    let exact = |p: String| json!({ "type": "exact", "value": p });
    let prefix = |p: &str| json!({ "type": "prefix", "value": p });
    let mut routes: Vec<RouteSpec<'_>> = vec![
        (
            "rest-read",
            "rest",
            vec![data_path.clone()],
            vec!["GET", "HEAD"],
            20,
            Access::Read,
        ),
        (
            "rest-write",
            "rest",
            vec![data_path],
            vec!["POST", "PUT", "PATCH", "DELETE"],
            20,
            Access::Write,
        ),
        (
            "grpc-read",
            "grpc",
            vec![exact(format!("{dp}GetEntity")), exact(format!("{dp}Query"))],
            vec![],
            30,
            Access::Read,
        ),
        (
            "grpc-write",
            "grpc",
            vec![prefix(dp)],
            vec![],
            20,
            Access::Write,
        ),
    ];
    if inp.admin.is_some() {
        routes.push((
            "admin-read",
            "admin",
            vec![prefix("/v1/tables")],
            vec!["GET", "HEAD"],
            10,
            Access::Read,
        ));
        // gRPC reads are POSTs: the exact paths above, at a higher priority.
        routes.push((
            "admin-grpc-read",
            "admin",
            vec![
                exact(format!("{ap}GetTable")),
                exact(format!("{ap}ListTables")),
            ],
            vec![],
            15,
            Access::Read,
        ));
        routes.push((
            "admin-write",
            "admin",
            vec![prefix("/v1/tables"), prefix(ap)],
            vec![],
            5,
            Access::Admin,
        ));
    }
    let q = &t.quotas;
    for (name, service, paths, methods, priority, access) in routes {
        let route_id = id(name);
        put(
            "route",
            route_id.clone(),
            json!({
                "name": name,
                "service": id(service),
                "hosts": [host],
                "paths": paths,
                "methods": methods,
                "priority": priority,
            }),
        );
        put(
            "plugin",
            id(&format!("{name}.acl")),
            json!({
                "type": "acl",
                "scope": "route",
                "route_id": route_id,
                "config": { "allow": access.groups(), "deny": ["anonymous"] },
            }),
        );
        let rate = match access {
            Access::Read => q.max_rcu,
            Access::Write | Access::Admin => q.max_wcu,
        };
        if let Some(r) = rate {
            let per_second = per_proxy(r as u64, cfg.proxy_count);
            put(
                "plugin",
                id(&format!("{name}.rate")),
                json!({
                    "type": "rate_limit",
                    "scope": "route",
                    "route_id": route_id,
                    "config": { "per_second": per_second, "burst": per_second.max(1) * 2, "scope": "workspace" },
                }),
            );
        }
    }

    // Workspace-wide plugins.
    let anonymous = t.jwt.as_ref().map(|_| "anonymous");
    let mut key_auth = json!({ "key_names": [API_KEY_HEADER], "hide_credentials": true });
    if let Some(a) = anonymous {
        key_auth["anonymous"] = json!(a);
    }
    put(
        "plugin",
        id("key-auth"),
        json!({ "type": "key_auth", "scope": "workspace", "config": key_auth }),
    );
    if let Some(j) = &t.jwt {
        put(
            "plugin",
            id("jwt-auth"),
            json!({ "type": "jwt_auth", "scope": "workspace", "config": {
                "issuer": j.issuer,
                "jwks_url": j.jwks_url,
                "audiences": j.audiences,
                "consumer_claim": j.role_claim,
                "anonymous": "anonymous",
            } }),
        );
    }
    put(
        "plugin",
        id("tenant-header"),
        json!({ "type": "request_transformer", "scope": "workspace", "config": {
            "headers": { "set": {
                // apg 0.1.6 forwards a path-only URI: an HTTP/2 client's host
                // was in :authority alone, so without a Host header the HTTP/2
                // upstream request has no authority and fails (502). Fixed by
                // VALKV-LABS/valkv-apg#20; drop this once a release has it.
                "host": cfg.tenant_host(tid),
                TENANT_HEADER: tid,
                ROLE_HEADER: "{{ consumer.labels.role }}",
                KEY_ID_HEADER: "{{ consumer.labels.key_id }}",
            } },
        } }),
    );
    if let Some(n) = q.max_concurrent_inflight {
        put(
            "plugin",
            id("concurrency"),
            json!({ "type": "concurrency_limit", "scope": "workspace", "config": {
                "max_in_flight": per_proxy(n as u64, cfg.proxy_count), "scope": "workspace",
            } }),
        );
    }
    if let Some(b) = q.max_bytes_per_sec {
        let per = per_proxy(b, cfg.proxy_count);
        put(
            "plugin",
            id("bandwidth"),
            json!({ "type": "bandwidth_limit", "scope": "workspace", "config": {
                "bytes_per_second": per, "burst_bytes": per * 4, "scope": "workspace",
            } }),
        );
    }
}

/// A route: name, service, paths, methods, priority, who may use it.
type RouteSpec<'a> = (&'a str, &'a str, Vec<Value>, Vec<&'a str>, i64, Access);

#[derive(Clone, Copy)]
enum Access {
    Read,
    Write,
    Admin,
}

impl Access {
    fn groups(self) -> Vec<&'static str> {
        let all = [ApiRole::ReadOnly, ApiRole::ReadWrite, ApiRole::TenantAdmin];
        let min = match self {
            Access::Read => ApiRole::ReadOnly,
            Access::Write => ApiRole::ReadWrite,
            Access::Admin => ApiRole::TenantAdmin,
        };
        all.into_iter()
            .filter(|r| *r >= min)
            .map(ApiRole::group)
            .collect()
    }
}

fn upstream_tls(u: &UpstreamTls) -> Value {
    if !u.enabled {
        return json!({});
    }
    let mut tls = json!({ "verify": true });
    let published = u.material.is_some();
    let ca = u
        .ca_certificate
        .clone()
        .or(published.then(|| UPSTREAM_CA_ID.to_owned()));
    let client = u
        .client_certificate
        .clone()
        .or(published.then(|| UPSTREAM_CLIENT_ID.to_owned()));
    if let Some(ca) = ca {
        tls["ca_certificates"] = json!([ca]);
    }
    if let Some(c) = client {
        tls["client_certificate"] = json!(c);
    }
    if let Some(n) = &u.server_name {
        tls["sni"] = json!(n);
    }
    tls
}

/// `2026-12-06T10:00:00Z` for epoch milliseconds.
pub fn rfc3339(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Whether `<kind>/<id>` is one of ours.
fn owned(rel: &str) -> bool {
    match rel.split_once('/') {
        Some(("setting", id)) => id == BASE_DOMAINS_SETTING,
        Some((_, id)) => id.starts_with(OWNED),
        None => false,
    }
}

impl Controller {
    /// One pass: writes what changed, deletes what is no longer wanted.
    /// Returns the number of keys written or deleted.
    pub async fn sync_apg(&self) -> Result<usize> {
        let Some(cfg) = self.config().apg.as_ref() else {
            return Ok(0);
        };
        let fence = self.fence()?;
        let st = crate::state::ClusterState::load(self.meta()).await?;
        let tables: Vec<TableRecord> = st.tables.iter().map(|t| t.value.clone()).collect();
        let admin = self
            .config()
            .endpoint
            .split_once("://")
            .map_or(self.config().endpoint.as_str(), |(_, a)| a);
        let want = desired(
            cfg,
            &Inputs {
                tenants: &st.tenants,
                api_keys: &st.api_keys,
                tables: &tables,
                routes: st.routes.values().map(|v| &v.value).collect(),
                admin: Some(admin),
            },
        );
        let base = cfg.resources();
        let have = self.meta().snapshot(&base).await?;
        let mut current: HashMap<String, Vec<u8>> = HashMap::new();
        for kv in have.kvs {
            if let Some(rel) = kv.key.strip_prefix(&base)
                && owned(rel)
            {
                current.insert(rel.to_owned(), kv.value);
            }
        }
        let mut ops: Vec<(String, Option<Vec<u8>>)> = vec![];
        for (rel, v) in &want {
            let bytes = serde_json::to_vec(v).expect("JSON");
            let same = current
                .get(rel)
                .and_then(|b| serde_json::from_slice::<Value>(b).ok())
                .is_some_and(|old| old == *v);
            if !same {
                ops.push((format!("{base}{rel}"), Some(bytes)));
            }
        }
        for rel in current.keys() {
            if !want.contains_key(rel) {
                ops.push((format!("{base}{rel}"), None));
            }
        }
        // Shard maps first: a failover is visible to the proxy in the first txn.
        ops.sort_by_key(|(k, _)| !k.contains("/shard_map/"));
        let n = ops.len();
        for chunk in ops.chunks(cheaptable_meta::MAX_TXN_OPS - 1) {
            let mut txn = self.meta().txn().fence(&fence);
            for (k, v) in chunk {
                txn = match v {
                    Some(b) => txn.put_bytes(k, b.clone()),
                    None => txn.delete(k),
                };
            }
            if txn.commit_rev().await?.is_none() {
                return Err(self.lost_or_conflict(&fence).await);
            }
        }
        if n > 0 {
            tracing::debug!(changes = n, "proxy configuration published");
        }
        Ok(n)
    }
}

/// Keeps the proxy configuration in step while this controller leads.
pub(crate) async fn apg_loop(c: Arc<Controller>, mut stop: tokio::sync::watch::Receiver<bool>) {
    let Some(every) = c.config().apg.as_ref().map(|a| a.resync_interval) else {
        return;
    };
    loop {
        tokio::select! {
            _ = c.apg_kicked() => {}
            _ = tokio::time::sleep(every) => {}
            _ = stop.changed() => return,
        }
        if !c.is_leader() {
            continue;
        }
        match c.sync_apg().await {
            Ok(_) => {}
            Err(crate::ControlError::NotLeader { .. }) => {}
            Err(e) => {
                tracing::warn!(error = %e, "publishing the proxy configuration failed");
                tokio::time::sleep(Duration::from_millis(200)).await;
                c.kick_apg();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cheaptable_meta::{DurabilityMode, JwtConfig, Quotas, ShardState};

    fn tenant(id: &str) -> TenantRecord {
        TenantRecord {
            tenant_id: id.into(),
            quotas: Quotas {
                max_wcu: Some(100),
                max_rcu: Some(1000),
                max_concurrent_inflight: Some(64),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn table(tenant: &str, name: &str, id: &str, status: TableStatus) -> TableRecord {
        TableRecord {
            tenant_id: tenant.into(),
            table_name: name.into(),
            table_id: id.into(),
            durability_mode: DurabilityMode::HaMultiAz,
            non_ha_wal_sync: None,
            backup_tier: Default::default(),
            pitr_retention_days: 7,
            shard_count: 2,
            status,
            s3_prefix: String::new(),
            default_ttl_sec: 0,
            idle_park_after_seconds: 300,
            tags: Default::default(),
            created_at_ms: 0,
            updated_at_ms: 0,
            error: None,
        }
    }

    fn route(table_id: &str, shard: u32, start: u64, end: u64, addr: &str) -> RoutingEntry {
        RoutingEntry {
            table_id: table_id.into(),
            shard_id: shard,
            hash_start: start,
            hash_end: end,
            epoch: 3,
            primary_node_id: "n".into(),
            primary_grpc_addr: addr.into(),
            state: ShardState::Active,
        }
    }

    #[test]
    fn tenant_resources() {
        let mut cfg = ApgConfig::new("/ct/apg", "ct.example.com");
        cfg.proxy_count = 2;
        let tenants: HashMap<String, TenantRecord> = [
            ("acme".to_string(), tenant("acme")),
            ("Bad_Id".to_string(), tenant("Bad_Id")),
        ]
        .into();
        let keys = vec![ApiKeyRecord {
            tenant_id: "acme".into(),
            key_id: "k1".into(),
            role: ApiRole::ReadWrite,
            description: String::new(),
            key_sha256: "ab".repeat(32),
            created_at_ms: 0,
            expires_at_ms: Some(1_767_225_600_000),
        }];
        let tables = vec![
            table("acme", "orders", "tid", TableStatus::Active),
            table("acme", "pending", "tid2", TableStatus::Creating),
        ];
        let r0 = route("tid", 0, 0, u64::MAX / 2, "10.0.0.1:7400");
        let r1 = route("tid", 1, u64::MAX / 2 + 1, u64::MAX, "");
        let want = desired(
            &cfg,
            &Inputs {
                tenants: &tenants,
                api_keys: &keys,
                tables: &tables,
                routes: vec![&r1, &r0],
                admin: Some("10.0.0.9:7300"),
            },
        );
        assert_eq!(cfg.resources(), "/ct/apg/resources/");
        assert!(want.keys().all(|k| owned(k)), "every key is ours");
        assert!(!want.keys().any(|k| k.contains("Bad_Id")));
        assert_eq!(
            want["workspace/ct.acme"]["data"],
            json!({ "name": "acme", "slug": "acme", "status": "active" })
        );
        assert_eq!(
            want["setting/workspace_base_domains"]["data"]["value"][0]["domain"],
            "ct.example.com"
        );

        // One map per active table; a shard without an address is a gap.
        let map = &want["shard_map/ct.acme.map.tid"];
        assert_eq!(map["workspace_id"], "ct.acme");
        assert_eq!(map["data"]["name"], "orders");
        let shards = map["data"]["shards"].as_array().unwrap();
        assert_eq!(shards.len(), 1);
        assert_eq!(shards[0]["id"], "tid:0");
        assert_eq!(shards[0]["range"], json!(["0", (u64::MAX / 2).to_string()]));
        assert_eq!(shards[0]["epoch"], 3);
        assert!(!want.contains_key("shard_map/ct.acme.map.tid2"));

        let cred = &want["credential/ct.acme.key.k1"]["data"];
        assert_eq!(cred["consumer_id"], "ct.acme.key.k1");
        let consumer = &want["consumer/ct.acme.key.k1"]["data"];
        assert_eq!(consumer["groups"], json!(["readwrite"]));
        assert_eq!(
            consumer["labels"],
            json!({ "role": "readwrite", "key_id": "k1" })
        );
        let headers = &want["plugin/ct.acme.tenant-header"]["data"]["config"]["headers"]["set"];
        assert_eq!(headers[ROLE_HEADER], "{{ consumer.labels.role }}");
        assert_eq!(headers[KEY_ID_HEADER], "{{ consumer.labels.key_id }}");
        assert_eq!(cred["expires_at"], "2026-01-01T00:00:00Z");

        let rest = &want["service/ct.acme.rest"]["data"];
        assert_eq!(rest["load_balancing"]["partition"]["key"], "path_segment:5");
        assert_eq!(
            rest["load_balancing"]["partition"]["failover"]["header"],
            STALE_HEADER
        );
        let route = &want["route/ct.acme.rest-write"]["data"];
        assert_eq!(route["hosts"], json!(["acme.ct.example.com"]));
        assert_eq!(route["service"], "ct.acme.rest");
        assert_eq!(
            want["plugin/ct.acme.rest-write.acl"]["data"]["config"]["allow"],
            json!(["readwrite", "admin"])
        );
        assert_eq!(
            want["plugin/ct.acme.grpc-read.acl"]["data"]["config"]["allow"],
            json!(["readonly", "readwrite", "admin"])
        );
        assert_eq!(
            want["plugin/ct.acme.admin-write.acl"]["data"]["config"]["allow"],
            json!(["admin"])
        );
        // Quotas are split across the two proxies.
        assert_eq!(
            want["plugin/ct.acme.rest-write.rate"]["data"]["config"]["per_second"],
            50
        );
        assert_eq!(
            want["plugin/ct.acme.rest-read.rate"]["data"]["config"]["per_second"],
            500
        );
        assert_eq!(
            want["plugin/ct.acme.concurrency"]["data"]["config"]["max_in_flight"],
            32
        );
        assert!(!want.contains_key("plugin/ct.acme.bandwidth"));
        assert!(!want.contains_key("plugin/ct.acme.jwt-auth"));
        assert_eq!(
            want["plugin/ct.acme.tenant-header"]["data"]["config"]["headers"]["set"][TENANT_HEADER],
            "acme"
        );
    }

    #[test]
    fn jwt_and_suspension() {
        let cfg = ApgConfig::new("/p/", "b");
        let mut t = tenant("t1");
        t.status = TenantStatus::Suspended;
        t.jwt = Some(JwtConfig {
            issuer: "https://idp".into(),
            jwks_url: "https://idp/jwks".into(),
            audiences: vec![],
            role_claim: "ct_role".into(),
        });
        let tenants: HashMap<String, TenantRecord> = [("t1".to_string(), t)].into();
        let want = desired(
            &cfg,
            &Inputs {
                tenants: &tenants,
                api_keys: &[],
                tables: &[],
                routes: vec![],
                admin: None,
            },
        );
        assert_eq!(want["workspace/ct.t1"]["data"]["status"], "suspended");
        assert_eq!(
            want["plugin/ct.t1.jwt-auth"]["data"]["config"]["consumer_claim"],
            "ct_role"
        );
        assert_eq!(
            want["plugin/ct.t1.key-auth"]["data"]["config"]["anonymous"],
            "anonymous"
        );
        assert!(!want.contains_key("service/ct.t1.admin"));
        assert!(!want.contains_key("domain/ct.t1.domain"));
        assert_eq!(
            want["setting/workspace_base_domains"]["data"]["value"][0]["tls"]["mode"],
            "acme"
        );

        // Per-tenant certificates by HTTP-01.
        let mut cfg = cfg.clone();
        cfg.base_domain_tls = "http01".into();
        let want = desired(
            &cfg,
            &Inputs {
                tenants: &tenants,
                api_keys: &[],
                tables: &[],
                routes: vec![],
                admin: None,
            },
        );
        assert_eq!(
            want["domain/ct.t1.domain"]["data"],
            json!({ "hostname": "t1.b", "tls": { "mode": "acme", "challenge": "http01" } })
        );
        assert_eq!(want["domain/ct.t1.domain"]["workspace_id"], "ct.t1");
        assert_eq!(
            want["setting/workspace_base_domains"]["data"]["value"][0]["tls"]["mode"],
            "none"
        );
    }

    #[test]
    fn ids_and_dates() {
        for ok in ["a", "acme-1", &"x".repeat(63)] {
            assert!(valid_tenant_id(ok), "{ok}");
        }
        for bad in ["", "-a", "a-", "A", "a_b", "a.b", &"x".repeat(64)] {
            assert!(!valid_tenant_id(bad), "{bad}");
        }
        assert_eq!(rfc3339(0), "1970-01-01T00:00:00Z");
        assert_eq!(rfc3339(951_782_400_000), "2000-02-29T00:00:00Z");
        assert_eq!(rfc3339(1_765_015_445_000), "2025-12-06T10:04:05Z");
        assert!(owned("route/ct.a.rest-read"));
        assert!(owned("setting/workspace_base_domains"));
        assert!(!owned("setting/other"));
        assert!(!owned("route/mine"));
    }

    /// Opens a `v1:` value as apg's SecretBox does.
    fn open(key: &[u8; 32], sealed: &str, aad: &str) -> Option<Vec<u8>> {
        use base64::Engine;
        use ring::aead;
        let d = |s: &str| base64::engine::general_purpose::STANDARD.decode(s).ok();
        let parts: Vec<&str> = sealed.split(':').collect();
        let [v, n, b, t] = parts.as_slice() else {
            return None;
        };
        assert_eq!(*v, "v1");
        let (n, mut body, t) = (d(n)?, d(b)?, d(t)?);
        assert_eq!((n.len(), t.len()), (12, 16));
        body.extend_from_slice(&t);
        let k = aead::LessSafeKey::new(aead::UnboundKey::new(&aead::AES_256_GCM, key).ok()?);
        let nonce = aead::Nonce::try_assume_unique_for_key(&n).ok()?;
        k.open_in_place(nonce, aead::Aad::from(aad.as_bytes()), &mut body)
            .ok()
            .map(|p| p.to_vec())
    }

    #[test]
    fn sealed_keys_open_only_for_their_resource() {
        let key = [7u8; 32];
        let s = seal(&key, b"-----BEGIN PRIVATE KEY-----", "certificate:c1");
        assert_eq!(
            open(&key, &s, "certificate:c1").as_deref(),
            Some(&b"-----BEGIN PRIVATE KEY-----"[..])
        );
        assert_eq!(open(&key, &s, "certificate:c2"), None);
        assert_eq!(open(&[8u8; 32], &s, "certificate:c1"), None);
        // Stable, so the projection does not rewrite it every pass...
        assert_eq!(
            s,
            seal(&key, b"-----BEGIN PRIVATE KEY-----", "certificate:c1")
        );
        // ...and a different message gets a different nonce.
        let other = seal(&key, b"another key", "certificate:c1");
        assert_ne!(s.split(':').nth(1), other.split(':').nth(1));
        assert!(UpstreamMaterial::parse_secret_key("c2hvcnQ=").is_err());
    }

    #[test]
    fn upstream_material_is_published_sealed() {
        let mut cfg = ApgConfig::new("/apg/", "ct.example.com");
        cfg.upstream = UpstreamTls {
            enabled: true,
            server_name: Some("cheaptable.internal".into()),
            material: Some(UpstreamMaterial {
                ca_pem: "CA".into(),
                cert_pem: "CERT".into(),
                key_pem: "SECRET KEY".into(),
                secret_key: [1u8; 32],
            }),
            ..Default::default()
        };
        let tenants = HashMap::from([(
            "t1".to_owned(),
            TenantRecord {
                tenant_id: "t1".into(),
                ..Default::default()
            },
        )]);
        let inp = Inputs {
            tenants: &tenants,
            api_keys: &[],
            tables: &[],
            routes: vec![],
            admin: Some("10.0.0.1:7300"),
        };
        let want = desired(&cfg, &inp);
        assert_eq!(
            want["ca_certificate/ct.upstream-ca"]["data"]["cert_pem"],
            "CA"
        );
        let c = &want["certificate/ct.upstream-client"]["data"];
        assert_eq!(c["cert_pem"], "CERT");
        assert!(c.get("key_pem").is_none());
        let sealed = c["key_ciphertext"].as_str().unwrap();
        assert!(!sealed.contains("SECRET"));
        assert_eq!(
            open(&[1u8; 32], sealed, "certificate:ct.upstream-client").as_deref(),
            Some(&b"SECRET KEY"[..])
        );
        let svc = &want["service/ct.t1.admin"]["data"];
        assert_eq!(svc["scheme"], "https");
        assert_eq!(svc["tls"]["ca_certificates"], json!(["ct.upstream-ca"]));
        assert_eq!(svc["tls"]["client_certificate"], "ct.upstream-client");
        assert_eq!(svc["tls"]["sni"], "cheaptable.internal");
        assert!(want.keys().all(|k| owned(k)));
    }
}
