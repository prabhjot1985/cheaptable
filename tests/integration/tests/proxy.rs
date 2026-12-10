//! M4 exit criteria (spec §13) through a real `valkv-apg` in etcd mode: the
//! controller publishes tenants, keys and shard maps; the proxy authenticates,
//! isolates tenants, rate-limits, and follows a moved shard without failing
//! the client's request. Needs `CT_TEST_ETCD_ENDPOINTS` and `CT_TEST_APG_BIN`.

use std::time::{Duration, Instant};

use cheaptable_control::ControllerConfig;
use cheaptable_control::apg::ApgConfig;
use cheaptable_integration_tests::apg::{Apg, apg_bin, free_addr};
use cheaptable_integration_tests::*;
use cheaptable_proto::v1 as pb;
use reqwest::StatusCode;
use serde_json::{Value, json};

const BASE: &str = "ct.test";

/// One test at a time: the latency checks (apply lag, cold start) measure the
/// proxy, not three debug-build clusters competing for the CPU.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn host(tenant: &str) -> String {
    format!("{tenant}.{BASE}")
}

/// A cluster whose controllers publish the proxy configuration under a
/// fresh prefix, and that prefix.
async fn apg_cluster(etcd: Vec<String>) -> (Cluster, String) {
    let prefix = format!("/ct-apg-test/{}/", uuid::Uuid::now_v7());
    let mut c = Cluster::new(etcd).await;
    let p = prefix.clone();
    c.controller_config = Box::new(move |id, endpoint| {
        let mut cfg = ControllerConfig::new(id, endpoint);
        cfg.create_timeout = Duration::from_secs(10);
        cfg.reconcile_interval = Duration::from_millis(250);
        cfg.election_ttl = Duration::from_secs(2);
        cfg.heal_grace = Duration::from_secs(2);
        let mut apg = ApgConfig::new(&p, BASE);
        apg.base_domain_tls = "none".into();
        cfg.apg = Some(apg);
        cfg
    });
    c.start_controller("ctl-1").await;
    (c, prefix)
}

async fn drop_prefix(c: &Cluster, prefix: &str) {
    let _ = c
        .meta
        .client()
        .delete(
            prefix,
            Some(etcd_client::DeleteOptions::new().with_prefix()),
        )
        .await;
}

async fn create_tenant(c: &Cluster, id: &str, quotas: pb::TenantQuotas) {
    c.tenant_admin()
        .await
        .create_tenant(pb::CreateTenantRequest {
            tenant_id: id.into(),
            quotas: Some(quotas),
            ..Default::default()
        })
        .await
        .unwrap();
}

async fn api_key(c: &Cluster, tenant: &str, role: pb::ApiKeyRole) -> String {
    c.tenant_admin()
        .await
        .create_api_key(pb::CreateApiKeyRequest {
            tenant_id: tenant.into(),
            role: role as i32,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .api_key
}

/// REST calls to one tenant's host through the proxy.
struct Rest {
    http: reqwest::Client,
    base: String,
    key: Option<String>,
    bearer: Option<String>,
}

impl Rest {
    fn new(apg: &Apg, tenant: &str, key: Option<&str>) -> Self {
        Self {
            http: apg.client(&[host(tenant)]),
            base: apg.base(&host(tenant)),
            key: key.map(String::from),
            bearer: None,
        }
    }

    /// Authenticates with `Authorization: Bearer <jwt>` instead of a key.
    fn with_jwt(apg: &Apg, tenant: &str, jwt: &str) -> Self {
        Self {
            bearer: Some(jwt.into()),
            ..Self::new(apg, tenant, None)
        }
    }

    fn req(&self, m: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let mut r = self.http.request(m, format!("{}{path}", self.base));
        if let Some(k) = &self.key {
            r = r.header("x-api-key", k);
        }
        if let Some(t) = &self.bearer {
            r = r.bearer_auth(t);
        }
        r
    }

    async fn create_table(&self, name: &str, shards: u32, mode: &str) -> reqwest::Response {
        self.req(reqwest::Method::POST, "/v1/tables")
            .json(&json!({ "table_name": name, "shard_count": shards, "durability_mode": mode }))
            .send()
            .await
            .unwrap()
    }

    async fn upsert(&self, table: &str, pk: &str, rk: &str, v: i64) -> reqwest::Response {
        self.req(
            reqwest::Method::PUT,
            &format!("/v1/tables/{table}/partitions/{pk}/entities/{rk}?mode=upsert"),
        )
        .json(&json!({ "properties": { "v": v } }))
        .send()
        .await
        .unwrap()
    }

    async fn get(&self, table: &str, pk: &str, rk: &str) -> (StatusCode, Option<i64>) {
        let r = self
            .req(
                reqwest::Method::GET,
                &format!("/v1/tables/{table}/partitions/{pk}/entities/{rk}"),
            )
            .send()
            .await
            .unwrap();
        let s = r.status();
        let v: Value = r.json().await.unwrap_or(Value::Null);
        (s, v["properties"]["v"].as_i64())
    }
}

/// Retries `f` until it answers `want`: the proxy learns about new tenants,
/// keys and tables a moment after the controller writes them.
async fn until<F, Fut>(what: &str, want: StatusCode, mut f: F) -> reqwest::Response
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = reqwest::Response>,
{
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let r = f().await;
        if r.status() == want {
            return r;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: {} {}",
            r.status(),
            r.text().await.unwrap_or_default()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tenants_are_authenticated_isolated_and_rate_limited() {
    let Some(etcd) = etcd() else { return };
    let Some(bin) = apg_bin() else { return };
    let _serial = SERIAL.lock().await;
    let (mut c, prefix) = apg_cluster(etcd.clone()).await;
    c.start_nodes(&["az-a"], 1).await;
    let dir = tempfile::tempdir().unwrap();
    let apg = Apg::start(&bin, &etcd, &prefix, "apg-1", &dir.path().join("apg"));

    create_tenant(&c, "acme", Default::default()).await;
    create_tenant(&c, "other", Default::default()).await;
    create_tenant(
        &c,
        "noisy",
        pb::TenantQuotas {
            max_wcu: Some(5),
            ..Default::default()
        },
    )
    .await;
    let acme_admin = api_key(&c, "acme", pb::ApiKeyRole::TenantAdmin).await;
    let acme_rw = api_key(&c, "acme", pb::ApiKeyRole::ReadWrite).await;
    let acme_ro = api_key(&c, "acme", pb::ApiKeyRole::ReadOnly).await;
    let other_admin = api_key(&c, "other", pb::ApiKeyRole::TenantAdmin).await;
    let noisy_admin = api_key(&c, "noisy", pb::ApiKeyRole::TenantAdmin).await;
    apg.wait_ready(Duration::from_secs(15)).await;

    // Table management goes to the controller, as the key's tenant.
    let admin = Rest::new(&apg, "acme", Some(&acme_admin));
    until("create acme/orders", StatusCode::CREATED, || {
        admin.create_table("orders", 2, "NON_HA_SINGLE_NODE")
    })
    .await;
    assert!(c.table("acme", "orders").await.is_some());
    let other = Rest::new(&apg, "other", Some(&other_admin));
    until("create other/orders", StatusCode::CREATED, || {
        other.create_table("orders", 1, "NON_HA_SINGLE_NODE")
    })
    .await;

    // Data through the proxy: the shard map names the node.
    let rw = Rest::new(&apg, "acme", Some(&acme_rw));
    for i in 0..20 {
        let pk = format!("dev/{i} é");
        let enc = pk
            .replace('/', "%2F")
            .replace(' ', "%20")
            .replace('é', "%C3%A9");
        until("acme write", StatusCode::OK, || {
            rw.upsert("orders", &enc, "r", i)
        })
        .await;
    }
    let ro = Rest::new(&apg, "acme", Some(&acme_ro));
    for i in 0..20 {
        let enc = format!("dev%2F{i}%20%C3%A9");
        assert_eq!(ro.get("orders", &enc, "r").await, (StatusCode::OK, Some(i)));
    }
    until("other write", StatusCode::OK, || {
        other.upsert("orders", "p", "r", -1)
    })
    .await;

    // Auth bypass attempts.
    let anon = Rest::new(&apg, "acme", None);
    assert_eq!(
        anon.get("orders", "p", "r").await.0,
        StatusCode::UNAUTHORIZED
    );
    let bogus = Rest::new(&apg, "acme", Some("ct_live_0000000000000000_00"));
    assert_eq!(
        bogus.get("orders", "p", "r").await.0,
        StatusCode::UNAUTHORIZED
    );
    // Another tenant's key is unknown on this tenant's host.
    let cross = Rest::new(&apg, "acme", Some(&other_admin));
    assert_eq!(
        cross.get("orders", "p", "r").await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        cross.upsert("orders", "p", "r", 9).await.status(),
        StatusCode::UNAUTHORIZED
    );
    // Roles: read-only cannot write, read-write cannot manage tables.
    assert_eq!(
        ro.upsert("orders", "p", "r", 9).await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        rw.create_table("t2", 1, "NON_HA_SINGLE_NODE")
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        ro.req(reqwest::Method::DELETE, "/v1/tables/orders")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    // A forged tenant header is overwritten: `other` still sees its own table.
    let forged = other
        .req(
            reqwest::Method::GET,
            "/v1/tables/orders/partitions/p/entities/r",
        )
        .header("x-ct-tenant", "acme")
        .header("x-ct-shard", "nope:0")
        .send()
        .await
        .unwrap();
    assert_eq!(forged.status(), StatusCode::OK);
    let v: Value = forged.json().await.unwrap();
    assert_eq!(v["properties"]["v"], -1);
    // acme's PartitionKeys are not in other's table.
    assert_eq!(
        other.get("orders", "dev%2F1%20%C3%A9", "r").await.0,
        StatusCode::NOT_FOUND
    );
    // Listing tables shows only the caller's.
    let r: Value = other
        .req(reqwest::Method::GET, "/v1/tables")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let names: Vec<&str> = r["tables"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["table_name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["orders"]);
    assert_eq!(r["tables"][0]["tenant_id"], "other");

    // Rate limit: 5 writes/s (burst 10) for `noisy`; `acme` is unaffected.
    let noisy = Rest::new(&apg, "noisy", Some(&noisy_admin));
    until("create noisy/t", StatusCode::CREATED, || {
        noisy.create_table("t", 1, "NON_HA_SINGLE_NODE")
    })
    .await;
    until("noisy write", StatusCode::OK, || {
        noisy.upsert("t", "p", "r", 0)
    })
    .await;
    let mut limited = 0;
    let mut ok = 0;
    for i in 0..40 {
        match noisy.upsert("t", "p", "r", i).await.status() {
            StatusCode::OK => ok += 1,
            StatusCode::TOO_MANY_REQUESTS => limited += 1,
            s => panic!("noisy write: {s}"),
        }
        assert_eq!(
            rw.upsert("orders", "p", "r", i).await.status(),
            StatusCode::OK
        );
    }
    eprintln!("noisy: {ok} ok, {limited} limited");
    assert!(limited > 0 && ok > 0, "{ok} ok, {limited} limited");

    // A revoked key stops working.
    let keys = c
        .tenant_admin()
        .await
        .list_api_keys(pb::ListApiKeysRequest {
            tenant_id: "acme".into(),
        })
        .await
        .unwrap()
        .into_inner()
        .keys;
    let ro_id = keys
        .iter()
        .find(|k| k.role() == pb::ApiKeyRole::ReadOnly)
        .unwrap()
        .key_id
        .clone();
    c.tenant_admin()
        .await
        .revoke_api_key(pb::RevokeApiKeyRequest {
            tenant_id: "acme".into(),
            key_id: ro_id,
        })
        .await
        .unwrap();
    until("revoked key", StatusCode::UNAUTHORIZED, || async {
        ro.req(
            reqwest::Method::GET,
            "/v1/tables/orders/partitions/p/entities/r",
        )
        .send()
        .await
        .unwrap()
    })
    .await;

    // Suspended tenant: refused at the proxy.
    c.tenant_admin()
        .await
        .update_tenant(pb::UpdateTenantRequest {
            tenant_id: "other".into(),
            status: Some(pb::TenantStatus::Suspended as i32),
            ..Default::default()
        })
        .await
        .unwrap();
    let r = until("suspended", StatusCode::FORBIDDEN, || async {
        other
            .req(
                reqwest::Method::GET,
                "/v1/tables/orders/partitions/p/entities/r",
            )
            .send()
            .await
            .unwrap()
    })
    .await;
    drop(r);

    drop(apg);
    drop_prefix(&c, &prefix).await;
    c.shutdown().await;
}

/// Writes keep succeeding through a drain that moves the shard's primary:
/// the old primary refuses with `x-ct-stale-epoch`, the proxy waits for the
/// new shard map and replays the request. The proxy applies the map within
/// 50 ms of its write to etcd.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn proxy_follows_a_moved_primary_without_failing_requests() {
    let Some(etcd) = etcd() else { return };
    let Some(bin) = apg_bin() else { return };
    let _serial = SERIAL.lock().await;
    let (mut c, prefix) = apg_cluster(etcd.clone()).await;
    c.start_nodes(&["az-a", "az-b", "az-c"], 2).await;
    let dir = tempfile::tempdir().unwrap();
    let apg = Apg::start(&bin, &etcd, &prefix, "apg-1", &dir.path().join("apg"));
    create_tenant(&c, "acme", Default::default()).await;
    let key = api_key(&c, "acme", pb::ApiKeyRole::TenantAdmin).await;
    apg.wait_ready(Duration::from_secs(15)).await;
    let api = Rest::new(&apg, "acme", Some(&key));
    until("create", StatusCode::CREATED, || {
        api.create_table("orders", 1, "HA_MULTI_AZ")
    })
    .await;
    until("first write", StatusCode::OK, || {
        api.upsert("orders", "p", "r", 0)
    })
    .await;
    let table_id = c.table("acme", "orders").await.unwrap().table_id;
    let s0 = c.shard(&table_id, 0).await;

    // Watch the table's shard map key and time how soon the proxy applies it.
    let map_key = format!("{prefix}resources/shard_map/ct.acme.map.{table_id}");
    let mut stream = c
        .meta
        .client()
        .watch(map_key.as_bytes(), None)
        .await
        .unwrap();
    let mgmt = apg.mgmt;
    let lag = tokio::spawn(async move {
        let mut worst = Duration::ZERO;
        let mut moves = 0;
        let http = reqwest::Client::new();
        // Until the map has been quiet for 2 s (the move is long over).
        while let Ok(Ok(Some(resp))) =
            tokio::time::timeout(Duration::from_secs(2), stream.message()).await
        {
            let rev = resp.header().map_or(0, |h| h.revision());
            let t = Instant::now();
            loop {
                let applied = match http.get(format!("http://{mgmt}/status")).send().await {
                    Ok(r) => r
                        .json::<Value>()
                        .await
                        .ok()
                        .and_then(|s| s["applied_seq"].as_i64()),
                    Err(_) => None,
                };
                if applied.is_some_and(|a| a >= rev) {
                    break;
                }
                if t.elapsed() > Duration::from_secs(5) {
                    panic!("proxy never applied revision {rev}");
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            worst = worst.max(t.elapsed());
            moves += 1;
        }
        (moves, worst)
    });

    // Writers through the proxy while the primary's node is drained.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut writers = vec![];
    for w in 0..4 {
        let http = api.http.clone();
        let base = api.base.clone();
        let key = key.clone();
        let stop = stop.clone();
        writers.push(tokio::spawn(async move {
            let mut n = 0i64;
            let mut failures = vec![];
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let r = http
                    .put(format!(
                        "{base}/v1/tables/orders/partitions/w{w}/entities/r{n}?mode=upsert"
                    ))
                    .header("x-api-key", &key)
                    .json(&json!({ "properties": { "v": n } }))
                    .send()
                    .await
                    .unwrap();
                if r.status() != StatusCode::OK {
                    failures.push(format!(
                        "{} {}",
                        r.status(),
                        r.text().await.unwrap_or_default()
                    ));
                }
                n += 1;
            }
            (n, failures)
        }));
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let res = c.drain(&s0.primary_node_id, false, 30).await;
    eprintln!("drain: {res:?}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut total = 0;
    for w in writers {
        let (n, failures) = w.await.unwrap();
        total += n;
        assert!(failures.is_empty(), "failed requests: {failures:?}");
    }
    let s1 = c.shard(&table_id, 0).await;
    assert_ne!(s1.primary_node_id, s0.primary_node_id, "{s1:?}");
    assert!(s1.epoch > s0.epoch);
    eprintln!("{total} writes through the move, none failed");

    // Every acked write is readable through the proxy.
    for w in 0..4 {
        let (s, v) = api.get("orders", &format!("w{w}"), "r0").await;
        assert_eq!((s, v), (StatusCode::OK, Some(0)), "w{w}");
    }

    drop(apg);
    let (moves, worst) = lag.await.unwrap();
    eprintln!("shard map moves seen: {moves}, worst apply lag: {worst:?}");
    assert!(moves > 0);
    assert!(worst < Duration::from_millis(50), "apply lag {worst:?}");
    drop_prefix(&c, &prefix).await;
    c.shutdown().await;
}

/// A proxy restarted while etcd is unreachable serves from its local cache
/// within 200 ms.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn proxy_cold_starts_from_its_cache() {
    let Some(etcd) = etcd() else { return };
    let Some(bin) = apg_bin() else { return };
    let _serial = SERIAL.lock().await;
    let (mut c, prefix) = apg_cluster(etcd.clone()).await;
    c.start_nodes(&["az-a"], 1).await;
    let dir = tempfile::tempdir().unwrap();
    let mut apg = Apg::start(&bin, &etcd, &prefix, "apg-1", &dir.path().join("apg"));
    create_tenant(&c, "acme", Default::default()).await;
    let key = api_key(&c, "acme", pb::ApiKeyRole::TenantAdmin).await;
    apg.wait_ready(Duration::from_secs(15)).await;
    let api = Rest::new(&apg, "acme", Some(&key));
    until("create", StatusCode::CREATED, || {
        api.create_table("orders", 2, "NON_HA_SINGLE_NODE")
    })
    .await;
    until("write", StatusCode::OK, || {
        api.upsert("orders", "p", "r", 7)
    })
    .await;
    // Let the cache catch up with everything written so far.
    tokio::time::sleep(Duration::from_millis(500)).await;

    let dead = format!("http://{}", free_addr());
    let t0 = apg.restart_with(&[dead]);
    let api = Rest::new(&apg, "acme", Some(&key));
    let served = loop {
        // The traffic listener may open a moment after the management one.
        if apg.ready().await
            && let Ok(r) = api
                .req(
                    reqwest::Method::GET,
                    "/v1/tables/orders/partitions/p/entities/r",
                )
                .send()
                .await
        {
            assert_eq!(r.status(), StatusCode::OK);
            let v: Value = r.json().await.unwrap();
            assert_eq!(v["properties"]["v"], 7);
            break t0.elapsed();
        }
        assert!(t0.elapsed() < Duration::from_secs(10), "never ready");
        tokio::time::sleep(Duration::from_millis(2)).await;
    };
    eprintln!("cold start to first served request, etcd down: {served:?}");
    assert!(served < Duration::from_millis(200), "cold start {served:?}");

    drop(apg);
    drop_prefix(&c, &prefix).await;
    c.shutdown().await;
}

/// An identity provider for tests: an ES256 key and its JWKS over HTTP.
struct Issuer {
    key: ring::signature::EcdsaKeyPair,
    kid: String,
    jwks_url: String,
    _server: tokio::task::JoinHandle<()>,
}

const ISSUER: &str = "https://idp.test";

fn b64(b: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b)
}

impl Issuer {
    async fn start(kid: &str) -> Issuer {
        let key = Self::key();
        // Uncompressed point: 0x04 || x || y.
        let p = ring::signature::KeyPair::public_key(&key).as_ref().to_vec();
        let jwks = json!({ "keys": [{
            "kty": "EC", "crv": "P-256", "alg": "ES256", "use": "sig", "kid": kid,
            "x": b64(&p[1..33]), "y": b64(&p[33..65]),
        }] });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = axum::Router::new().route(
            "/jwks",
            axum::routing::get(move || {
                let j = jwks.clone();
                async move { axum::Json(j) }
            }),
        );
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Issuer {
            key,
            kid: kid.into(),
            jwks_url: format!("http://{addr}/jwks"),
            _server: server,
        }
    }

    fn key() -> ring::signature::EcdsaKeyPair {
        let rng = ring::rand::SystemRandom::new();
        let alg = &ring::signature::ECDSA_P256_SHA256_FIXED_SIGNING;
        let pkcs8 = ring::signature::EcdsaKeyPair::generate_pkcs8(alg, &rng).unwrap();
        ring::signature::EcdsaKeyPair::from_pkcs8(alg, pkcs8.as_ref(), &rng).unwrap()
    }

    fn token(&self, claims: Value) -> String {
        sign(&self.key, &self.kid, claims)
    }

    /// A valid token for `role` (`readonly`, `readwrite` or `admin`).
    fn role(&self, role: &str) -> String {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        self.token(json!({
            "iss": ISSUER, "aud": "cheaptable", "sub": "user-1",
            "iat": now, "exp": now + 600, "ct_role": role,
        }))
    }
}

fn sign(key: &ring::signature::EcdsaKeyPair, kid: &str, claims: Value) -> String {
    let head = json!({ "alg": "ES256", "typ": "JWT", "kid": kid });
    let input = format!(
        "{}.{}",
        b64(head.to_string().as_bytes()),
        b64(claims.to_string().as_bytes())
    );
    let sig = key
        .sign(&ring::rand::SystemRandom::new(), input.as_bytes())
        .unwrap();
    format!("{input}.{}", b64(sig.as_ref()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn jwt_roles_from_the_tenants_identity_provider() {
    let Some(etcd) = etcd() else { return };
    let Some(bin) = apg_bin() else { return };
    let _serial = SERIAL.lock().await;
    let (mut c, prefix) = apg_cluster(etcd.clone()).await;
    c.start_nodes(&["az-a"], 1).await;
    let dir = tempfile::tempdir().unwrap();
    let apg = Apg::start(&bin, &etcd, &prefix, "apg-1", &dir.path().join("apg"));
    let idp = Issuer::start("k1").await;

    c.tenant_admin()
        .await
        .create_tenant(pb::CreateTenantRequest {
            tenant_id: "jwtco".into(),
            jwt: Some(pb::JwtConfig {
                issuer: ISSUER.into(),
                jwks_url: idp.jwks_url.clone(),
                audiences: vec!["cheaptable".into()],
                role_claim: "ct_role".into(),
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    apg.wait_ready(Duration::from_secs(15)).await;

    // The role claim picks the role: admin manages tables...
    let admin = Rest::with_jwt(&apg, "jwtco", &idp.role("admin"));
    until("create jwtco/orders", StatusCode::CREATED, || {
        admin.create_table("orders", 1, "NON_HA_SINGLE_NODE")
    })
    .await;
    // ...readwrite writes...
    let rw = Rest::with_jwt(&apg, "jwtco", &idp.role("readwrite"));
    until("jwt write", StatusCode::OK, || {
        rw.upsert("orders", "p", "r", 42)
    })
    .await;
    assert_eq!(
        rw.create_table("t2", 1, "NON_HA_SINGLE_NODE")
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    // ...readonly only reads.
    let ro = Rest::with_jwt(&apg, "jwtco", &idp.role("readonly"));
    assert_eq!(ro.get("orders", "p", "r").await, (StatusCode::OK, Some(42)));
    assert_eq!(
        ro.upsert("orders", "p", "r", 1).await.status(),
        StatusCode::FORBIDDEN
    );

    // Refused: no token, an unknown role, expired, wrong issuer or audience,
    // a key the issuer does not publish, a tampered payload.
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let claims = |f: &dyn Fn(&mut Value)| {
        let mut v = json!({
            "iss": ISSUER, "aud": "cheaptable", "iat": now, "exp": now + 600,
            "ct_role": "readwrite",
        });
        f(&mut v);
        v
    };
    let refused = [
        (
            "unknown role",
            idp.token(claims(&|v| v["ct_role"] = json!("root"))),
        ),
        (
            "expired",
            idp.token(claims(&|v| v["exp"] = json!(now - 3600))),
        ),
        (
            "issuer",
            idp.token(claims(&|v| v["iss"] = json!("https://evil.test"))),
        ),
        (
            "audience",
            idp.token(claims(&|v| v["aud"] = json!("other"))),
        ),
        ("foreign key", sign(&Issuer::key(), "k1", claims(&|_| {}))),
        ("tampered", {
            let t = idp.role("readonly");
            let mut parts: Vec<String> = t.split('.').map(String::from).collect();
            parts[1] = b64(claims(&|_| {}).to_string().as_bytes());
            parts.join(".")
        }),
    ];
    for (what, token) in &refused {
        let s = Rest::with_jwt(&apg, "jwtco", token)
            .upsert("orders", "p", "r", 666)
            .await
            .status();
        assert!(
            s == StatusCode::UNAUTHORIZED || s == StatusCode::FORBIDDEN,
            "{what}: {s}"
        );
    }
    let s = Rest::new(&apg, "jwtco", None)
        .upsert("orders", "p", "r", 666)
        .await
        .status();
    assert!(
        s == StatusCode::UNAUTHORIZED || s == StatusCode::FORBIDDEN,
        "anonymous: {s}"
    );
    assert_eq!(ro.get("orders", "p", "r").await, (StatusCode::OK, Some(42)));
    // Another tenant's host does not take this tenant's tokens.
    create_tenant(&c, "other", Default::default()).await;
    let cross = Rest::with_jwt(&apg, "other", &idp.role("admin"));
    let s = cross
        .create_table("orders", 1, "NON_HA_SINGLE_NODE")
        .await
        .status();
    assert!(
        s == StatusCode::UNAUTHORIZED || s == StatusCode::FORBIDDEN || s == StatusCode::NOT_FOUND,
        "cross-tenant: {s}"
    );
    assert!(c.table("other", "orders").await.is_none());
    drop(apg);
    drop_prefix(&c, &prefix).await;
    c.shutdown().await;
}

fn p99(mut v: Vec<Duration>) -> Duration {
    v.sort();
    v[(v.len() * 99 / 100).min(v.len() - 1)]
}

/// Spec §8.3 end to end: a tenant flooding a node through the proxy queues
/// behind its own backlog (start-time fair queueing on the node); a quiet
/// tenant on the same node is let in at the next free slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn noisy_tenant_does_not_raise_a_quiet_tenants_latency() {
    let Some(etcd) = etcd() else { return };
    let Some(bin) = apg_bin() else { return };
    let _serial = SERIAL.lock().await;
    let (mut c, prefix) = apg_cluster(etcd.clone()).await;
    // Few slots and slow syncs: the node, not the test, is the bottleneck.
    c.node_max_inflight = Some(4);
    c.start_nodes(&["az-a"], 1).await;
    let node = c.nodes.keys().next().unwrap().clone();
    let dir = tempfile::tempdir().unwrap();
    let apg = Apg::start(&bin, &etcd, &prefix, "apg-1", &dir.path().join("apg"));
    create_tenant(&c, "noisy", Default::default()).await;
    create_tenant(&c, "quiet", Default::default()).await;
    let noisy_key = api_key(&c, "noisy", pb::ApiKeyRole::TenantAdmin).await;
    let quiet_key = api_key(&c, "quiet", pb::ApiKeyRole::TenantAdmin).await;
    apg.wait_ready(Duration::from_secs(15)).await;
    let noisy = Rest::new(&apg, "noisy", Some(&noisy_key));
    let quiet = Rest::new(&apg, "quiet", Some(&quiet_key));
    until("create noisy", StatusCode::CREATED, || {
        noisy.create_table("t", 1, "NON_HA_SINGLE_NODE")
    })
    .await;
    until("create quiet", StatusCode::CREATED, || {
        quiet.create_table("t", 1, "NON_HA_SINGLE_NODE")
    })
    .await;
    until("noisy route", StatusCode::OK, || {
        noisy.upsert("t", "p", "r", 0)
    })
    .await;
    until("quiet route", StatusCode::OK, || {
        quiet.upsert("t", "p", "r", 0)
    })
    .await;
    let sync = Duration::from_millis(10);
    c.nodes[&node].sync_delay.set(sync);

    async fn quiet_run(quiet: &Rest, n: usize) -> Vec<Duration> {
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let t = Instant::now();
            let r = quiet.upsert("t", "p", &format!("r{i}"), i as i64).await;
            assert_eq!(r.status(), StatusCode::OK);
            out.push(t.elapsed());
        }
        out
    }
    let alone = p99(quiet_run(&quiet, 50).await);

    // 64 writers flood the same node.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let noisy_lat = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut flood = vec![];
    for w in 0..64 {
        let r = Rest::new(&apg, "noisy", Some(&noisy_key));
        let (stop, lat) = (stop.clone(), noisy_lat.clone());
        flood.push(tokio::spawn(async move {
            let mut i = 0;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let t = Instant::now();
                let s = r
                    .upsert("t", &format!("w{w}"), &format!("r{i}"), i)
                    .await
                    .status();
                if s == StatusCode::OK {
                    lat.lock().unwrap().push(t.elapsed());
                }
                i += 1;
            }
        }));
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let loaded = p99(quiet_run(&quiet, 50).await);
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for f in flood {
        f.await.unwrap();
    }
    let noisy_p50 = {
        let mut v = noisy_lat.lock().unwrap().clone();
        v.sort();
        v[v.len() / 2]
    };
    eprintln!("quiet p99 alone {alone:?}, under load {loaded:?}; noisy p50 {noisy_p50:?}");
    // FIFO would put each quiet write behind ~60 queued noisy ones, i.e.
    // ~15 rounds of 4 slots: >= 150 ms. Fair queueing: about one round.
    assert!(
        noisy_p50 > loaded,
        "the flood did not queue: noisy p50 {noisy_p50:?}, quiet p99 {loaded:?}"
    );
    assert!(
        loaded < alone + sync * 6,
        "quiet p99 {loaded:?} under load vs {alone:?} alone"
    );
    c.nodes[&node].sync_delay.set(Duration::ZERO);
    drop(apg);
    drop_prefix(&c, &prefix).await;
    c.shutdown().await;
}

/// apg → nodes and controllers over mutual TLS: the controller publishes the
/// internal CA and the proxy's client certificate, its key sealed with the
/// proxies' APG_SECRET_KEY.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn proxy_reaches_nodes_over_mutual_tls() {
    use base64::Engine;
    use cheaptable_control::apg::{UpstreamMaterial, UpstreamTls};
    use cheaptable_integration_tests::pki::TestCa;
    let Some(etcd) = etcd() else { return };
    let Some(bin) = apg_bin() else { return };
    let _serial = SERIAL.lock().await;
    let ca = TestCa::new("cheaptable test CA");
    let (cert_pem, key_pem) = ca.leaf("cheaptable-proxy");
    let secret = [42u8; 32];
    let secret_b64 = base64::engine::general_purpose::STANDARD.encode(secret);
    let prefix = format!("/ct-apg-test/{}/", uuid::Uuid::now_v7());
    let mut c = Cluster::new(etcd.clone()).await;
    c.tls = Some(ca.tls());
    let (p, ca_pem) = (prefix.clone(), ca.ca_pem.clone());
    c.controller_config = Box::new(move |id, endpoint| {
        let mut cfg = ControllerConfig::new(id, endpoint);
        cfg.reconcile_interval = Duration::from_millis(250);
        cfg.election_ttl = Duration::from_secs(2);
        let mut apg = ApgConfig::new(&p, BASE);
        apg.base_domain_tls = "none".into();
        apg.upstream = UpstreamTls {
            enabled: true,
            server_name: Some(cheaptable_net::DEFAULT_SERVER_NAME.into()),
            material: Some(UpstreamMaterial {
                ca_pem: ca_pem.clone(),
                cert_pem: cert_pem.clone(),
                key_pem: key_pem.clone(),
                secret_key: secret,
            }),
            ..Default::default()
        };
        cfg.apg = Some(apg);
        cfg
    });
    c.start_controller("ctl-1").await;
    c.start_nodes(&["az-a"], 1).await;
    let dir = tempfile::tempdir().unwrap();
    let apg = Apg::start_with_env(
        &bin,
        &etcd,
        &prefix,
        "apg-1",
        &dir.path().join("apg"),
        &[("APG_SECRET_KEY", &secret_b64)],
    );
    create_tenant(&c, "acme", Default::default()).await;
    let key = api_key(&c, "acme", pb::ApiKeyRole::TenantAdmin).await;
    apg.wait_ready(Duration::from_secs(15)).await;

    // Table management (proxy → controller) and data (proxy → node), both TLS.
    let r = Rest::new(&apg, "acme", Some(&key));
    until("create over mTLS", StatusCode::CREATED, || {
        r.create_table("orders", 1, "NON_HA_SINGLE_NODE")
    })
    .await;
    until("write over mTLS", StatusCode::OK, || {
        r.upsert("orders", "p", "r", 5)
    })
    .await;
    assert_eq!(r.get("orders", "p", "r").await, (StatusCode::OK, Some(5)));

    // The key is in etcd only sealed.
    let kv = c
        .meta
        .client()
        .get(
            format!("{prefix}resources/certificate/ct.upstream-client"),
            None,
        )
        .await
        .unwrap();
    let stored = String::from_utf8_lossy(kv.kvs()[0].value()).into_owned();
    assert!(stored.contains("key_ciphertext") && !stored.contains("PRIVATE KEY"));
    drop(apg);
    drop_prefix(&c, &prefix).await;
    c.shutdown().await;
}
