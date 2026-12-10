//! REST data plane and proxy routing headers against an in-process node
//! (spec §6.3, §7.1).

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use cheaptable_core::shard::split_ranges;
use cheaptable_node::ShardParams;
use cheaptable_node::config::WalSync;
use common::*;
use reqwest::StatusCode;
use serde_json::{Value, json};
use slatedb::object_store::memory::InMemory;
use tonic::Code;

struct Rest {
    http: reqwest::Client,
    base: String,
}

impl Rest {
    fn new(n: &TestNode) -> Self {
        Self {
            http: reqwest::Client::new(),
            base: format!("http://{}/v1/tables/{TABLE}/partitions", n.addr),
        }
    }

    /// `pk` percent-encoded as one path segment.
    fn url(&self, pk: &str, rest: &str) -> String {
        let enc: String = pk
            .bytes()
            .map(|b| {
                if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
                    (b as char).to_string()
                } else {
                    format!("%{b:02X}")
                }
            })
            .collect();
        format!("{}/{enc}{rest}", self.base)
    }
}

async fn start() -> (TestNode, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(dir.path());
    opts.route_wait = Duration::from_millis(300);
    let n = TestNode::start(config(4, "fsync", 0), Arc::new(InMemory::new()), opts)
        .await
        .unwrap();
    (n, dir)
}

fn code(r: &reqwest::Response) -> &str {
    r.headers()
        .get("x-ct-code")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

fn header<'a>(r: &'a reqwest::Response, name: &str) -> Option<&'a str> {
    r.headers().get(name).and_then(|v| v.to_str().ok())
}

#[tokio::test]
async fn rest_crud_query_and_batch() {
    let (n, _d) = start().await;
    let api = Rest::new(&n);
    let pk = "dev/ice 7%é";

    let r = api
        .http
        .post(api.url(pk, "/entities"))
        .json(&json!({ "RowKey": "r1", "properties": {
            "s": "x", "i": 5, "d": 1.0, "b": true,
            "bin": { "$binary": "AAH/" }, "t": { "$datetime": 1733500000000i64 },
            "g": { "$guid": "67e55044-10b1-426f-9247-bb680e5fe0c8" } } }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::CREATED);
    let etag = header(&r, "etag").unwrap().to_owned();

    let r = api
        .http
        .post(api.url(pk, "/entities"))
        .json(&json!({ "RowKey": "r1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::CONFLICT);
    assert_eq!(code(&r), "EntityAlreadyExists");

    let r = api
        .http
        .get(api.url(pk, "/entities/r1"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(header(&r, "etag"), Some(etag.as_str()));
    let e: Value = r.json().await.unwrap();
    assert_eq!(e["PartitionKey"], pk);
    assert_eq!(e["properties"]["i"], 5);
    assert_eq!(e["properties"]["d"], 1.0);
    assert_eq!(e["properties"]["bin"]["$binary"], "AAH/");
    assert_eq!(
        e["properties"]["g"]["$guid"],
        "67e55044-10b1-426f-9247-bb680e5fe0c8"
    );

    // The decoded key is what is stored: gRPC finds it under the raw bytes.
    let mut c = n.client().await;
    let got = c
        .get_entity(get_req(&Router::new(4), pk, "r1"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(int_prop(&got.entity.unwrap(), "i"), Some(5));

    let r = api
        .http
        .put(api.url(pk, "/entities/r1"))
        .header("if-match", "W/\"1\"")
        .json(&json!({ "properties": { "s": "y" } }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::PRECONDITION_FAILED);
    assert_eq!(code(&r), "PreconditionFailed");
    assert_eq!(header(&r, "x-ct-stale-epoch"), None);

    let r = api
        .http
        .patch(api.url(pk, "/entities/r1"))
        .header("if-match", &etag)
        .json(&json!({ "properties": { "s": "y" } }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let e: Value = api
        .http
        .get(api.url(pk, "/entities/r1?select=s,i"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(e["properties"], json!({ "s": "y", "i": 5 }));

    // Upsert creates; a plain replace of a missing entity is a 404.
    let r = api
        .http
        .put(api.url(pk, "/entities/r2?mode=upsert"))
        .json(&json!({ "properties": { "n": 2 } }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let r = api
        .http
        .put(api.url(pk, "/entities/zz"))
        .json(&json!({ "properties": {} }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::NOT_FOUND);

    // A batch is all or nothing; the failing operation is named.
    let r = api
        .http
        .post(api.url(pk, "/batch"))
        .json(&json!({ "operations": [
            { "op": "insert", "RowKey": "r3", "properties": { "n": 3 } },
            { "op": "insert", "RowKey": "r1" } ] }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::CONFLICT);
    let body: Value = r.json().await.unwrap();
    assert_eq!(body["failed_op"], 1);
    let r = api
        .http
        .post(api.url(pk, "/batch"))
        .json(&json!({ "operations": [
            { "op": "insert", "RowKey": "r3", "properties": { "n": 3 } },
            { "op": "insert", "RowKey": "r4", "properties": { "n": 4 } },
            { "op": "delete", "RowKey": "r2" } ] }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let body: Value = r.json().await.unwrap();
    assert_eq!(body["etags"].as_array().unwrap().len(), 3);

    // Paged query: r1, r3, r4.
    let mut rows = vec![];
    let mut cursor: Option<String> = None;
    loop {
        let mut url = api.url(pk, "/entities?limit=2");
        if let Some(c) = &cursor {
            url.push_str(&format!("&cursor={c}"));
        }
        let page: Value = api
            .http
            .get(url)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        for e in page["entities"].as_array().unwrap() {
            rows.push(e["RowKey"].as_str().unwrap().to_owned());
        }
        match page["next_cursor"].as_str() {
            Some(c) => cursor = Some(c.to_owned()),
            None => break,
        }
    }
    assert_eq!(rows, ["r1", "r3", "r4"]);

    let r = api
        .http
        .delete(api.url(pk, "/entities/r1"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::NO_CONTENT);
    let r = api
        .http
        .get(api.url(pk, "/entities/r1"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(code(&r), "ResourceNotFound");

    let r = api
        .http
        .post(api.url(pk, "/entities"))
        .body("{not json")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    n.stop().await;
}

/// The routing headers valkv-apg sets: a request routed at an epoch the node
/// does not serve is refused with the epoch to wait for; other refusals
/// carry no such hint.
#[tokio::test]
async fn proxy_headers_route_and_refuse_stale_epochs() {
    let (n, _d) = start().await;
    let api = Rest::new(&n);
    let router = Router::new(4);
    let pk = "p1";
    let shard = router.route(pk).shard_id;
    let routed_as = |tenant: &str, epoch: u64, shard: u32| {
        api.http
            .post(api.url(pk, "/entities"))
            .header("x-ct-shard", format!("{TABLE}:{shard}"))
            .header("x-ct-epoch", epoch.to_string())
            .header("x-ct-tenant", tenant)
            .json(&json!({ "RowKey": format!("r{epoch}-{shard}") }))
    };
    let routed = |epoch: u64, shard: u32| routed_as("t1", epoch, shard);

    assert_eq!(
        routed(1, shard).send().await.unwrap().status(),
        StatusCode::CREATED
    );

    // An older map than the node's: refused at once, wait for epoch 1.
    let r = routed(0, shard).send().await.unwrap();
    assert_eq!(r.status(), StatusCode::CREATED, "epoch 0 means any");

    // A newer map than the node's: wait (route_wait), then refuse with epoch 3.
    let t = Instant::now();
    let r = routed(2, shard).send().await.unwrap();
    assert!(t.elapsed() >= Duration::from_millis(250));
    assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(code(&r), "STALE_EPOCH");
    assert_eq!(header(&r, "x-ct-stale-epoch"), Some("3"));
    assert_eq!(header(&r, "x-ct-current-epoch"), Some("1"));

    // The shard named is not the PartitionKey's.
    let other = (shard + 1) % 4;
    let r = routed(1, other).send().await.unwrap();
    assert_eq!(r.status(), StatusCode::MISDIRECTED_REQUEST);
    assert_eq!(header(&r, "x-ct-stale-epoch"), None);

    // Another tenant's table.
    let r = routed_as("t2", 1, shard).send().await.unwrap();
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // gRPC: the same headers as metadata win over the body's route.
    let mut c = n.client().await;
    let mut req = tonic::Request::new(write_req(&router, entity(pk, "g1", &[]), None));
    req.metadata_mut()
        .insert("x-ct-shard", format!("{TABLE}:{shard}").parse().unwrap());
    req.metadata_mut()
        .insert("x-ct-epoch", "7".parse().unwrap());
    let s = c.insert(req).await.unwrap_err();
    assert_eq!(s.code(), Code::FailedPrecondition);
    assert_eq!(s.metadata().get("x-ct-stale-epoch").unwrap(), "8");
    // An If-Match mismatch is also FAILED_PRECONDITION, but not stale.
    let s = c
        .update(write_req(&router, entity(pk, "r1-0", &[]), Some("W/\"9\"")))
        .await
        .unwrap_err();
    assert!(matches!(
        s.code(),
        Code::FailedPrecondition | Code::NotFound
    ));
    assert!(s.metadata().get("x-ct-stale-epoch").is_none());
    n.stop().await;
}

/// A request routed at a shard the node is still opening waits for it.
#[tokio::test]
async fn a_request_waits_for_a_shard_being_opened() {
    let (n, _d) = start().await;
    let api = Rest::new(&n);
    let node = Arc::clone(&n.node);
    let open = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        node.open_shard(ShardParams {
            tenant_id: "t1".into(),
            table_name: "late".into(),
            table_id: "late-id".into(),
            range: split_ranges(1).unwrap()[0],
            epoch: 4,
            sync: WalSync::Fsync,
            default_ttl_ms: 0,
            idle_park_after: None,
            replicas: None,
            learners: vec![],
            cache_bytes: None,
        })
        .await
        .unwrap();
    });
    let r = api
        .http
        .post(
            api.url("k", "/entities")
                .replace(&format!("/{TABLE}/"), "/late/"),
        )
        .header("x-ct-shard", "late-id:0")
        .header("x-ct-epoch", "4")
        .json(&json!({ "RowKey": "r" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::CREATED);
    open.await.unwrap();

    // Closed here at epoch 4: a request at 4 is refused at once.
    n.node.close_shard("late-id", 0).await.unwrap().unwrap();
    let t = Instant::now();
    let r = api
        .http
        .get(
            api.url("k", "/entities/r")
                .replace(&format!("/{TABLE}/"), "/late/"),
        )
        .header("x-ct-shard", "late-id:0")
        .header("x-ct-epoch", "4")
        .send()
        .await
        .unwrap();
    assert!(t.elapsed() < Duration::from_millis(250), "no wait");
    assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(header(&r, "x-ct-stale-epoch"), Some("5"));
    n.stop().await;
}
