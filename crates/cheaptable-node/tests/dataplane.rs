//! DataPlane gRPC behaviour against an in-process node (spec FR-5.3, §5.3).

mod common;

use std::sync::Arc;
use std::time::Duration;

use cheaptable_node::shard::now_ms;
use cheaptable_proto::v1::{BatchOpType, GetEntityRequest, UpsertMode};
use common::*;
use slatedb::object_store::memory::InMemory;
use tonic::Code;

async fn start(wal_sync: &str, ttl: u64) -> (TestNode, Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let n = TestNode::start(
        config(4, wal_sync, ttl),
        Arc::new(InMemory::new()),
        options(dir.path()),
    )
    .await
    .unwrap();
    (n, Router::new(4), dir)
}

fn ct_code(s: &tonic::Status) -> String {
    s.metadata()
        .get("x-ct-code")
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default()
}

#[tokio::test]
async fn crud_and_optimistic_concurrency() {
    for mode in ["fsync", "buffered"] {
        let (n, r, _d) = start(mode, 0).await;
        let mut c = n.client().await;

        let e1 = c
            .insert(write_req(&r, entity("p", "a", &[("x", int(1))]), None))
            .await
            .unwrap()
            .into_inner()
            .etag;
        let err = c
            .insert(write_req(&r, entity("p", "a", &[]), None))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::AlreadyExists);
        assert_eq!(ct_code(&err), "EntityAlreadyExists");

        let got = c
            .get_entity(get_req(&r, "p", "a"))
            .await
            .unwrap()
            .into_inner();
        let got = got.entity.unwrap();
        assert_eq!(got.etag, e1);
        assert_eq!(int_prop(&got, "x"), Some(1));

        // Update with a stale ETag fails; with the current one it succeeds.
        let e2 = c
            .update(write_req(&r, entity("p", "a", &[("y", int(2))]), Some(&e1)))
            .await
            .unwrap()
            .into_inner()
            .etag;
        assert_ne!(e1, e2);
        let err = c
            .update(write_req(&r, entity("p", "a", &[]), Some(&e1)))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition);
        assert_eq!(ct_code(&err), "PreconditionFailed");
        let got = c
            .get_entity(get_req(&r, "p", "a"))
            .await
            .unwrap()
            .into_inner()
            .entity
            .unwrap();
        assert_eq!(
            int_prop(&got, "x"),
            None,
            "update replaces the whole entity"
        );
        assert_eq!(int_prop(&got, "y"), Some(2));

        // Update / Merge / Delete of a missing entity is 404.
        let err = c
            .update(write_req(&r, entity("p", "nope", &[]), None))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let err = c
            .merge(write_req(&r, entity("p", "nope", &[]), Some("*")))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);

        // Merge keeps other properties.
        let e3 = c
            .merge(write_req(&r, entity("p", "a", &[("z", int(3))]), Some("*")))
            .await
            .unwrap()
            .into_inner()
            .etag;
        let got = c
            .get_entity(get_req(&r, "p", "a"))
            .await
            .unwrap()
            .into_inner()
            .entity
            .unwrap();
        assert_eq!(
            (int_prop(&got, "y"), int_prop(&got, "z")),
            (Some(2), Some(3))
        );
        assert_eq!(got.etag, e3);

        // Projection.
        let mut req = get_req(&r, "p", "a");
        req.select = vec!["z".into()];
        let got = c
            .get_entity(req)
            .await
            .unwrap()
            .into_inner()
            .entity
            .unwrap();
        assert_eq!(got.properties.len(), 1);

        // Upserts.
        let mut up = write_req(&r, entity("p", "b", &[("k", int(1))]), None);
        up.upsert_mode = UpsertMode::UpsertMerge as i32;
        c.upsert(up.clone()).await.unwrap();
        up.entity = Some(entity("p", "b", &[("l", int(2))]));
        c.upsert(up.clone()).await.unwrap();
        let got = c
            .get_entity(get_req(&r, "p", "b"))
            .await
            .unwrap()
            .into_inner()
            .entity
            .unwrap();
        assert_eq!(
            (int_prop(&got, "k"), int_prop(&got, "l")),
            (Some(1), Some(2))
        );
        up.upsert_mode = UpsertMode::UpsertReplace as i32;
        up.entity = Some(entity("p", "b", &[("m", int(3))]));
        c.upsert(up.clone()).await.unwrap();
        let got = c
            .get_entity(get_req(&r, "p", "b"))
            .await
            .unwrap()
            .into_inner()
            .entity
            .unwrap();
        assert_eq!(got.properties.len(), 1);
        up.if_match = Some("*".into());
        assert_eq!(
            c.upsert(up).await.unwrap_err().code(),
            Code::InvalidArgument
        );

        // Delete honours If-Match.
        let err = c
            .delete(delete_req(&r, "p", "a", Some(&e1)))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition);
        c.delete(delete_req(&r, "p", "a", Some(&e3))).await.unwrap();
        assert_eq!(
            c.get_entity(get_req(&r, "p", "a"))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        assert_eq!(
            c.delete(delete_req(&r, "p", "a", None))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        // Re-insert after delete works.
        c.insert(write_req(&r, entity("p", "a", &[]), None))
            .await
            .unwrap();
        n.stop().await;
    }
}

#[tokio::test]
async fn validation_and_routing() {
    let (n, r, _d) = start("fsync", 0).await;
    let mut c = n.client().await;

    let err = c
        .insert(write_req(&r, entity("p", "a", &[("ETag", int(1))]), None))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = c
        .insert(write_req(&r, entity("", "a", &[]), None))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Stale epoch, unknown shard, wrong shard.
    let mut req = write_req(&r, entity("p", "a", &[]), None);
    req.route.as_mut().unwrap().expected_epoch = 7;
    let err = c.insert(req.clone()).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(ct_code(&err), "STALE_EPOCH");
    assert_eq!(err.metadata().get("x-ct-current-epoch").unwrap(), "1");
    req.route.as_mut().unwrap().shard_id = 99;
    assert_eq!(
        ct_code(&c.insert(req.clone()).await.unwrap_err()),
        "STALE_EPOCH"
    );
    let mut req = write_req(&r, entity("p", "a", &[]), None);
    let route = req.route.as_mut().unwrap();
    route.shard_id = (route.shard_id + 1) % 4;
    assert_eq!(ct_code(&c.insert(req).await.unwrap_err()), "WRONG_SHARD");

    // Tenant mismatch.
    let mut req = get_req(&r, "p", "a");
    req.tenant = Some(cheaptable_proto::v1::TenantContext {
        tenant_id: "someone-else".into(),
        ..Default::default()
    });
    assert_eq!(
        c.get_entity(req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    n.stop().await;
}

#[tokio::test]
async fn query_ranges_and_continuation() {
    let (n, r, _d) = start("fsync", 0).await;
    let mut c = n.client().await;
    for i in 0..25 {
        c.insert(write_req(
            &r,
            entity("p", &format!("r{i:02}"), &[("i", int(i))]),
            None,
        ))
        .await
        .unwrap();
    }
    c.insert(write_req(&r, entity("q", "r00", &[]), None))
        .await
        .unwrap();

    // Pages of 10 with a cursor.
    let mut req = query_req(&r, "p", 10);
    let mut seen = vec![];
    let mut pages = 0;
    loop {
        let resp = c.query(req.clone()).await.unwrap().into_inner();
        pages += 1;
        seen.extend(resp.entities.into_iter().map(|e| e.row_key));
        match resp.next_cursor {
            Some(cur) => req.cursor = Some(cur),
            None => break,
        }
    }
    assert_eq!(pages, 3);
    let want: Vec<_> = (0..25).map(|i| format!("r{i:02}")).collect();
    assert_eq!(seen, want);

    // [r05, r08)
    let mut req = query_req(&r, "p", 0);
    req.rk_start = Some("r05".into());
    req.rk_end = Some("r08".into());
    let rks: Vec<_> = c
        .query(req)
        .await
        .unwrap()
        .into_inner()
        .entities
        .into_iter()
        .map(|e| e.row_key)
        .collect();
    assert_eq!(rks, ["r05", "r06", "r07"]);

    // A cursor is bound to its partition.
    let cur = c
        .query(query_req(&r, "p", 1))
        .await
        .unwrap()
        .into_inner()
        .next_cursor
        .unwrap();
    let mut other = query_req(&r, "q", 1);
    other.cursor = Some(cur);
    assert_eq!(
        c.query(other).await.unwrap_err().code(),
        Code::InvalidArgument
    );

    let mut cross = query_req(&r, "p", 1);
    cross.partition_key.clear();
    assert_eq!(
        c.query(cross).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    n.stop().await;
}

#[tokio::test]
async fn egt_is_all_or_nothing() {
    let (n, r, _d) = start("fsync", 0).await;
    let mut c = n.client().await;
    let e = c
        .insert(write_req(&r, entity("p", "exists", &[("v", int(1))]), None))
        .await
        .unwrap()
        .into_inner()
        .etag;

    // Op 2 fails its If-Match: nothing in the batch is applied.
    let err = c
        .batch(batch_req(
            &r,
            "p",
            vec![
                (BatchOpType::BatchInsert, entity("p", "new1", &[]), None),
                (BatchOpType::BatchInsert, entity("p", "new2", &[]), None),
                (
                    BatchOpType::BatchUpdate,
                    entity("p", "exists", &[("v", int(2))]),
                    Some("W/\"1\""),
                ),
            ],
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.metadata().get("x-ct-failed-op").unwrap(), "2");
    for rk in ["new1", "new2"] {
        assert_eq!(
            c.get_entity(get_req(&r, "p", rk)).await.unwrap_err().code(),
            Code::NotFound
        );
    }

    // All succeed together.
    let etags = c
        .batch(batch_req(
            &r,
            "p",
            vec![
                (BatchOpType::BatchInsert, entity("p", "new1", &[]), None),
                (
                    BatchOpType::BatchUpsertMerge,
                    entity("p", "new2", &[("a", int(1))]),
                    None,
                ),
                (
                    BatchOpType::BatchMerge,
                    entity("p", "exists", &[("w", int(9))]),
                    Some(&e),
                ),
                (BatchOpType::BatchDelete, entity("p", "new3", &[]), None),
            ],
        ))
        .await;
    // `new3` does not exist, so the delete fails and the whole batch aborts.
    assert_eq!(etags.unwrap_err().code(), Code::NotFound);
    let etags = c
        .batch(batch_req(
            &r,
            "p",
            vec![
                (BatchOpType::BatchInsert, entity("p", "new1", &[]), None),
                (
                    BatchOpType::BatchUpsertMerge,
                    entity("p", "new2", &[("a", int(1))]),
                    None,
                ),
                (
                    BatchOpType::BatchMerge,
                    entity("p", "exists", &[("w", int(9))]),
                    Some(&e),
                ),
            ],
        ))
        .await
        .unwrap()
        .into_inner()
        .etags;
    assert_eq!(etags.len(), 3);
    let got = scan_all(&mut c, &r, "p").await;
    assert_eq!(got.len(), 3);
    assert_eq!(int_prop(&got["exists"], "w"), Some(9));
    assert_eq!(int_prop(&got["exists"], "v"), Some(1));

    // Batch-level rules.
    let mixed = batch_req(
        &r,
        "p",
        vec![
            (BatchOpType::BatchInsert, entity("p", "x", &[]), None),
            (BatchOpType::BatchInsert, entity("other", "y", &[]), None),
        ],
    );
    let err = c.batch(mixed).await.unwrap_err();
    assert_eq!(ct_code(&err), "CrossPartitionBatchNotSupported");
    let dup = batch_req(
        &r,
        "p",
        vec![
            (BatchOpType::BatchInsert, entity("p", "x", &[]), None),
            (BatchOpType::BatchInsert, entity("p", "x", &[]), None),
        ],
    );
    assert_eq!(
        c.batch(dup).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let too_many = batch_req(
        &r,
        "p",
        (0..101)
            .map(|i| {
                (
                    BatchOpType::BatchInsert,
                    entity("p", &format!("m{i}"), &[]),
                    None,
                )
            })
            .collect(),
    );
    assert_eq!(
        c.batch(too_many).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    n.stop().await;
}

#[tokio::test]
async fn ttl_expiry() {
    let (n, r, _d) = start("fsync", 1).await; // default TTL 1 s
    let mut c = n.client().await;
    let mut e = entity("p", "short", &[]);
    e.expires_at_ms = Some(now_ms() + 300);
    c.insert(write_req(&r, e, None)).await.unwrap();
    let mut forever = entity("p", "forever", &[]);
    forever.expires_at_ms = Some(0);
    c.insert(write_req(&r, forever, None)).await.unwrap();
    c.insert(write_req(&r, entity("p", "default", &[]), None))
        .await
        .unwrap();

    let got = c
        .get_entity(get_req(&r, "p", "default"))
        .await
        .unwrap()
        .into_inner();
    let exp = got
        .entity
        .unwrap()
        .expires_at_ms
        .expect("default TTL applied");
    assert!(exp > now_ms() && exp <= now_ms() + 1000);
    assert_eq!(scan_all(&mut c, &r, "p").await.len(), 3);

    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        c.get_entity(get_req(&r, "p", "short"))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    // An expired entity counts as absent: Insert succeeds again.
    c.insert(write_req(&r, entity("p", "short", &[]), None))
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(1100)).await;
    let left = scan_all(&mut c, &r, "p").await;
    assert_eq!(left.keys().collect::<Vec<_>>(), ["forever"]);
    n.stop().await;
}

/// Many clients increment one counter with read → If-Match update and retry on
/// 412. With correct per-entity serialization, no increment is lost.
#[tokio::test]
async fn concurrent_if_match_increments_are_not_lost() {
    for mode in ["fsync", "buffered"] {
        let (n, r, _d) = start(mode, 0).await;
        let mut c = n.client().await;
        c.insert(write_req(&r, entity("ctr", "x", &[("n", int(0))]), None))
            .await
            .unwrap();
        let workers = 16;
        let per = 20;
        let mut tasks = vec![];
        for _ in 0..workers {
            let mut c = n.client().await;
            let r = r.clone();
            tasks.push(tokio::spawn(async move {
                let mut conflicts = 0;
                for _ in 0..per {
                    loop {
                        let cur = c
                            .get_entity(GetEntityRequest {
                                ..get_req(&r, "ctr", "x")
                            })
                            .await
                            .unwrap()
                            .into_inner()
                            .entity
                            .unwrap();
                        let v = int_prop(&cur, "n").unwrap();
                        let upd = write_req(
                            &r,
                            entity("ctr", "x", &[("n", int(v + 1))]),
                            Some(&cur.etag),
                        );
                        match c.update(upd).await {
                            Ok(_) => break,
                            Err(s) if s.code() == Code::FailedPrecondition => conflicts += 1,
                            Err(s) => panic!("{s}"),
                        }
                    }
                }
                conflicts
            }));
        }
        let mut conflicts = 0;
        for t in tasks {
            conflicts += t.await.unwrap();
        }
        let got = c
            .get_entity(get_req(&r, "ctr", "x"))
            .await
            .unwrap()
            .into_inner()
            .entity
            .unwrap();
        assert_eq!(int_prop(&got, "n"), Some(workers * per), "mode {mode}");
        assert!(conflicts > 0, "test should exercise conflicts");
        n.stop().await;
    }
}

/// Concurrent writers to many partitions share group-commit batches.
#[tokio::test]
async fn concurrent_writes_across_partitions() {
    let (n, r, _d) = start("fsync", 0).await;
    let mut tasks = vec![];
    for w in 0..32 {
        let mut c = n.client().await;
        let r = r.clone();
        tasks.push(tokio::spawn(async move {
            for i in 0..25 {
                c.insert(write_req(
                    &r,
                    entity(&format!("pk{w}"), &format!("{i:03}"), &[("i", int(i))]),
                    None,
                ))
                .await
                .unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let mut c = n.client().await;
    for w in 0..32 {
        assert_eq!(scan_all(&mut c, &r, &format!("pk{w}")).await.len(), 25);
    }
    let applied: u64 = n.node.shards().iter().map(|s| s.applied_lsn()).sum();
    assert_eq!(applied, 32 * 25);
    n.stop().await;
}

#[tokio::test]
async fn healthz() {
    let (n, _r, _d) = start("fsync", 0).await;
    let mut s = tokio::net::TcpStream::connect(n.addr).await.unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    s.write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut buf = String::new();
    s.read_to_string(&mut buf).await.unwrap();
    assert!(buf.starts_with("HTTP/1.1 200"), "{buf}");
    assert!(buf.ends_with("ok"));
    let _ = string("unused");
    n.stop().await;
}
