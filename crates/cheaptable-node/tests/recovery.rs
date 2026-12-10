//! Restart and recovery of an in-process node (spec §3.1, M1 exit criteria).
//!
//! "Crash" here drops the node without flushing; `tests/crash.rs` does the same
//! with a real `SIGKILL`.

mod common;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use cheaptable_proto::v1::BatchOpType;
use cheaptable_storage::ShardState;
use common::*;
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;
use tonic::Code;

fn segments(wal_root: &Path) -> usize {
    fn walk(p: &Path, n: &mut usize) {
        for e in std::fs::read_dir(p).unwrap() {
            let e = e.unwrap();
            if e.file_type().unwrap().is_dir() {
                walk(&e.path(), n);
            } else if e.file_name().to_str().unwrap().starts_with("wal_") {
                *n += 1;
            }
        }
    }
    let mut n = 0;
    walk(wal_root, &mut n);
    n
}

async fn write_set(c: &mut Client, r: &Router, tag: &str, n: usize) {
    for i in 0..n {
        let pk = format!("{tag}-{}", i % 5);
        c.insert(write_req(
            r,
            entity(&pk, &format!("{i:04}"), &[("i", int(i as i64))]),
            None,
        ))
        .await
        .unwrap();
    }
    // One EGT per partition.
    for p in 0..5 {
        let pk = format!("{tag}-{p}");
        let ops = (0..3)
            .map(|j| {
                (
                    BatchOpType::BatchInsert,
                    entity(&pk, &format!("egt{j}"), &[]),
                    None,
                )
            })
            .collect();
        c.batch(batch_req(r, &pk, ops)).await.unwrap();
    }
}

async fn count_set(c: &mut Client, r: &Router, tag: &str) -> usize {
    let mut n = 0;
    for p in 0..5 {
        let got = scan_all(c, r, &format!("{tag}-{p}")).await;
        let egt = got.keys().filter(|k| k.starts_with("egt")).count();
        assert!(egt == 0 || egt == 3, "EGT partially applied: {egt}/3");
        n += got.len();
    }
    n
}

#[tokio::test]
async fn intact_wal_restart_loses_nothing() {
    let os: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let r = Router::new(4);

    let n = TestNode::start(config(4, "fsync", 0), Arc::clone(&os), options(dir.path()))
        .await
        .unwrap();
    let mut c = n.client().await;
    write_set(&mut c, &r, "a", 50).await;
    // A merge and a delete must replay too.
    c.merge(write_req(&r, entity("a-0", "0000", &[("m", int(7))]), None))
        .await
        .unwrap();
    c.delete(delete_req(&r, "a-1", "0001", None)).await.unwrap();
    n.crash().await;

    let n = TestNode::start(config(4, "fsync", 0), Arc::clone(&os), options(dir.path()))
        .await
        .unwrap();
    let replayed: usize = n.node.shards().iter().map(|s| s.recovery.replayed).sum();
    assert_eq!(replayed, 50 + 5 + 2, "every frame came back from the WAL");
    let mut c = n.client().await;
    assert_eq!(count_set(&mut c, &r, "a").await, 50 + 15 - 1);
    let got = c
        .get_entity(get_req(&r, "a-0", "0000"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(int_prop(&got.entity.unwrap(), "m"), Some(7));

    // The shard keeps going from the right LSN.
    write_set(&mut c, &r, "b", 10).await;
    n.stop().await;

    // After a graceful stop everything is in S3 and the WAL has nothing to replay.
    let n = TestNode::start(config(4, "fsync", 0), Arc::clone(&os), options(dir.path()))
        .await
        .unwrap();
    assert_eq!(
        n.node
            .shards()
            .iter()
            .map(|s| s.recovery.replayed)
            .sum::<usize>(),
        0
    );
    let mut c = n.client().await;
    assert_eq!(count_set(&mut c, &r, "a").await, 64);
    assert_eq!(count_set(&mut c, &r, "b").await, 25);
    n.stop().await;
}

#[tokio::test]
async fn wiped_wal_restart_recovers_from_s3() {
    let os: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let r = Router::new(4);

    let n = TestNode::start(config(4, "fsync", 0), Arc::clone(&os), options(dir.path()))
        .await
        .unwrap();
    let mut c = n.client().await;
    write_set(&mut c, &r, "flushed", 40).await;
    let mut flushed = 0;
    for s in n.node.shards() {
        flushed += s.flush().await.unwrap();
    }
    write_set(&mut c, &r, "tail", 40).await;
    n.crash().await;

    // Lose the NVMe.
    std::fs::remove_dir_all(dir.path()).unwrap();
    let n = TestNode::start(config(4, "fsync", 0), Arc::clone(&os), options(dir.path()))
        .await
        .unwrap();
    let s3: u64 = n.node.shards().iter().map(|s| s.recovery.s3_lsn).sum();
    assert!(s3 >= flushed, "S3 holds at least what was flushed");
    let mut c = n.client().await;
    assert_eq!(
        count_set(&mut c, &r, "flushed").await,
        55,
        "flushed data survives"
    );
    // The un-flushed tail may be lost (bounded by the flush window), but every EGT
    // is still all-or-nothing (checked in count_set).
    let tail = count_set(&mut c, &r, "tail").await;
    assert!(tail <= 55);
    // New writes continue after the S3 position.
    write_set(&mut c, &r, "after", 10).await;
    assert_eq!(count_set(&mut c, &r, "after").await, 25);
    n.stop().await;
}

#[tokio::test]
async fn wal_is_truncated_after_s3_flush() {
    let os: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let r = Router::new(1);
    let mut opts = options(dir.path());
    opts.wal_config.segment_bytes = 64 * 1024;
    opts.store_config.memtable_flush_age = Duration::from_millis(200);

    let n = TestNode::start(config(1, "fsync", 0), Arc::clone(&os), opts.clone())
        .await
        .unwrap();
    let mut c = n.client().await;
    let blob = cheaptable_proto::v1::PropertyValue {
        value: Some(cheaptable_proto::v1::property_value::Value::BinaryValue(
            vec![7; 4096],
        )),
    };
    for i in 0..100 {
        c.insert(write_req(
            &r,
            entity("p", &format!("{i:03}"), &[("b", blob.clone())]),
            None,
        ))
        .await
        .unwrap();
    }
    // ~400 KB of frames is 6+ segments of 64 KB; age flush (200 ms) + maintenance
    // (100 ms) reclaim sealed ones, possibly already while writing.
    let before = segments(dir.path());
    let mut after = before;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        after = segments(dir.path());
        if after <= 2 {
            break;
        }
    }
    assert!(
        after <= 2,
        "WAL not truncated: {before} -> {after} segments"
    );
    n.crash().await;

    // Restart replays at most the active segment's tail and loses nothing.
    let n = TestNode::start(config(1, "fsync", 0), Arc::clone(&os), opts)
        .await
        .unwrap();
    let shard = n.node.shards().into_iter().next().unwrap();
    // At most the two segments left (~4 KB frames, 64 KB segments) replay.
    let rec = &shard.recovery;
    assert!(
        rec.replayed <= 32 && rec.s3_lsn + rec.replayed as u64 >= 100,
        "{rec:?}"
    );
    let mut c = n.client().await;
    assert_eq!(scan_all(&mut c, &r, "p").await.len(), 100);
    n.stop().await;
}

#[tokio::test]
async fn buffered_graceful_restart_loses_nothing() {
    let os: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let r = Router::new(4);
    let n = TestNode::start(
        config(4, "buffered", 0),
        Arc::clone(&os),
        options(dir.path()),
    )
    .await
    .unwrap();
    let mut c = n.client().await;
    write_set(&mut c, &r, "a", 60).await;
    n.stop().await;

    let n = TestNode::start(
        config(4, "buffered", 0),
        Arc::clone(&os),
        options(dir.path()),
    )
    .await
    .unwrap();
    let mut c = n.client().await;
    assert_eq!(count_set(&mut c, &r, "a").await, 75);
    n.stop().await;
}

#[tokio::test]
async fn idle_shard_parks_and_reopens() {
    let os: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let r = Router::new(1);
    let mut opts = options(dir.path());
    opts.store_config.idle_park_after = Duration::from_millis(300);
    let n = TestNode::start(config(1, "fsync", 0), Arc::clone(&os), opts.clone())
        .await
        .unwrap();
    let mut c = n.client().await;
    write_set(&mut c, &r, "a", 20).await;
    let shard = n.node.shards().into_iter().next().unwrap();
    for _ in 0..50 {
        if shard.store().state().await == ShardState::Parked {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(shard.store().state().await, ShardState::Parked);
    // Parking flushed to S3, so maintenance truncates the whole WAL: a crash now
    // replays nothing.
    tokio::time::sleep(Duration::from_millis(300)).await;
    n.crash().await;
    let n = TestNode::start(config(1, "fsync", 0), Arc::clone(&os), opts)
        .await
        .unwrap();
    let shard = n.node.shards().into_iter().next().unwrap();
    assert_eq!(shard.recovery.replayed, 0, "{:?}", shard.recovery);
    let mut c = n.client().await;
    assert_eq!(count_set(&mut c, &r, "a").await, 35);
    assert_eq!(
        c.get_entity(get_req(&r, "nope-0", "x"))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    n.stop().await;
}

/// Crash + wiped-NVMe recovery against a real S3-compatible store when
/// `CT_TEST_S3_ENDPOINT` is set, e.g. LocalStack from `deploy/local`:
///
/// ```sh
/// docker compose -f deploy/local/docker-compose.yml up -d localstack
/// CT_TEST_S3_ENDPOINT=http://127.0.0.1:4566 CT_TEST_S3_BUCKET=cheaptable \
///   AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1 \
///   cargo test -p cheaptable-node --test recovery s3_compatible
/// ```
#[tokio::test]
async fn s3_compatible_crash_recovery() {
    let Ok(endpoint) = std::env::var("CT_TEST_S3_ENDPOINT") else {
        eprintln!("skipping: CT_TEST_S3_ENDPOINT not set");
        return;
    };
    let os = cheaptable_storage::s3_object_store(&cheaptable_storage::S3Config {
        bucket: std::env::var("CT_TEST_S3_BUCKET").unwrap_or_else(|_| "cheaptable".into()),
        region: std::env::var("AWS_REGION").ok(),
        endpoint: Some(endpoint),
        allow_http: true,
    })
    .unwrap();
    // A fresh tenant prefix per run.
    let tenant = format!(
        "it-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    );
    let cfg = || {
        cheaptable_node::StaticConfig::from_json(&format!(
            r#"{{"tables":[{{"tenant_id":"{tenant}","table_id":"{TABLE}","shard_count":2}}]}}"#
        ))
        .unwrap()
    };
    let dir = tempfile::tempdir().unwrap();
    let r = Router::new(2);

    let n = TestNode::start(cfg(), Arc::clone(&os), options(dir.path()))
        .await
        .unwrap();
    let mut c = n.client().await;
    write_set(&mut c, &r, "a", 30).await;
    for s in n.node.shards() {
        s.flush().await.unwrap();
    }
    write_set(&mut c, &r, "b", 30).await;
    n.crash().await;

    // Intact NVMe: everything comes back.
    let n = TestNode::start(cfg(), Arc::clone(&os), options(dir.path()))
        .await
        .unwrap();
    let mut c = n.client().await;
    assert_eq!(count_set(&mut c, &r, "a").await, 45);
    assert_eq!(count_set(&mut c, &r, "b").await, 45);
    n.crash().await;

    // Wiped NVMe: the flushed set comes back from S3.
    std::fs::remove_dir_all(dir.path()).unwrap();
    let n = TestNode::start(cfg(), Arc::clone(&os), options(dir.path()))
        .await
        .unwrap();
    let mut c = n.client().await;
    assert_eq!(count_set(&mut c, &r, "a").await, 45);
    n.stop().await;
}
