//! Remote compaction (spec FR-3.5): a writer with embedded compaction off, and
//! `run_shard_maintenance` compacting the same prefix, as `cheaptable-compactor` does.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use cheaptable_core::entity::PropertyValue;
use cheaptable_core::value::StoredValue;
use cheaptable_storage::compaction::shard_admin;
use cheaptable_storage::{
    MaintenanceConfig, Mutation, Position, ShardStore, ShardStoreConfig, TtlPurge,
    run_shard_maintenance,
};
use slatedb::config::CompactorOptions;
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;
use tokio_util::sync::CancellationToken;

const PREFIX: &str = "tenants/t/tables/tbl/shards/0/";

fn value(n: i64, expires_at_ms: i64) -> StoredValue {
    StoredValue {
        flags: 0,
        etag: n as u64 + 1,
        created_at_ms: 1,
        updated_at_ms: 1,
        expires_at_ms,
        properties: BTreeMap::from([("n".to_string(), PropertyValue::Int64(n))]),
    }
}

fn writer(store: &Arc<dyn ObjectStore>) -> ShardStore {
    ShardStore::new(
        Arc::clone(store),
        PREFIX,
        None,
        ShardStoreConfig {
            embedded_compaction: false,
            manifest_poll_interval: Duration::from_millis(50),
            ..ShardStoreConfig::default()
        },
    )
    .with_epoch(1)
}

fn maintenance(ttl: &TtlPurge) -> MaintenanceConfig {
    MaintenanceConfig {
        compactor: CompactorOptions {
            poll_interval: Duration::from_millis(50),
            ..CompactorOptions::default()
        },
        gc_interval: Duration::from_millis(200),
        gc_min_age: Duration::from_millis(200),
        ttl_purge: ttl.clone(),
    }
}

/// Writes `batches` frames (one L0 each) of `per` keys from LSN `lsn + 1`.
async fn write_l0s(s: &ShardStore, lsn: &mut u64, batches: usize, per: usize, expires: i64) {
    for _ in 0..batches {
        *lsn += 1;
        let muts: Vec<_> = (0..per)
            .map(|i| Mutation::Put {
                pk: format!("p{}", *lsn % 7),
                rk: format!("r{lsn:05}-{i:03}"),
                value: value(*lsn as i64, expires),
            })
            .collect();
        s.apply(
            Position {
                epoch: 1,
                lsn: *lsn,
            },
            &muts,
        )
        .await
        .unwrap();
        s.flush().await.unwrap();
    }
}

async fn l0_count(store: &Arc<dyn ObjectStore>) -> (usize, usize) {
    let admin = shard_admin(Arc::clone(store), PREFIX, &TtlPurge::default());
    let m = admin.read_manifest(None).await.unwrap().expect("manifest");
    (m.l0().len(), m.compacted().len())
}

async fn wait_compacted(store: &Arc<dyn ObjectStore>, below: usize) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (l0, runs) = l0_count(store).await;
        if l0 < below && runs > 0 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "no compaction: {l0} L0s, {runs} runs"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn count_rows(s: &ShardStore, now_ms: i64) -> usize {
    let mut n = 0;
    for p in 0..7 {
        let mut start = None::<String>;
        loop {
            let lo = match &start {
                Some(rk) => std::ops::Bound::Included(rk.as_str()),
                None => std::ops::Bound::Unbounded,
            };
            let page = s
                .query(
                    &format!("p{p}"),
                    lo,
                    std::ops::Bound::Unbounded,
                    1000,
                    now_ms,
                )
                .await
                .unwrap();
            n += page.entities.len();
            match page.next_rk {
                Some(rk) => start = Some(rk),
                None => break,
            }
        }
    }
    n
}

#[tokio::test]
async fn remote_compactor_merges_l0s_under_a_live_writer() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let s = writer(&store);
    s.open().await.unwrap();
    let mut lsn = 0;
    write_l0s(&s, &mut lsn, 8, 20, 0).await;
    assert_eq!(l0_count(&store).await.0, 8, "the writer must not compact");

    let ttl = TtlPurge::default();
    let cancel = CancellationToken::new();
    let task = tokio::spawn({
        let (store, cfg, cancel) = (Arc::clone(&store), maintenance(&ttl), cancel.clone());
        async move { run_shard_maintenance(store, PREFIX, &cfg, cancel).await }
    });
    // Keep writing while compactions commit: the manifest CAS must keep every L0.
    let writes = async {
        for _ in 0..10 {
            write_l0s(&s, &mut lsn, 1, 20, 0).await;
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    };
    tokio::join!(writes, wait_compacted(&store, 8));
    wait_compacted(&store, 4).await;

    assert_eq!(count_rows(&s, 10).await, 18 * 20);
    cancel.cancel();
    task.await.unwrap().unwrap();

    // A cold reopen reads the compacted runs.
    s.close().await.unwrap();
    let s = writer(&store).with_epoch(2);
    assert_eq!(s.open().await.unwrap().lsn, lsn);
    assert_eq!(count_rows(&s, 10).await, 18 * 20);
}

#[tokio::test]
async fn compaction_purges_expired_entities() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let s = writer(&store);
    let mut lsn = 0;
    // Half the rows expired long ago, half never expire.
    write_l0s(&s, &mut lsn, 4, 10, 1).await;
    write_l0s(&s, &mut lsn, 4, 10, 0).await;

    let ttl = TtlPurge::new(Duration::ZERO);
    let cancel = CancellationToken::new();
    let task = tokio::spawn({
        let (store, cfg, cancel) = (Arc::clone(&store), maintenance(&ttl), cancel.clone());
        async move { run_shard_maintenance(store, PREFIX, &cfg, cancel).await }
    });
    wait_compacted(&store, 8).await;
    let stats = ttl.stats();
    let deadline = Instant::now() + Duration::from_secs(10);
    while stats.dropped.load(Ordering::Relaxed) + stats.tombstoned.load(Ordering::Relaxed) < 40 {
        assert!(Instant::now() < deadline, "expired rows not purged");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cancel.cancel();
    task.await.unwrap().unwrap();
    assert_eq!(count_rows(&s, 10).await, 40);
}

#[tokio::test]
async fn a_second_compactor_fences_the_first() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let s = writer(&store);
    let mut lsn = 0;
    write_l0s(&s, &mut lsn, 2, 5, 0).await;
    let ttl = TtlPurge::default();
    let run = |cancel: CancellationToken| {
        let (store, cfg) = (Arc::clone(&store), maintenance(&ttl));
        tokio::spawn(async move { run_shard_maintenance(store, PREFIX, &cfg, cancel).await })
    };
    let (c1, c2) = (CancellationToken::new(), CancellationToken::new());
    let first = run(c1.clone());
    tokio::time::sleep(Duration::from_millis(500)).await;
    let second = run(c2.clone());
    // The first one learns of the newer compactor epoch and stops with an error.
    let r = tokio::time::timeout(Duration::from_secs(20), first)
        .await
        .expect("the stale compactor keeps running")
        .unwrap();
    assert!(r.is_err(), "a fenced compactor must fail");
    write_l0s(&s, &mut lsn, 8, 5, 0).await;
    wait_compacted(&store, 8).await;
    c2.cancel();
    second.await.unwrap().unwrap();
    assert_eq!(count_rows(&s, 10).await, 50);
}
