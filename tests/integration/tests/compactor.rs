//! Remote compaction and deleted-table S3 GC (spec FR-3.5, §6.2, M5 tasks 1–2):
//! nodes with `--remote-compaction`, an in-process `cheaptable-compactor`.

use std::sync::Arc;
use std::time::Duration;

use cheaptable_compactor::{Compactor, CompactorConfig};
use cheaptable_integration_tests::*;
use cheaptable_meta::{CompactorClaim, GcRecord};
use cheaptable_storage::compaction::shard_admin;
use cheaptable_storage::{ShardStoreConfig, TtlPurge, shard_prefix};
use slatedb::config::{CheckpointOptions, CompactorOptions};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::path::Path as ObjectPath;
use tokio_util::sync::CancellationToken;

async fn objects_under(os: &Arc<dyn ObjectStore>, prefix: &str) -> usize {
    use futures::StreamExt;
    os.list(Some(&ObjectPath::from(prefix.trim_end_matches('/'))))
        .count()
        .await
}

fn compactor(c: &Cluster) -> (Compactor, CancellationToken) {
    let mut cfg = CompactorConfig::new("cmp-1");
    cfg.scan_interval = Duration::from_millis(200);
    cfg.lease_ttl = Duration::from_secs(2);
    cfg.table_gc_grace = Duration::ZERO;
    cfg.pinned_retry = Duration::from_millis(300);
    cfg.retry_after = Duration::from_millis(300);
    cfg.maintenance.compactor = CompactorOptions {
        poll_interval: Duration::from_millis(100),
        ..CompactorOptions::default()
    };
    cfg.maintenance.gc_interval = Duration::from_millis(500);
    cfg.maintenance.gc_min_age = Duration::from_secs(1);
    (
        Compactor::new(c.meta.clone(), Arc::clone(&c.os), cfg),
        CancellationToken::new(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_compactor_maintains_shards_and_deletes_tables() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    c.store_config = ShardStoreConfig {
        embedded_compaction: false,
        memtable_flush_age: Duration::from_millis(100),
        manifest_poll_interval: Duration::from_millis(100),
        ..ShardStoreConfig::default()
    };
    c.start_controller("ctl-1").await;
    c.start_node("node-1", "az-a").await;
    let mut admin = c.admin().await;
    let t = admin
        .create_table(create_req(
            "t1",
            "events",
            DurabilityMode::NonHaSingleNode,
            2,
        ))
        .await
        .unwrap()
        .into_inner();

    let (cmp, cancel) = compactor(&c);
    let run = tokio::spawn(cmp.run(cancel.clone()));
    let claims = c.meta.keys().compactors();
    wait_until("both shards claimed", Duration::from_secs(10), || async {
        c.meta.list::<CompactorClaim>(&claims).await.unwrap().len() == 2
    })
    .await;

    // Many small L0s (100 ms flush age), compacted by the remote worker.
    let r = Router::new(&c, "t1", "events");
    for round in 0..12 {
        for i in 0..10 {
            r.upsert(&format!("p{i}"), &format!("r{round}"), round)
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let prefix0 = shard_prefix("t1", &t.table_id, 0);
    let admin0 = shard_admin(Arc::clone(&c.os), &prefix0, &TtlPurge::default());
    wait_until("shard 0 compacted", Duration::from_secs(30), || async {
        let m = admin0.read_manifest(None).await.unwrap().unwrap();
        !m.compacted().is_empty()
    })
    .await;
    for round in 0..12 {
        for i in 0..10 {
            assert_eq!(
                r.get(&format!("p{i}"), &format!("r{round}")).await.unwrap(),
                Some(round)
            );
        }
    }

    // A live checkpoint (a backup) pins shard 0: GC keeps it, deletes shard 1.
    let cp = admin0
        .create_detached_checkpoint(&CheckpointOptions {
            lifetime: Some(Duration::from_secs(3600)),
            name: Some("ct-backup-test".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    admin
        .delete_table(cheaptable_proto::v1::DeleteTableRequest {
            tenant: tenant("t1"),
            table_name: "events".into(),
            if_exists: false,
        })
        .await
        .unwrap();
    let gc_key = c.meta.keys().gc(&t.table_id);
    wait_until("table torn down", Duration::from_secs(15), || async {
        c.meta.get::<GcRecord>(&gc_key).await.unwrap().is_some()
    })
    .await;
    wait_until("shard claims released", Duration::from_secs(10), || async {
        c.meta
            .list::<CompactorClaim>(&format!("{claims}shards/"))
            .await
            .unwrap()
            .is_empty()
    })
    .await;
    let prefix1 = shard_prefix("t1", &t.table_id, 1);
    wait_until(
        "unpinned shard deleted",
        Duration::from_secs(15),
        || async { objects_under(&c.os, &prefix1).await == 0 },
    )
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        objects_under(&c.os, &prefix0).await > 0,
        "pinned shard kept"
    );
    assert!(c.meta.get::<GcRecord>(&gc_key).await.unwrap().is_some());

    // The pin goes away: the whole table prefix and the record go.
    admin0.delete_checkpoint(cp.id).await.unwrap();
    wait_until("table prefix deleted", Duration::from_secs(15), || async {
        c.meta.get::<GcRecord>(&gc_key).await.unwrap().is_none()
    })
    .await;
    assert_eq!(objects_under(&c.os, &t.s3_prefix).await, 0);

    cancel.cancel();
    run.await.unwrap().unwrap();
    assert!(
        c.meta
            .list::<CompactorClaim>(&claims)
            .await
            .unwrap()
            .is_empty()
    );
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_compactors_shards_move_to_another() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    c.store_config.embedded_compaction = false;
    c.start_controller("ctl-1").await;
    c.start_node("node-1", "az-a").await;
    let mut admin = c.admin().await;
    admin
        .create_table(create_req("t1", "a", DurabilityMode::NonHaSingleNode, 3))
        .await
        .unwrap();

    let (mut cfg1, mut cfg2) = (CompactorConfig::new("cmp-1"), CompactorConfig::new("cmp-2"));
    for cfg in [&mut cfg1, &mut cfg2] {
        cfg.scan_interval = Duration::from_millis(200);
        cfg.lease_ttl = Duration::from_secs(2);
    }
    cfg1.max_shards = 2;
    let c1 = CancellationToken::new();
    let r1 = tokio::spawn(Compactor::new(c.meta.clone(), Arc::clone(&c.os), cfg1).run(c1.clone()));
    let claims = c.meta.keys().compactors();
    let owners = || async {
        let mut v: Vec<String> = c
            .meta
            .list::<CompactorClaim>(&claims)
            .await
            .unwrap()
            .into_iter()
            .map(|v| v.value.compactor_id)
            .collect();
        v.sort();
        v
    };
    wait_until(
        "cmp-1 holds its maximum",
        Duration::from_secs(10),
        || async { owners().await == ["cmp-1", "cmp-1"] },
    )
    .await;
    let c2 = CancellationToken::new();
    let r2 = tokio::spawn(Compactor::new(c.meta.clone(), Arc::clone(&c.os), cfg2).run(c2.clone()));
    wait_until("cmp-2 takes the third", Duration::from_secs(10), || async {
        owners().await == ["cmp-1", "cmp-1", "cmp-2"]
    })
    .await;
    // cmp-1 dies without releasing anything: its lease expires.
    r1.abort();
    let _ = r1.await;
    wait_until(
        "cmp-2 holds every shard",
        Duration::from_secs(15),
        || async { owners().await == ["cmp-2", "cmp-2", "cmp-2"] },
    )
    .await;
    c1.cancel();
    c2.cancel();
    r2.await.unwrap().unwrap();
    c.shutdown().await;
}
