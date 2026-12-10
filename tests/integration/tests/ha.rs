//! M3 exit criteria (spec §13): HA shards replicate every write to a backup
//! before acking it, and fail over without losing an acked write: on a primary
//! crash (RTO < 5 s), a restart in place, and a zombie primary cut off from
//! etcd and its backups, which can neither write nor serve reads once fenced.

use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, Instant};

use cheaptable_control::ControllerConfig;
use cheaptable_integration_tests::*;
use cheaptable_meta::{ReportState, ShardRecord, ShardReport, ShardState};
use cheaptable_proto::v1 as pb;
use pb::DurabilityMode;
use tonic::Code;

const AZS: [&str; 3] = ["az-a", "az-b", "az-c"];

async fn ha_cluster(etcd: Vec<String>) -> Cluster {
    let mut c = Cluster::new(etcd).await;
    c.controller_config = Box::new(|id, endpoint| {
        let mut cfg = ControllerConfig::new(id, endpoint);
        cfg.create_timeout = Duration::from_secs(10);
        cfg.reconcile_interval = Duration::from_millis(250);
        cfg.election_ttl = Duration::from_secs(2);
        cfg.heal_grace = Duration::from_secs(2);
        cfg
    });
    c.start_controller("ctl-1").await;
    c
}

async fn create_ha(c: &Cluster, name: &str) -> String {
    c.admin()
        .await
        .create_table(create_req("acme", name, DurabilityMode::HaMultiAz, 1))
        .await
        .unwrap()
        .into_inner()
        .table_id
}

/// Waits until shard 0 is `ACTIVE` and each member reports it `READY` at
/// its epoch (the backups caught up with the primary).
async fn settled(c: &Cluster, table_id: &str, timeout: Duration) -> ShardRecord {
    let deadline = Instant::now() + timeout;
    loop {
        let s = c.shard(table_id, 0).await;
        let mut ok = s.state == ShardState::Active;
        for n in s.log_members() {
            let r = c
                .meta
                .get::<ShardReport>(&c.meta.keys().report(n, table_id, 0))
                .await
                .unwrap()
                .map(|v| v.value);
            ok &= r.is_some_and(|r| r.epoch == s.epoch && r.state == ReportState::Ready);
        }
        if ok {
            return s;
        }
        assert!(Instant::now() < deadline, "shard never settled: {s:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn rt(c: &Cluster) -> Router<'_> {
    Router::new(c, "acme", "orders")
}

async fn write_rows(r: &Router<'_>, n: i64, base: i64) {
    for i in 0..n {
        r.upsert(&format!("pk{i}"), "row", base + i).await.unwrap();
    }
}

async fn check_rows(r: &Router<'_>, n: i64, base: i64) {
    for i in 0..n {
        assert_eq!(
            r.get(&format!("pk{i}"), "row").await.unwrap(),
            Some(base + i),
            "pk{i}"
        );
    }
}

fn spread(c: &Cluster, s: &ShardRecord) -> BTreeSet<String> {
    s.log_members()
        .into_iter()
        .map(|n| c.nodes[n].az.clone())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primary_crash_fails_over_and_heals_without_losing_acked_writes() {
    let Some(etcd) = etcd() else { return };
    let mut c = ha_cluster(etcd).await;
    c.start_nodes(&AZS, 2).await;
    let table_id = create_ha(&c, "orders").await;
    write_rows(&rt(&c), 100, 0).await;
    let s0 = settled(&c, &table_id, Duration::from_secs(10)).await;
    let old = s0.primary_node_id.clone();

    // SIGKILL-like crash: nothing flushed to S3, the lease runs out.
    let t0 = Instant::now();
    c.crash_node(&old).await;
    rt(&c).upsert("pk0", "row", 1000).await.unwrap();
    let rto = t0.elapsed();
    eprintln!("failover RTO: {rto:?}");
    assert!(rto < Duration::from_secs(5), "RTO {rto:?}");
    let s1 = c.shard(&table_id, 0).await;
    assert_eq!(s1.epoch, s0.epoch + 1, "{s1:?}");
    assert_ne!(s1.primary_node_id, old);
    assert!(s0.replicas.contains(&s1.primary_node_id), "{s1:?}");
    assert_eq!(rt(&c).get("pk0", "row").await.unwrap(), Some(1000));
    for i in 1..100 {
        assert_eq!(rt(&c).get(&format!("pk{i}"), "row").await.unwrap(), Some(i));
    }

    // Healing: the crashed node's place goes to the spare node in its AZ,
    // which copies the log from the new primary.
    let deadline = Instant::now() + Duration::from_secs(20);
    let s2 = loop {
        let s = settled(&c, &table_id, Duration::from_secs(20)).await;
        if !s.log_members().contains(&old.as_str()) {
            break s;
        }
        assert!(Instant::now() < deadline, "never healed: {s:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(s2.replicas.len(), 2, "{s2:?}");
    assert_eq!(spread(&c, &s2).len(), 3, "{s2:?}");

    // The healed backup holds the whole log: lose the primary again.
    write_rows(&rt(&c), 100, 2000).await;
    let s2b = settled(&c, &table_id, Duration::from_secs(10)).await;
    c.crash_node(&s2b.primary_node_id).await;
    check_rows(&rt(&c), 100, 2000).await;
    let s3 = c.shard(&table_id, 0).await;
    assert_eq!(s3.epoch, s2b.epoch + 1, "{s3:?}");
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primary_restarted_in_place_reopens_at_a_new_epoch() {
    let Some(etcd) = etcd() else { return };
    let mut c = ha_cluster(etcd).await;
    c.start_nodes(&AZS, 1).await;
    let table_id = create_ha(&c, "orders").await;
    write_rows(&rt(&c), 50, 0).await;
    let s0 = settled(&c, &table_id, Duration::from_secs(10)).await;
    let p = s0.primary_node_id.clone();
    let az = c.nodes[&p].az.clone();

    // Back before its lease expired: the node may not reopen the epoch it
    // crashed at (it may have written frames at it that never got a backup),
    // so it asks for a new one and the controller fails over.
    c.crash_node(&p).await;
    c.start_node(&p, &az).await;
    let deadline = Instant::now() + Duration::from_secs(15);
    let s1 = loop {
        let s = c.shard(&table_id, 0).await;
        if s.epoch > s0.epoch && s.state == ShardState::Active {
            break s;
        }
        assert!(Instant::now() < deadline, "no new epoch: {s:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    check_rows(&rt(&c), 50, 0).await;
    write_rows(&rt(&c), 50, 500).await;
    check_rows(&rt(&c), 50, 500).await;
    let s2 = settled(&c, &table_id, Duration::from_secs(10)).await;
    assert_eq!(s2.log_members().len(), 3, "{s1:?}");
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zombie_primary_is_fenced() {
    let Some(etcd) = etcd() else { return };
    let mut c = ha_cluster(etcd).await;
    let mut links = HashMap::new();
    for az in AZS {
        let id = format!("{az}-1");
        links.insert(id.clone(), c.start_linked_node(&id, az).await);
    }
    let table_id = create_ha(&c, "orders").await;
    write_rows(&rt(&c), 50, 0).await;
    let s0 = settled(&c, &table_id, Duration::from_secs(10)).await;
    let p = s0.primary_node_id.clone();

    // Cut the primary off from etcd and from its backups; clients still reach it.
    links[&p].cut();
    c.cut_peers(&p, true);
    let mut zombie = c.data_plane(&p).await;
    let route = Some(pb::ShardRoute {
        table_id: table_id.clone(),
        shard_id: 0,
        expected_epoch: s0.epoch,
    });
    let get = |pk: &str| pb::GetEntityRequest {
        tenant: tenant("acme"),
        route: route.clone(),
        partition_key: pk.into(),
        row_key: "row".into(),
        select: vec![],
    };
    // No backup acks it: the write fails (and is never applied).
    let err = zombie
        .upsert(pb::WriteEntityRequest {
            tenant: tenant("acme"),
            route: route.clone(),
            entity: Some(entity("pk1", "row", -1)),
            if_match: None,
            upsert_mode: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");
    // No backup confirms its read lease any more: reads stop too.
    let err = zombie.get_entity(get("pk2")).await.unwrap_err();
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");

    // The others fail over without it and take writes.
    let deadline = Instant::now() + Duration::from_secs(15);
    let s1 = loop {
        let s = c.shard(&table_id, 0).await;
        if s.epoch > s0.epoch && s.state == ShardState::Active {
            break s;
        }
        assert!(Instant::now() < deadline, "no failover: {s:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_ne!(s1.primary_node_id, p);
    rt(&c).upsert("pk2", "row", 777).await.unwrap();
    let err = zombie.get_entity(get("pk2")).await.unwrap_err();
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");

    // Healed, the old primary rejoins as a backup; its unacked write is gone.
    links[&p].heal();
    c.cut_peers(&p, false);
    let s2 = settled(&c, &table_id, Duration::from_secs(15)).await;
    assert!(s2.replicas.contains(&p), "{s2:?}");
    assert_eq!(rt(&c).get("pk1", "row").await.unwrap(), Some(1));
    assert_eq!(rt(&c).get("pk2", "row").await.unwrap(), Some(777));

    // And it holds the log: fail over onto the old zombie or the other backup.
    write_rows(&rt(&c), 50, 100).await;
    settled(&c, &table_id, Duration::from_secs(10)).await;
    c.crash_node(&s2.primary_node_id).await;
    check_rows(&rt(&c), 50, 100).await;
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn force_failover_promotes_the_chosen_backup_without_losing_writes() {
    let Some(etcd) = etcd() else { return };
    let mut c = ha_cluster(etcd).await;
    c.start_nodes(&AZS, 1).await;
    let table_id = create_ha(&c, "orders").await;
    write_rows(&rt(&c), 100, 0).await;
    let s0 = settled(&c, &table_id, Duration::from_secs(10)).await;
    let target = s0.replicas[1].clone();

    let mut admin = c.cluster_admin().await;
    let bad = admin
        .force_failover(pb::ForceFailoverRequest {
            table_id: table_id.clone(),
            shard_id: 0,
            target_node_id: "nope".into(),
            timeout_sec: 1,
        })
        .await
        .unwrap_err();
    assert_eq!(bad.code(), Code::InvalidArgument, "{bad:?}");

    let r = admin
        .force_failover(pb::ForceFailoverRequest {
            table_id: table_id.clone(),
            shard_id: 0,
            target_node_id: target.clone(),
            timeout_sec: 10,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(r.complete, "{r:?}");
    assert_eq!(r.epoch, s0.epoch + 1);
    // Every write was acked on the old primary and a backup, and the target
    // caught up (settled): its log is as long, so it wins.
    assert_eq!(r.primary_node_id, target);
    let s1 = c.shard(&table_id, 0).await;
    assert_eq!(s1.primary_node_id, target);
    assert!(s1.failover_to.is_none(), "{s1:?}");
    assert!(s1.replicas.contains(&s0.primary_node_id), "{s1:?}");
    check_rows(&rt(&c), 100, 0).await;
    write_rows(&rt(&c), 100, 500).await;
    check_rows(&rt(&c), 100, 500).await;
    settled(&c, &table_id, Duration::from_secs(10)).await;
    c.shutdown().await;
}

/// A drained backup is replaced add-first: the new backup joins as a learner
/// while the old one still counts, and is swapped in once it holds every
/// acknowledged write; the shard never runs with fewer than two backups.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn drained_backup_is_replaced_only_after_its_successor_caught_up() {
    let Some(etcd) = etcd() else { return };
    let mut c = ha_cluster(etcd).await;
    c.start_nodes(&AZS, 2).await;
    let table_id = create_ha(&c, "orders").await;
    write_rows(&rt(&c), 50, 0).await;
    let s0 = settled(&c, &table_id, Duration::from_secs(10)).await;
    let old = s0.replicas[0].clone();

    // Writers keep going through the change; every acked write is recorded.
    let stop = std::sync::atomic::AtomicBool::new(false);
    let acked = std::sync::Mutex::new(Vec::new());
    let writer = async {
        let r = rt(&c);
        let mut i = 0i64;
        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
            if r.upsert(&format!("w{i}"), "row", i).await.is_ok() {
                acked.lock().unwrap().push(i);
            }
            i += 1;
        }
    };
    // Watch the record: while a backup joins, the old one is still a voter.
    let watcher = async {
        let mut seen = None;
        for _ in 0..600 {
            let s = c.shard(&table_id, 0).await;
            if let Some(j) = &s.joining {
                assert_eq!(j.replaces, old);
                assert!(s.replicas.contains(&old), "{s:?}");
                assert_eq!(s.replicas.len(), 2, "{s:?}");
                seen = Some(j.node_id.clone());
            }
            if let (Some(n), None) = (&seen, &s.joining) {
                return (n.clone(), s);
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("no add-first replacement observed");
    };
    let change = async {
        let (res, w) = tokio::join!(c.drain(&old, false, 30), watcher);
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        (res, w)
    };
    let ((res, (joined, swapped)), ()) = tokio::join!(change, writer);
    assert!(res.complete, "{res:?}");
    assert!(swapped.replicas.contains(&joined), "{swapped:?}");
    assert!(
        !swapped.log_members().contains(&old.as_str()),
        "{swapped:?}"
    );
    assert_eq!(spread(&c, &swapped).len(), 3, "{swapped:?}");

    // The new backup holds the log: lose the primary.
    let s1 = settled(&c, &table_id, Duration::from_secs(10)).await;
    c.crash_node(&s1.primary_node_id).await;
    check_rows(&rt(&c), 50, 0).await;
    let acked = acked.lock().unwrap().clone();
    assert!(!acked.is_empty());
    for i in acked {
        assert_eq!(
            rt(&c).get(&format!("w{i}"), "row").await.unwrap(),
            Some(i),
            "w{i}"
        );
    }
    c.shutdown().await;
}
