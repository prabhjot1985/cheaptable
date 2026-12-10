//! M2 exit criteria (spec §13): a 6-node cluster over 3 AZs provisions a 6-shard
//! HA table and a 1-shard Non-HA table, balanced across the AZs, and `DrainNode`
//! moves every shard off a node without losing data.

use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use cheaptable_integration_tests::*;
use cheaptable_meta::{ShardRecord, ShardState};
use cheaptable_proto::v1 as pb;

const AZS: [&str; 3] = ["az-a", "az-b", "az-c"];

fn az_of(c: &Cluster, node: &str) -> String {
    c.nodes[node].az.clone()
}

fn assert_ha_layout(c: &Cluster, shards: &[ShardRecord]) {
    for s in shards {
        let azs: BTreeSet<String> = std::iter::once(&s.primary_node_id)
            .chain(&s.replicas)
            .map(|n| az_of(c, n))
            .collect();
        assert_eq!(s.replicas.len(), 2, "{s:?}");
        assert_eq!(
            azs.len(),
            3,
            "shard {} not spread over 3 AZs: {s:?}",
            s.shard_id
        );
    }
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn six_nodes_three_azs_create_drain_delete() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    c.start_controller("ctl-1").await;
    c.start_nodes(&AZS, 2).await;
    let mut admin = c.admin().await;
    let mut ops = c.cluster_admin().await;

    let nodes = ops
        .list_nodes(pb::ListNodesRequest::default())
        .await
        .unwrap()
        .into_inner()
        .nodes;
    assert_eq!(nodes.len(), 6);
    assert!(nodes.iter().all(|n| n.state() == NodeState::Ready));

    // --- CreateTable: 6-shard HA ---
    let ha = admin
        .create_table(create_req("acme", "events", DurabilityMode::HaMultiAz, 6))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ha.status(), TableStatus::Active);
    assert_eq!(ha.shard_count, 6);
    assert_eq!(
        ha.s3_prefix,
        format!("tenants/acme/tables/{}/", ha.table_id)
    );
    let shards = c.shards(&ha.table_id).await;
    assert_eq!(shards.len(), 6);
    assert_ha_layout(&c, &shards);
    // Balanced: 2 primaries per AZ, 1 primary and 3 copies per node.
    let mut primaries_per_az: HashMap<String, u32> = HashMap::new();
    let mut per_node: HashMap<&str, (u32, u32)> = HashMap::new();
    for s in &shards {
        assert_eq!(s.state, ShardState::Active);
        assert_eq!(s.epoch, 1);
        *primaries_per_az
            .entry(az_of(&c, &s.primary_node_id))
            .or_default() += 1;
        per_node.entry(&s.primary_node_id).or_default().0 += 1;
        for r in std::iter::once(&s.primary_node_id).chain(&s.replicas) {
            per_node.entry(r).or_default().1 += 1;
        }
    }
    assert!(
        primaries_per_az.values().all(|&n| n == 2),
        "{primaries_per_az:?}"
    );
    assert_eq!(per_node.len(), 6);
    assert!(per_node.values().all(|&p| p == (1, 3)), "{per_node:?}");
    // Routing published, pointing at each primary.
    let routes = c.routes("acme", "events").await;
    assert_eq!(routes.len(), 6);
    for (r, s) in routes.iter().zip(&shards) {
        assert_eq!(r.primary_node_id, s.primary_node_id);
        assert_eq!(
            r.primary_grpc_addr,
            c.nodes[&s.primary_node_id].addr().to_string()
        );
        assert_eq!(
            (r.hash_start, r.hash_end, r.epoch),
            (s.hash_start, s.hash_end, 1)
        );
    }

    // --- CreateTable: 1-shard Non-HA ---
    let nonha = admin
        .create_table(create_req(
            "acme",
            "cache",
            DurabilityMode::NonHaSingleNode,
            0,
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(nonha.status(), TableStatus::Active);
    assert_eq!(nonha.shard_count, 1);
    assert_eq!(nonha.non_ha_wal_sync(), pb::NonHaWalSync::Fsync);
    let owner_shards = c.shards(&nonha.table_id).await;
    assert_eq!(owner_shards.len(), 1);
    assert!(owner_shards[0].replicas.is_empty());
    let owner = owner_shards[0].primary_node_id.clone();

    // --- Data through the routing table ---
    let rh = Router::new(&c, "acme", "events");
    let rn = Router::new(&c, "acme", "cache");
    write_rows(&rh, 120, 0).await;
    write_rows(&rn, 40, 1000).await;
    check_rows(&rh, 120, 0).await;
    check_rows(&rn, 40, 1000).await;

    // --- DrainNode: the Non-HA owner (also primary / backup of HA shards) ---
    let held_before = shards
        .iter()
        .filter(|s| s.primary_node_id == owner || s.replicas.contains(&owner))
        .count()
        + 1;
    let drained = c.drain(&owner, false, 30).await;
    assert!(drained.complete, "{drained:?}");
    assert_eq!(drained.remaining_shards, 0);
    assert_eq!(drained.moved_shards as usize, held_before);
    assert!(drained.errors.is_empty(), "{:?}", drained.errors);

    let after = c.shards(&ha.table_id).await;
    assert_ha_layout(&c, &after);
    for (b, a) in shards.iter().zip(&after) {
        assert!(!a.members().any(|m| m == owner), "{a:?}");
        assert_eq!(a.state, ShardState::Active);
        assert_eq!(a.handoff_from, None);
        // The drained node's AZ keeps its copy (its AZ peer took over).
        if b.members().any(|m| m == owner) {
            assert!(a.members().any(|m| az_of(&c, m) == az_of(&c, &owner)));
        }
        let epoch = if b.primary_node_id == owner { 2 } else { 1 };
        assert_eq!(a.epoch, epoch, "shard {}", a.shard_id);
    }
    let moved = c.shards(&nonha.table_id).await;
    assert_ne!(moved[0].primary_node_id, owner);
    assert_eq!(moved[0].epoch, 2);
    // Same AZ preferred for a Non-HA handoff.
    assert_eq!(az_of(&c, &moved[0].primary_node_id), az_of(&c, &owner));

    // Nothing lost: the old owner flushed to S3 before the new one opened.
    check_rows(&rh, 120, 0).await;
    check_rows(&rn, 40, 1000).await;
    write_rows(&rh, 120, 5000).await;
    write_rows(&rn, 40, 6000).await;
    check_rows(&rh, 120, 5000).await;
    check_rows(&rn, 40, 6000).await;
    for r in c.routes("acme", "events").await {
        assert_ne!(r.primary_node_id, owner);
        assert_eq!(r.state, ShardState::Active);
    }
    // The drained node holds nothing, on disk or in etcd.
    let drained_node = &c.nodes[&owner];
    assert!(drained_node.node.shards().is_empty());
    let (n, meta, key) = (
        std::sync::Arc::clone(&drained_node.node),
        c.meta.clone(),
        c.meta.keys().node_reports(&owner),
    );
    wait_until(
        "the drained node to clean up",
        Duration::from_secs(10),
        || {
            let (n, meta, key) = (n.clone(), meta.clone(), key.clone());
            async move {
                n.local_wal_dirs().is_empty() && meta.snapshot(&key).await.unwrap().kvs.is_empty()
            }
        },
    )
    .await;
    let listed = ops
        .list_nodes(pb::ListNodesRequest::default())
        .await
        .unwrap()
        .into_inner()
        .nodes;
    let n = listed.iter().find(|n| n.node_id == owner).unwrap();
    assert_eq!(n.state(), NodeState::Draining);
    assert_eq!(n.total_shards, 0);

    // A new table avoids the draining node.
    let t2 = admin
        .create_table(create_req("acme", "more", DurabilityMode::HaMultiAz, 3))
        .await
        .unwrap()
        .into_inner();
    assert!(
        c.shards(&t2.table_id)
            .await
            .iter()
            .all(|s| !s.members().any(|m| m == owner))
    );

    ops.undrain_node(pb::UndrainNodeRequest {
        node_id: owner.clone(),
    })
    .await
    .unwrap();
    let listed = ops
        .list_nodes(pb::ListNodesRequest::default())
        .await
        .unwrap()
        .into_inner()
        .nodes;
    assert!(listed.iter().all(|n| n.state() == NodeState::Ready));

    // --- GetShardMap ---
    let map = ops
        .get_shard_map(pb::GetShardMapRequest {
            tenant: tenant("acme"),
            table_name: "events".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(map.shards.len(), 6);
    assert_eq!(map.table.unwrap().table_id, ha.table_id);
    assert!(map.shards.iter().all(|s| !s.primary_grpc_addr.is_empty()));

    // --- DeleteTable ---
    for name in ["events", "cache", "more"] {
        admin
            .delete_table(pb::DeleteTableRequest {
                tenant: tenant("acme"),
                table_name: name.into(),
                if_exists: false,
            })
            .await
            .unwrap();
    }
    // Routing goes at once; the rest once nodes released the shards.
    assert!(c.routes("acme", "events").await.is_empty());
    let meta = c.meta.clone();
    wait_until("tables to be removed", Duration::from_secs(15), || {
        let meta = meta.clone();
        async move {
            meta.snapshot(&meta.keys().tables())
                .await
                .unwrap()
                .kvs
                .is_empty()
                && meta
                    .snapshot(&meta.keys().shards())
                    .await
                    .unwrap()
                    .kvs
                    .is_empty()
                && meta
                    .snapshot(&meta.keys().reports())
                    .await
                    .unwrap()
                    .kvs
                    .is_empty()
        }
    })
    .await;
    let gc = c.meta.snapshot(&c.meta.keys().gc_queue()).await.unwrap();
    assert_eq!(gc.kvs.len(), 3);
    wait_until("WAL directories to go", Duration::from_secs(5), || async {
        c.nodes.values().all(|n| n.node.local_wal_dirs().is_empty())
    })
    .await;
    assert!(c.nodes.values().all(|n| n.node.shards().is_empty()));
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_restart_reopens_its_shards() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    c.start_controller("ctl-1").await;
    c.start_nodes(&AZS, 1).await;
    let mut admin = c.admin().await;
    let t = admin
        .create_table(create_req("t1", "kv", DurabilityMode::NonHaSingleNode, 3))
        .await
        .unwrap()
        .into_inner();
    let r = Router::new(&c, "t1", "kv");
    write_rows(&r, 60, 0).await;
    drop(r);

    // Graceful restart of every node: flush, leave, come back, reopen.
    let ids: Vec<(String, String)> = c
        .nodes
        .values()
        .map(|n| (n.id.clone(), n.az.clone()))
        .collect();
    for (id, az) in &ids {
        c.stop_node(id).await;
        c.start_node(id, az).await;
    }
    let r = Router::new(&c, "t1", "kv");
    check_rows(&r, 60, 0).await;
    write_rows(&r, 60, 100).await;
    drop(r);

    // Crash every node (no flush): the lease expires, the WAL survives, and a
    // restart under a new lease replays it. Nothing acknowledged is lost.
    for (id, _) in &ids {
        c.crash_node(id).await;
    }
    let meta = c.meta.clone();
    wait_until("leases to expire", Duration::from_secs(10), || {
        let meta = meta.clone();
        async move {
            meta.snapshot(&meta.keys().nodes())
                .await
                .unwrap()
                .kvs
                .is_empty()
        }
    })
    .await;
    let mut ops = c.cluster_admin().await;
    let down = ops
        .list_nodes(pb::ListNodesRequest::default())
        .await
        .unwrap()
        .into_inner()
        .nodes;
    assert_eq!(down.len(), 3);
    assert!(down.iter().all(|n| n.state() == NodeState::Down));
    for (id, az) in &ids {
        c.start_node(id, az).await;
    }
    let r = Router::new(&c, "t1", "kv");
    check_rows(&r, 60, 100).await;
    let shards = c.shards(&t.table_id).await;
    assert!(
        shards
            .iter()
            .all(|s| s.epoch == 1 && s.state == ShardState::Active)
    );
    drop(r);
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drain_moves_shards_off_a_dead_node() {
    // Non-HA: an HA primary on a dead node fails over by itself (tests/ha.rs).
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    c.start_controller("ctl-1").await;
    c.start_nodes(&AZS, 2).await;
    let mut admin = c.admin().await;
    let t = admin
        .create_table(create_req("t1", "kv", DurabilityMode::NonHaSingleNode, 3))
        .await
        .unwrap()
        .into_inner();
    let r = Router::new(&c, "t1", "kv");
    write_rows(&r, 30, 0).await;
    // Flush to S3 so the rows survive losing the primary's disk.
    for n in c.nodes.values() {
        for s in n.node.shards() {
            s.flush().await.unwrap();
        }
    }
    drop(r);
    let before = c.shards(&t.table_id).await;
    let victim = before[0].primary_node_id.clone();
    c.crash_node(&victim).await;

    // Graceful: the dead node cannot confirm it flushed, so its primaries stay.
    let res = c.drain(&victim, false, 3).await;
    assert!(!res.complete, "{res:?}");
    assert!(!res.errors.is_empty());
    for (b, a) in before.iter().zip(c.shards(&t.table_id).await.iter()) {
        if b.primary_node_id == victim {
            assert_eq!(a, b, "a primary moved without the node's confirmation");
        }
    }
    // Forced: moved; the rows survive because they were flushed.
    let res = c.drain(&victim, true, 30).await;
    assert!(res.complete, "{res:?}");
    let after = c.shards(&t.table_id).await;
    for s in &after {
        assert!(!s.members().any(|m| m == victim), "{s:?}");
    }
    let r = Router::new(&c, "t1", "kv");
    check_rows(&r, 30, 0).await;
    drop(r);
    c.shutdown().await;
}

/// Opt-in Non-HA failover: once the owner's node has been down for
/// `non_ha_failover_after`, its shards reopen from S3 elsewhere by themselves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_ha_shards_reopen_elsewhere_when_opted_in() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    c.controller_config = Box::new(|id, endpoint| {
        let mut cfg = cheaptable_control::ControllerConfig::new(id, endpoint);
        cfg.reconcile_interval = Duration::from_millis(250);
        cfg.election_ttl = Duration::from_secs(2);
        cfg.non_ha_failover_after = Some(Duration::from_secs(1));
        cfg
    });
    c.start_controller("ctl-1").await;
    c.start_nodes(&AZS, 1).await;
    let t = c
        .admin()
        .await
        .create_table(create_req("t1", "kv", DurabilityMode::NonHaSingleNode, 2))
        .await
        .unwrap()
        .into_inner();
    let r = Router::new(&c, "t1", "kv");
    write_rows(&r, 30, 0).await;
    for n in c.nodes.values() {
        for s in n.node.shards() {
            s.flush().await.unwrap();
        }
    }
    drop(r);
    let before = c.shards(&t.table_id).await;
    let victim = before[0].primary_node_id.clone();
    c.crash_node(&victim).await;

    wait_until(
        "shards moved off the dead node",
        Duration::from_secs(30),
        || async {
            c.shards(&t.table_id)
                .await
                .iter()
                .all(|s| s.state == ShardState::Active && !s.members().any(|m| m == victim))
        },
    )
    .await;
    for (b, a) in before.iter().zip(c.shards(&t.table_id).await.iter()) {
        if b.primary_node_id == victim {
            assert_eq!(a.epoch, b.epoch + 1, "{a:?}");
        }
    }
    let r = Router::new(&c, "t1", "kv");
    check_rows(&r, 30, 0).await;
    r.upsert("after", "row", 1).await.unwrap();
    drop(r);
    c.shutdown().await;
}
