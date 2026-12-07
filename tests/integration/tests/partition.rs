//! A node cut off from etcd keeps serving what it hosts (etcd loss is not a
//! data-plane outage), and lets go of a shard only once another node took it
//! over: SlateDB fences it out, and after reconnecting it never reopens the
//! shard or reports it again.

use std::time::Duration;

use cheaptable_integration_tests::*;
use cheaptable_meta::{NodeRecord, ShardRecord};
use cheaptable_proto::v1 as pb;
use pb::data_plane_client::DataPlaneClient;
use pb::node_control_client::NodeControlClient;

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

async fn registered(c: &Cluster, id: &str) -> bool {
    c.meta
        .get::<NodeRecord>(&c.meta.keys().node(id))
        .await
        .unwrap()
        .is_some()
}

async fn wait_registered(c: &Cluster, id: &str, want: bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while registered(c, id).await != want {
        assert!(
            std::time::Instant::now() < deadline,
            "{id} registered != {want}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_cut_off_from_etcd_keeps_serving() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    c.start_controller("ctl-1").await;
    let link = c.start_linked_node("az-a-1", "az-a").await;
    wait_registered(&c, "az-a-1", true).await;
    let mut admin = c.admin().await;
    let t = admin
        .create_table(create_req("t1", "solo", DurabilityMode::NonHaSingleNode, 2))
        .await
        .unwrap()
        .into_inner();
    let before = c.shards(&t.table_id).await;
    let r = Router::new(&c, "t1", "solo");
    write_rows(&r, 20, 0).await;

    // Cut for longer than the 3 s lease: etcd forgets the node.
    link.cut();
    wait_registered(&c, "az-a-1", false).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(c.nodes["az-a-1"].node.shards().len(), 2, "still hosting");
    // Reads and writes keep working; the routes still name the node.
    check_rows(&r, 20, 0).await;
    write_rows(&r, 20, 100).await;
    check_rows(&r, 20, 100).await;

    // Reconnected: registers again and reports its shards, unchanged.
    link.heal();
    wait_registered(&c, "az-a-1", true).await;
    let meta = c.meta.clone();
    let reports: Vec<String> = before
        .iter()
        .map(|s| meta.keys().report("az-a-1", &s.table_id, s.shard_id))
        .collect();
    wait_until("shard reports", Duration::from_secs(15), || {
        let (meta, reports) = (meta.clone(), reports.clone());
        async move {
            for k in &reports {
                if meta
                    .get::<cheaptable_meta::ShardReport>(k)
                    .await
                    .unwrap()
                    .is_none()
                {
                    return false;
                }
            }
            true
        }
    })
    .await;
    assert_eq!(c.shards(&t.table_id).await, before);
    check_rows(&r, 20, 100).await;
    drop(r);
    c.shutdown().await;
}

/// One Non-HA shard on `az-a-1` (reached through the returned link) with rows
/// `pk0..20 = 0..20`, and an empty `az-b-1` to take it over.
async fn one_shard_two_nodes(c: &mut Cluster) -> (EtcdLink, ShardRecord) {
    c.start_controller("ctl-1").await;
    let link = c.start_linked_node("az-a-1", "az-a").await;
    wait_registered(c, "az-a-1", true).await;
    let mut admin = c.admin().await;
    let t = admin
        .create_table(create_req("t1", "solo", DurabilityMode::NonHaSingleNode, 1))
        .await
        .unwrap()
        .into_inner();
    write_rows(&Router::new(c, "t1", "solo"), 20, 0).await;
    c.start_node("az-b-1", "az-b").await;
    wait_registered(c, "az-b-1", true).await;
    let old = c.shards(&t.table_id).await.remove(0);
    assert_eq!(old.primary_node_id, "az-a-1");
    (link, old)
}

async fn drain(c: &Cluster, node: &str) {
    let res = c.drain(node, false, 30).await;
    assert!(res.complete, "{res:?}");
}

async fn direct_upsert(c: &Cluster, node: &str, old: &ShardRecord) -> Result<(), tonic::Status> {
    let mut direct = DataPlaneClient::connect(format!("http://{}", c.nodes[node].addr()))
        .await
        .unwrap();
    direct
        .upsert(pb::WriteEntityRequest {
            tenant: tenant("t1"),
            route: Some(pb::ShardRoute {
                table_id: old.table_id.clone(),
                shard_id: old.shard_id,
                expected_epoch: old.epoch,
            }),
            entity: Some(entity("pk0", "row", -1)),
            if_match: None,
            upsert_mode: 0,
        })
        .await
        .map(|_| ())
}

/// After reconnecting, `node` neither reopens the shard (which would fence the
/// new owner) nor reports it, and the new owner keeps serving.
async fn assert_let_go(c: &Cluster, link: &EtcdLink, node: &str, old: &ShardRecord) {
    link.heal();
    wait_registered(c, node, true).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(c.nodes[node].node.shards().is_empty());
    let report = c
        .meta
        .get::<cheaptable_meta::ShardReport>(&c.meta.keys().report(
            node,
            &old.table_id,
            old.shard_id,
        ))
        .await
        .unwrap();
    assert!(report.is_none(), "{report:?}");
    let new = c.shards(&old.table_id).await.remove(0);
    let b = c.nodes[&new.primary_node_id]
        .node
        .shard(&old.table_id, old.shard_id)
        .unwrap();
    assert!(!b.is_fenced().await);
    assert!(b.failure().is_none());
}

/// Drain asks the cut-off node on its API port to stop and flush before the
/// new owner opens the shard: nothing it acknowledged is lost, even writes
/// taken after its lease lapsed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drain_releases_a_cut_off_node_over_its_api() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    let (link, old) = one_shard_two_nodes(&mut c).await;

    link.cut();
    wait_registered(&c, "az-a-1", false).await;
    // Still acknowledged by the cut-off node, only in its WAL and MemTable.
    let r = Router::new(&c, "t1", "solo");
    write_rows(&r, 20, 100).await;

    drain(&c, "az-a-1").await;
    let new = c.shards(&old.table_id).await.remove(0);
    assert_eq!(new.primary_node_id, "az-b-1");
    assert_eq!(new.epoch, old.epoch + 1);
    // Released before the handoff completed: no longer serving at all.
    assert!(c.nodes["az-a-1"].node.shards().is_empty());
    assert_eq!(
        c.nodes["az-a-1"]
            .node
            .release_floor(&old.table_id, old.shard_id),
        Some(new.epoch)
    );
    assert!(direct_upsert(&c, "az-a-1", &old).await.is_err());
    check_rows(&r, 20, 100).await;
    write_rows(&r, 20, 200).await;

    assert_let_go(&c, &link, "az-a-1", &old).await;
    check_rows(&r, 20, 200).await;
    drop(r);
    c.shutdown().await;
}

/// A node that cannot be reached at all cannot confirm: a graceful drain
/// writes nothing and says why. Forced, the shard moves and SlateDB fences the
/// old node out once the new owner opens it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unreachable_node_needs_a_forced_drain() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    let (link, old) = one_shard_two_nodes(&mut c).await;
    for s in c.nodes["az-a-1"].node.shards() {
        s.flush().await.unwrap();
    }
    let route_before = c.routes("t1", "solo").await;

    link.cut();
    c.stop_api("az-a-1").await;
    wait_registered(&c, "az-a-1", false).await;
    let res = c.drain("az-a-1", false, 3).await;
    assert!(!res.complete, "{res:?}");
    assert_eq!(res.remaining_shards, 1);
    assert!(
        res.errors.iter().any(|e| e.contains("did not release")),
        "{:?}",
        res.errors
    );
    // Nothing about the shard was written; the old node still serves it.
    assert_eq!(c.shards(&old.table_id).await, vec![old.clone()]);
    assert_eq!(c.routes("t1", "solo").await, route_before);
    assert_eq!(c.nodes["az-a-1"].node.shards().len(), 1);

    let res = c.drain("az-a-1", true, 30).await;
    assert!(res.complete, "{res:?}");
    let new = c.shards(&old.table_id).await.remove(0);
    assert_eq!(new.primary_node_id, "az-b-1");
    let r = Router::new(&c, "t1", "solo");
    check_rows(&r, 20, 0).await;
    write_rows(&r, 20, 100).await;

    // Still cut off, the old node is fenced out by the new owner and drops the
    // shard on its own.
    let a = std::sync::Arc::clone(&c.nodes["az-a-1"].node);
    wait_until(
        "the old owner to drop the shard",
        Duration::from_secs(15),
        || {
            let a = std::sync::Arc::clone(&a);
            async move { a.shards().is_empty() }
        },
    )
    .await;

    assert_let_go(&c, &link, "az-a-1", &old).await;
    check_rows(&r, 20, 100).await;
    drop(r);
    c.shutdown().await;
}

/// A release whose move is never committed (the controller died in between,
/// or the drain was cancelled) does not strand the shard: after the hold, once
/// the node reads etcd and still finds the shard assigned to it, it serves it
/// again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uncommitted_release_is_served_again_after_the_hold() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    let (_link, old) = one_shard_two_nodes(&mut c).await;
    let mut nc = NodeControlClient::connect(format!("http://{}", c.nodes["az-a-1"].addr()))
        .await
        .unwrap();
    let res = nc
        .release_shards(pb::ReleaseShardsRequest {
            node_id: "az-a-1".into(),
            shards: vec![pb::ShardRelease {
                table_id: old.table_id.clone(),
                shard_id: old.shard_id,
                new_epoch: old.epoch + 1,
            }],
            hold_ms: 1000,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(res.results[0].released, "{res:?}");
    assert!(c.nodes["az-a-1"].node.shards().is_empty());

    // The router retries while the shard is closed; it is served again.
    let r = Router::new(&c, "t1", "solo");
    check_rows(&r, 20, 0).await;
    write_rows(&r, 20, 100).await;
    assert_eq!(c.nodes["az-a-1"].node.shards().len(), 1);
    assert_eq!(c.shards(&old.table_id).await, vec![old]);
    drop(r);
    c.shutdown().await;
}

/// Calls naming another node are refused (an address reused by another node).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn release_naming_another_node_is_refused() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    let (_link, old) = one_shard_two_nodes(&mut c).await;
    let mut nc = NodeControlClient::connect(format!("http://{}", c.nodes["az-a-1"].addr()))
        .await
        .unwrap();
    let err = nc
        .release_shards(pb::ReleaseShardsRequest {
            node_id: "az-b-1".into(),
            shards: vec![pb::ShardRelease {
                table_id: old.table_id.clone(),
                shard_id: old.shard_id,
                new_epoch: old.epoch + 1,
            }],
            hold_ms: 1000,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert_eq!(c.nodes["az-a-1"].node.shards().len(), 1);
    c.shutdown().await;
}
