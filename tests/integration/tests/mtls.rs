//! Internal mutual TLS (spec §8.2): controllers, nodes and their clients
//! talk only over TLS with certificates of the cluster's CA. HA replication,
//! a drain (controller → node `ReleaseShards`, node → node catch-up) and
//! data-plane calls all work; plain-text clients and certificates of another
//! CA are refused.

use std::time::Duration;

use cheaptable_control::ControllerConfig;
use cheaptable_integration_tests::pki::TestCa;
use cheaptable_integration_tests::*;
use cheaptable_proto::v1 as pb;
use pb::data_plane_client::DataPlaneClient;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_over_mutual_tls() {
    let Some(etcd) = etcd() else { return };
    let ca = TestCa::new("cheaptable test CA");
    let mut c = Cluster::new(etcd).await;
    c.tls = Some(ca.tls());
    c.controller_config = Box::new(|id, endpoint| {
        let mut cfg = ControllerConfig::new(id, endpoint);
        cfg.create_timeout = Duration::from_secs(10);
        cfg.reconcile_interval = Duration::from_millis(250);
        cfg.election_ttl = Duration::from_secs(2);
        cfg
    });
    c.start_controller("ctl-1").await;
    c.start_nodes(&["az-a", "az-b", "az-c"], 2).await;
    let t = c
        .admin()
        .await
        .create_table(create_req("acme", "orders", DurabilityMode::HaMultiAz, 1))
        .await
        .unwrap()
        .into_inner();
    let r = Router::new(&c, "acme", "orders");
    for i in 0..20 {
        r.upsert(&format!("pk{i}"), "row", i).await.unwrap();
    }

    // Move the primary: the controller asks its node to release the shard,
    // and the new primary catches up from a backup, all over TLS.
    let s0 = c.shard(&t.table_id, 0).await;
    let res = c.drain(&s0.primary_node_id, false, 30).await;
    assert!(res.complete, "{res:?}");
    let s1 = c.shard(&t.table_id, 0).await;
    assert_ne!(s1.primary_node_id, s0.primary_node_id);
    for i in 0..20 {
        assert_eq!(r.get(&format!("pk{i}"), "row").await.unwrap(), Some(i));
    }
    r.upsert("pk0", "row", 100).await.unwrap();
    assert_eq!(r.get("pk0", "row").await.unwrap(), Some(100));

    // Plain text and a foreign CA's certificate are refused, by nodes and
    // controllers alike.
    let node_addr = c.nodes[&s1.primary_node_id].addr().to_string();
    let ctl_addr = c.controllers[0].endpoint();
    for addr in [&node_addr, &ctl_addr] {
        let plain = cheaptable_net::endpoint(addr, None)
            .unwrap()
            .connect_timeout(Duration::from_secs(2))
            .connect()
            .await;
        if let Ok(ch) = plain {
            // TCP connects; the first request dies on the TLS listener.
            let r = DataPlaneClient::new(ch)
                .get_entity(pb::GetEntityRequest::default())
                .await;
            assert!(r.is_err(), "{addr}: plain text served");
        }
        let other = TestCa::new("someone else").tls();
        let foreign = cheaptable_net::endpoint(addr, Some(&other))
            .unwrap()
            .connect_timeout(Duration::from_secs(2))
            .connect()
            .await;
        assert!(foreign.is_err(), "{addr}: foreign certificate accepted");
    }
    c.shutdown().await;
}
