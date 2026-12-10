//! Admin API semantics (spec §6.1, §6.2, §9 scope), provisioning failure, and
//! controller leader failover.

use std::time::Duration;

use cheaptable_integration_tests::*;
use cheaptable_meta::{NodeCapacity, NodeRecord, Quotas, TenantRecord, TenantTier};
use cheaptable_proto::v1 as pb;
use tonic::Code;

const AZS: [&str; 3] = ["az-a", "az-b", "az-c"];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_table_semantics() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    c.start_controller("ctl-1").await;
    c.start_nodes(&AZS, 1).await;
    let mut admin = c.admin().await;

    let t = admin
        .create_table(create_req("t1", "orders", DurabilityMode::HaMultiAz, 0))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(t.shard_count, 3, "HA default");
    assert_eq!(t.pitr_retention_days, 7);
    assert_eq!(t.backup_tier(), pb::BackupTier::StandardSnapshots);

    // Exists, without if_not_exists.
    let e = admin
        .create_table(create_req("t1", "orders", DurabilityMode::HaMultiAz, 3))
        .await
        .unwrap_err();
    assert_eq!(
        (e.code(), x_code(&e).as_str()),
        (Code::AlreadyExists, "TableAlreadyExists")
    );
    // if_not_exists with the same config: the existing table.
    let mut same = create_req("t1", "orders", DurabilityMode::HaMultiAz, 3);
    same.if_not_exists = true;
    let again = admin.create_table(same.clone()).await.unwrap().into_inner();
    assert_eq!(again.table_id, t.table_id);
    // if_not_exists with another config.
    same.shard_count = 4;
    let e = admin.create_table(same).await.unwrap_err();
    assert_eq!(x_code(&e), "TableConfigMismatch");
    // Same name, other tenant: independent.
    admin
        .create_table(create_req(
            "t2",
            "orders",
            DurabilityMode::NonHaSingleNode,
            1,
        ))
        .await
        .unwrap();

    // Validation.
    let bad = |f: &dyn Fn(&mut pb::CreateTableRequest)| {
        let mut r = create_req("t1", "x", DurabilityMode::HaMultiAz, 1);
        f(&mut r);
        r
    };
    for (req, code) in [
        (
            bad(&|r| r.table_name = "-bad".into()),
            Code::InvalidArgument,
        ),
        (bad(&|r| r.shard_count = 2000), Code::InvalidArgument),
        (bad(&|r| r.tenant = None), Code::InvalidArgument),
        (
            bad(&|r| r.non_ha_wal_sync = pb::NonHaWalSync::Buffered as i32),
            Code::InvalidArgument,
        ),
        (
            bad(&|r| r.backup_tier = pb::BackupTier::PremiumPitr as i32),
            Code::Unimplemented,
        ),
        (bad(&|r| r.pitr_retention_days = 30), Code::InvalidArgument),
    ] {
        assert_eq!(admin.create_table(req).await.unwrap_err().code(), code);
    }

    // Quotas from the tenant record.
    c.put_tenant(&TenantRecord {
        tenant_id: "small".into(),
        tier: TenantTier::Shared,
        quotas: Quotas {
            max_tables: Some(1),
            max_shards: Some(4),
            ..Default::default()
        },
        ..Default::default()
    })
    .await;
    let e = admin
        .create_table(create_req("small", "a", DurabilityMode::HaMultiAz, 5))
        .await
        .unwrap_err();
    assert_eq!(
        (e.code(), x_code(&e).as_str()),
        (Code::PermissionDenied, "QuotaExceeded")
    );
    admin
        .create_table(create_req("small", "a", DurabilityMode::NonHaSingleNode, 2))
        .await
        .unwrap();
    let e = admin
        .create_table(create_req("small", "b", DurabilityMode::NonHaSingleNode, 1))
        .await
        .unwrap_err();
    assert_eq!(x_code(&e), "QuotaExceeded");

    // A dedicated tenant with no dedicated nodes cannot be placed.
    c.put_tenant(&TenantRecord {
        tenant_id: "big".into(),
        tier: TenantTier::Dedicated,
        quotas: Quotas::default(),
        ..Default::default()
    })
    .await;
    let e = admin
        .create_table(create_req("big", "a", DurabilityMode::NonHaSingleNode, 1))
        .await
        .unwrap_err();
    assert_eq!(
        (e.code(), x_code(&e).as_str()),
        (Code::Unavailable, "InsufficientCapacity")
    );

    // Get / List with prefix and paging.
    for name in ["logs-1", "logs-2", "logs-3", "metrics"] {
        admin
            .create_table(create_req("t3", name, DurabilityMode::NonHaSingleNode, 1))
            .await
            .unwrap();
    }
    let got = admin
        .get_table(pb::GetTableRequest {
            tenant: tenant("t3"),
            table_name: "metrics".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(got.status(), TableStatus::Active);
    let e = admin
        .get_table(pb::GetTableRequest {
            tenant: tenant("t3"),
            table_name: "nope".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(
        (e.code(), x_code(&e).as_str()),
        (Code::NotFound, "TableNotFound")
    );
    let mut names = vec![];
    let mut cursor = String::new();
    loop {
        let page = admin
            .list_tables(pb::ListTablesRequest {
                tenant: tenant("t3"),
                prefix: "logs".into(),
                cursor,
                limit: 2,
            })
            .await
            .unwrap()
            .into_inner();
        names.extend(page.tables.into_iter().map(|t| t.table_name));
        if page.next_cursor.is_empty() {
            break;
        }
        cursor = page.next_cursor;
    }
    assert_eq!(names, ["logs-1", "logs-2", "logs-3"]);

    // UpdateTable: settings reach the shard records (and nodes).
    let u = admin
        .update_table(pb::UpdateTableRequest {
            tenant: tenant("t1"),
            table_name: "orders".into(),
            default_ttl_sec: Some(3600),
            tags: [("team".to_string(), "edge".to_string())].into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(u.default_ttl_sec, 3600);
    assert_eq!(u.tags["team"], "edge");
    let table_id = t.table_id.clone();
    wait_until("shards to follow the table", Duration::from_secs(5), || {
        let c = &c;
        let id = table_id.clone();
        async move {
            c.shards(&id)
                .await
                .iter()
                .all(|s| s.default_ttl_sec == 3600)
        }
    })
    .await;
    wait_until("nodes to apply the TTL", Duration::from_secs(5), || async {
        c.nodes.values().all(|n| {
            n.node
                .shards()
                .iter()
                .filter(|s| s.table_id == t.table_id)
                .all(|s| s.default_ttl_ms() == 3_600_000)
        })
    })
    .await;
    let e = admin
        .update_table(pb::UpdateTableRequest {
            tenant: tenant("t1"),
            table_name: "orders".into(),
            backup_tier: Some(pb::BackupTier::PremiumPitr as i32),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(e.code(), Code::Unimplemented);

    // DeleteTable: missing, if_exists, then delete-in-progress blocks re-create.
    let del = |name: &str, if_exists| pb::DeleteTableRequest {
        tenant: tenant("t1"),
        table_name: name.into(),
        if_exists,
    };
    assert_eq!(
        admin
            .delete_table(del("nope", false))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    admin.delete_table(del("nope", true)).await.unwrap();
    admin.delete_table(del("orders", false)).await.unwrap();
    // Deleting is idempotent while in progress.
    admin.delete_table(del("orders", false)).await.unwrap();
    let meta = c.meta.clone();
    wait_until("orders to be removed", Duration::from_secs(10), || {
        let meta = meta.clone();
        async move {
            meta.get::<cheaptable_meta::TableRecord>(&meta.keys().table("t1", "orders"))
                .await
                .unwrap()
                .is_none()
        }
    })
    .await;
    // The name is free again, with a new id.
    let t2 = admin
        .create_table(create_req("t1", "orders", DurabilityMode::HaMultiAz, 3))
        .await
        .unwrap()
        .into_inner();
    assert_ne!(t2.table_id, t.table_id);
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_fails_when_nodes_never_report_ready() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    c.controller_config = Box::new(|id, ep| {
        let mut cfg = cheaptable_control::ControllerConfig::new(id, ep);
        cfg.create_timeout = Duration::from_secs(2);
        cfg.reconcile_interval = Duration::from_millis(200);
        cfg.election_ttl = Duration::from_secs(2);
        cfg
    });
    c.start_controller("ctl-1").await;
    // Registered nodes with no agent behind them: placed on, never ready.
    let lease = c.meta.grant_lease(Duration::from_secs(30)).await.unwrap();
    for az in AZS {
        let id = format!("ghost-{az}");
        let rec = NodeRecord {
            node_id: id.clone(),
            az: az.into(),
            grpc_addr: "127.0.0.1:1".into(),
            wal_addr: String::new(),
            pool: Default::default(),
            dedicated_tenant_id: None,
            state: Default::default(),
            capacity: NodeCapacity {
                nvme_total_bytes: 100,
                nvme_free_bytes: 100,
                max_shards: 10,
                max_primaries: 10,
            },
            started_at_ms: 0,
            version: String::new(),
        };
        c.meta
            .put(&c.meta.keys().node(&id), &rec, Some(lease))
            .await
            .unwrap();
    }
    let mut admin = c.admin().await;
    let e = admin
        .create_table(create_req("t1", "doomed", DurabilityMode::HaMultiAz, 3))
        .await
        .unwrap_err();
    assert_eq!(
        (e.code(), x_code(&e).as_str()),
        (Code::Unavailable, "TableProvisioningFailed")
    );
    assert!(e.message().contains("not opened yet"), "{}", e.message());
    // Torn down: no table, shards or routes left; the prefix is queued for GC.
    let meta = c.meta.clone();
    wait_until("teardown", Duration::from_secs(10), || {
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
        }
    })
    .await;
    assert!(c.routes("t1", "doomed").await.is_empty());
    assert_eq!(
        c.meta
            .snapshot(&c.meta.keys().gc_queue())
            .await
            .unwrap()
            .kvs
            .len(),
        1
    );
    c.meta.revoke_lease(lease).await.unwrap();
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_failover() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    c.start_controller("ctl-1").await;
    c.start_controller("ctl-2").await;
    c.start_nodes(&AZS, 1).await;
    let leader = c.leader().await;
    let follower = 1 - leader;
    assert!(!c.controllers[follower].controller().is_leader());

    // A follower serves reads but redirects writes to the leader.
    let mut f = pb::admin_client::AdminClient::connect(c.controllers[follower].endpoint())
        .await
        .unwrap();
    let e = f
        .create_table(create_req("t1", "a", DurabilityMode::HaMultiAz, 3))
        .await
        .unwrap_err();
    assert_eq!(
        (e.code(), x_code(&e).as_str()),
        (Code::Unavailable, "NotLeader")
    );
    assert_eq!(
        e.metadata()
            .get("x-ct-leader-endpoint")
            .unwrap()
            .to_str()
            .unwrap(),
        c.controllers[leader].endpoint()
    );
    c.admin()
        .await
        .create_table(create_req("t1", "a", DurabilityMode::HaMultiAz, 3))
        .await
        .unwrap();
    f.get_table(pb::GetTableRequest {
        tenant: tenant("t1"),
        table_name: "a".into(),
    })
    .await
    .unwrap();

    // The leader goes away: the follower takes over and the cluster keeps working.
    c.stop_controller(leader).await;
    c.controllers[follower].controller().wait_leader(true).await;
    let t = c
        .admin()
        .await
        .create_table(create_req("t1", "b", DurabilityMode::HaMultiAz, 3))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(t.status(), TableStatus::Active);
    let r = Router::new(&c, "t1", "b");
    r.upsert("k", "r", 7).await.unwrap();
    assert_eq!(r.get("k", "r").await.unwrap(), Some(7));
    drop(r);

    // A deposed leader's fence no longer works: a controller restarted under
    // the old id becomes a follower.
    c.start_controller("ctl-1").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(c.controllers[follower].controller().is_leader());
    assert!(!c.controllers[2].controller().is_leader());
    c.shutdown().await;
}

/// DEDICATED tenants (spec §8.3) get nodes of their own: their shards go
/// only to nodes dedicated to them, and nobody else's go there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dedicated_tenants_get_their_own_nodes() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    c.start_controller("ctl-1").await;
    for az in AZS {
        c.start_node(&format!("{az}-shared"), az).await;
        c.dedicate_next = Some("big".into());
        c.start_node(&format!("{az}-big"), az).await;
    }
    let meta = c.meta.clone();
    wait_until("nodes to register", Duration::from_secs(10), || {
        let meta = meta.clone();
        async move {
            meta.list::<NodeRecord>(&meta.keys().nodes())
                .await
                .unwrap()
                .len()
                == 6
        }
    })
    .await;
    c.put_tenant(&TenantRecord {
        tenant_id: "big".into(),
        tier: TenantTier::Dedicated,
        ..Default::default()
    })
    .await;
    let mut admin = c.admin().await;
    let big = admin
        .create_table(create_req("big", "t", DurabilityMode::HaMultiAz, 4))
        .await
        .unwrap()
        .into_inner();
    let small = admin
        .create_table(create_req("small", "t", DurabilityMode::HaMultiAz, 4))
        .await
        .unwrap()
        .into_inner();
    for s in c.shards(&big.table_id).await {
        for n in s.log_members() {
            assert!(n.ends_with("-big"), "big's shard {} on {n}", s.shard_id);
        }
    }
    for s in c.shards(&small.table_id).await {
        for n in s.log_members() {
            assert!(
                n.ends_with("-shared"),
                "small's shard {} on {n}",
                s.shard_id
            );
        }
    }
    let r = Router::new(&c, "big", "t");
    r.upsert("pk", "row", 1).await.unwrap();
    assert_eq!(r.get("pk", "row").await.unwrap(), Some(1));
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tenant_usage_counts_tables_shards_and_stored_bytes() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    c.start_controller("ctl-1").await;
    c.start_nodes(&AZS, 1).await;
    c.put_tenant(&TenantRecord {
        tenant_id: "acme".into(),
        tier: TenantTier::Shared,
        quotas: Quotas {
            max_tables: Some(3),
            ..Default::default()
        },
        ..Default::default()
    })
    .await;
    let table_id = c
        .admin()
        .await
        .create_table(create_req(
            "acme",
            "orders",
            DurabilityMode::NonHaSingleNode,
            2,
        ))
        .await
        .unwrap()
        .into_inner()
        .table_id;
    let mut tenants = c.tenant_admin().await;
    let req = || pb::GetTenantUsageRequest {
        tenant_id: "acme".into(),
    };

    // Nothing flushed yet.
    let u = tenants.get_tenant_usage(req()).await.unwrap().into_inner();
    assert_eq!((u.tables, u.shards), (1, 2), "{u:?}");
    assert_eq!(u.quotas.as_ref().unwrap().max_tables, Some(3));
    assert_eq!(u.stored_bytes, Some(0), "{u:?}");

    let r = Router::new(&c, "acme", "orders");
    for i in 0..200 {
        r.upsert(&format!("pk{i}"), "row", i).await.unwrap();
    }
    for s in c.shards(&table_id).await {
        let node = &c.nodes[&s.primary_node_id].node;
        node.shard(&table_id, s.shard_id)
            .unwrap()
            .flush()
            .await
            .unwrap();
    }
    let u = tenants.get_tenant_usage(req()).await.unwrap().into_inner();
    let stored = u.stored_bytes.unwrap();
    assert!(stored > 1000, "{u:?}");
    let t = &u.table_usage[0];
    assert_eq!(
        (t.table_name.as_str(), t.status.as_str()),
        ("orders", "ACTIVE")
    );
    assert_eq!(t.stored_bytes, Some(stored));
    assert!(t.l0_ssts >= 2, "{t:?}");

    let e = tenants
        .get_tenant_usage(pb::GetTenantUsageRequest {
            tenant_id: "nobody".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(e.code(), Code::NotFound);
    c.shutdown().await;
}
