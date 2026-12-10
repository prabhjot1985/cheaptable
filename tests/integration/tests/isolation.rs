//! Per-tenant MemTable and block-cache caps on shared nodes (spec §8.3, M4 task 4).

use std::time::Duration;

use cheaptable_integration_tests::*;
use cheaptable_meta::{Quotas, TenantRecord};

const CAP: u64 = 64 * 1024;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_over_its_memtable_cap_flushes_early() {
    let Some(etcd) = etcd() else { return };
    let mut c = Cluster::new(etcd).await;
    c.start_controller("ctl-1").await;
    c.start_node("node-1", "az-a").await;
    c.put_tenant(&TenantRecord {
        tenant_id: "capped".into(),
        quotas: Quotas {
            max_memtable_bytes: Some(CAP),
            max_cache_bytes: Some(8 << 20),
            ..Default::default()
        },
        ..Default::default()
    })
    .await;
    let mut admin = c.admin().await;
    for t in ["capped", "free"] {
        admin
            .create_table(create_req(t, "t", DurabilityMode::NonHaSingleNode, 2))
            .await
            .unwrap();
    }
    let t = c.table("capped", "t").await.unwrap();
    wait_until(
        "the cap reaches the shard records",
        Duration::from_secs(10),
        || async {
            c.shards(&t.table_id)
                .await
                .iter()
                .all(|s| s.max_memtable_bytes == Some(CAP))
        },
    )
    .await;

    // ~400 KB each; the 30 s age flush never fires during the test.
    let blob = "x".repeat(2000);
    for tenant in ["capped", "free"] {
        let r = Router::new(&c, tenant, "t");
        for i in 0..200 {
            r.upsert_props(&format!("p{}", i % 13), &format!("r{i}"), &blob)
                .await
                .unwrap();
        }
    }
    let node = &c.nodes["node-1"].node;
    // Its shards use a block cache of its own; the other tenant the node's.
    assert_eq!(node.tenant_cache_bytes("capped"), Some(8 << 20));
    assert_eq!(node.tenant_cache_bytes("free"), None);
    let capped = node.tenant_unflushed_bytes("capped");
    let free = node.tenant_unflushed_bytes("free");
    assert!(
        capped <= CAP,
        "capped tenant holds {capped} unflushed bytes"
    );
    assert!(
        free > 4 * CAP,
        "uncapped tenant flushed early ({free} bytes)"
    );
    // Everything is still readable.
    let r = Router::new(&c, "capped", "t");
    for i in (0..200).step_by(17) {
        assert!(
            r.get_raw(&format!("p{}", i % 13), &format!("r{i}"))
                .await
                .unwrap()
        );
    }

    // Lifting the cap reaches the node too.
    c.put_tenant(&TenantRecord {
        tenant_id: "capped".into(),
        ..Default::default()
    })
    .await;
    wait_until("the cap is lifted", Duration::from_secs(10), || async {
        c.shards(&t.table_id)
            .await
            .iter()
            .all(|s| s.max_memtable_bytes.is_none())
    })
    .await;
    c.shutdown().await;
}
