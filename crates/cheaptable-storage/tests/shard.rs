use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;
use std::time::Duration;

use cheaptable_core::entity::PropertyValue;
use cheaptable_core::merge::MergeOperand;
use cheaptable_core::value::StoredValue;
use cheaptable_storage::{
    CacheConfig, Mutation, Position, S3Config, ShardState, ShardStore, ShardStoreConfig,
    StorageError, build_db_cache, s3_object_store, shard_prefix,
};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;

const NOW: i64 = 1_000;

fn props(kv: &[(&str, i64)]) -> BTreeMap<String, PropertyValue> {
    kv.iter()
        .map(|(k, v)| (k.to_string(), PropertyValue::Int64(*v)))
        .collect()
}

fn value(etag: u64, kv: &[(&str, i64)]) -> StoredValue {
    StoredValue {
        flags: 0,
        etag,
        created_at_ms: NOW,
        updated_at_ms: NOW,
        expires_at_ms: 0,
        properties: props(kv),
    }
}

fn put(pk: &str, rk: &str, v: StoredValue) -> Mutation {
    Mutation::Put {
        pk: pk.into(),
        rk: rk.into(),
        value: v,
    }
}

fn merge(pk: &str, rk: &str, etag: u64, kv: &[(&str, i64)], upsert: bool) -> Mutation {
    Mutation::Merge {
        pk: pk.into(),
        rk: rk.into(),
        operand: MergeOperand {
            new_etag: etag,
            updated_at_ms: NOW + etag as i64,
            expires_at_ms: None,
            set: props(kv),
            remove: Default::default(),
            upsert,
        },
    }
}

fn pos(lsn: u64) -> Position {
    Position { epoch: 1, lsn }
}

fn config() -> ShardStoreConfig {
    ShardStoreConfig {
        manifest_poll_interval: Duration::from_millis(100),
        ..ShardStoreConfig::default()
    }
}

fn store(os: &Arc<dyn ObjectStore>, config: ShardStoreConfig) -> ShardStore {
    ShardStore::new(Arc::clone(os), shard_prefix("t", "tbl", 0), None, config)
}

fn mem() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

#[tokio::test]
async fn crud_and_merge() {
    let os = mem();
    let s = store(&os, config());
    assert_eq!(s.state().await, ShardState::Parked);
    assert_eq!(s.open().await.unwrap(), Position::default());

    s.apply(pos(1), &[put("p", "r", value(1, &[("a", 1)]))])
        .await
        .unwrap();
    let v = s.get("p", "r", NOW).await.unwrap().unwrap();
    assert_eq!(v.etag, 1);

    s.apply(pos(2), &[merge("p", "r", 2, &[("b", 2)], false)])
        .await
        .unwrap();
    let v = s.get("p", "r", NOW).await.unwrap().unwrap();
    assert_eq!((v.etag, v.properties), (2, props(&[("a", 1), ("b", 2)])));

    // Merge on a missing entity is a no-op; InsertOrMerge creates it.
    s.apply(
        pos(3),
        &[
            merge("p", "x", 3, &[("c", 3)], false),
            merge("p", "y", 3, &[("c", 3)], true),
        ],
    )
    .await
    .unwrap();
    assert!(s.get("p", "x", NOW).await.unwrap().is_none());
    assert!(s.get("p", "y", NOW).await.unwrap().is_some());

    s.apply(
        pos(4),
        &[Mutation::Delete {
            pk: "p".into(),
            rk: "r".into(),
        }],
    )
    .await
    .unwrap();
    assert!(s.get("p", "r", NOW).await.unwrap().is_none());
    // A merge after delete sees no base.
    s.apply(pos(5), &[merge("p", "r", 5, &[("z", 1)], false)])
        .await
        .unwrap();
    assert!(s.get("p", "r", NOW).await.unwrap().is_none());
    s.close().await.unwrap();
}

#[tokio::test]
async fn wal_order_is_enforced() {
    let s = store(&mem(), config());
    assert!(s.apply(pos(1), &[]).await.unwrap());
    assert!(!s.apply(pos(1), &[]).await.unwrap(), "replay is skipped");
    assert!(matches!(
        s.apply(pos(3), &[]).await,
        Err(StorageError::LsnGap {
            expected: 2,
            got: 3
        })
    ));
    s.apply(Position { epoch: 2, lsn: 2 }, &[]).await.unwrap();
    assert!(matches!(
        s.apply(Position { epoch: 1, lsn: 3 }, &[]).await,
        Err(StorageError::StaleEpoch { .. })
    ));
    assert_eq!(
        s.applied_position().await.unwrap(),
        Position { epoch: 2, lsn: 2 }
    );
    s.close().await.unwrap();
}

#[tokio::test]
async fn egt_is_atomic() {
    let s = store(&mem(), config());
    let batch: Vec<_> = (0..100)
        .map(|i| put("p", &format!("{i:03}"), value(1, &[("i", i)])))
        .collect();
    s.apply(pos(1), &batch).await.unwrap();
    let page = s
        .query("p", Bound::Unbounded, Bound::Unbounded, 1000, NOW)
        .await
        .unwrap();
    assert_eq!(page.entities.len(), 100);

    // A bad mutation rejects the whole batch: nothing applied, LSN not consumed.
    let bad = vec![put("p", "new", value(2, &[])), put("p", "", value(2, &[]))];
    assert!(s.apply(pos(2), &bad).await.is_err());
    assert!(s.get("p", "new", NOW).await.unwrap().is_none());
    assert_eq!(s.applied_position().await.unwrap(), pos(1));
    s.close().await.unwrap();
}

#[tokio::test]
async fn ttl_is_enforced_lazily() {
    let s = store(&mem(), config());
    let mut v = value(1, &[]);
    v.expires_at_ms = NOW + 10;
    s.apply(pos(1), &[put("p", "a", v), put("p", "b", value(1, &[]))])
        .await
        .unwrap();
    assert!(s.get("p", "a", NOW).await.unwrap().is_some());
    assert!(s.get("p", "a", NOW + 10).await.unwrap().is_none());
    let page = s
        .query("p", Bound::Unbounded, Bound::Unbounded, 10, NOW + 10)
        .await
        .unwrap();
    let rks: Vec<_> = page.entities.iter().map(|(rk, _)| rk.as_str()).collect();
    assert_eq!(rks, ["b"]);
    s.close().await.unwrap();
}

#[tokio::test]
async fn query_ranges_and_pagination() {
    let s = store(&mem(), config());
    let mut batch: Vec<_> = (0..10)
        .map(|i| put("p", &format!("r{i}"), value(1, &[])))
        .collect();
    // Neighbouring partitions must never leak into a scan of "p".
    batch.push(put("o", "r5", value(1, &[])));
    batch.push(put("p\0", "r5", value(1, &[])));
    batch.push(put("pp", "r5", value(1, &[])));
    s.apply(pos(1), &batch).await.unwrap();

    let mut all = Vec::new();
    let mut start: Option<String> = None;
    loop {
        let lo = start.as_deref().map_or(Bound::Unbounded, Bound::Included);
        let page = s.query("p", lo, Bound::Unbounded, 3, NOW).await.unwrap();
        assert!(page.entities.len() <= 3);
        all.extend(page.entities.into_iter().map(|(rk, _)| rk));
        match page.next_rk {
            Some(n) => start = Some(n),
            None => break,
        }
    }
    let want: Vec<_> = (0..10).map(|i| format!("r{i}")).collect();
    assert_eq!(all, want);

    let page = s
        .query("p", Bound::Excluded("r2"), Bound::Included("r4"), 100, NOW)
        .await
        .unwrap();
    let rks: Vec<_> = page.entities.iter().map(|(rk, _)| rk.as_str()).collect();
    assert_eq!(rks, ["r3", "r4"]);

    let empty = s
        .query("p", Bound::Included("r5"), Bound::Excluded("r1"), 100, NOW)
        .await
        .unwrap();
    assert!(empty.entities.is_empty() && empty.next_rk.is_none());
    s.close().await.unwrap();
}

/// Non-HA recovery: a new owner opens from S3 only. Flushed frames survive, the
/// unflushed tail is gone, and the WAL tail replays from `flushed + 1`.
#[tokio::test]
async fn cold_recovery_from_s3() {
    let os = mem();
    let old = store(&os, config());
    old.apply(pos(1), &[put("p", "a", value(1, &[]))])
        .await
        .unwrap();
    old.apply(pos(2), &[put("p", "b", value(1, &[]))])
        .await
        .unwrap();
    assert_eq!(old.flushed_position().await.unwrap(), Position::default());
    assert_eq!(old.flush().await.unwrap(), pos(2));
    assert_eq!(old.flushed_position().await.unwrap(), pos(2));
    old.apply(pos(3), &[put("p", "c", value(1, &[]))])
        .await
        .unwrap();

    // The old owner "crashes": never closed. The new one fences it.
    let new = store(&os, config());
    assert_eq!(new.open().await.unwrap(), pos(2));
    assert!(new.get("p", "b", NOW).await.unwrap().is_some());
    assert!(new.get("p", "c", NOW).await.unwrap().is_none());
    // Replaying the intact WAL tail restores it.
    assert!(!new.apply(pos(2), &[]).await.unwrap());
    new.apply(pos(3), &[put("p", "c", value(1, &[]))])
        .await
        .unwrap();
    assert!(new.get("p", "c", NOW).await.unwrap().is_some());

    // The zombie cannot make anything durable.
    let err = old.flush().await.unwrap_err();
    assert!(matches!(err, StorageError::Fenced), "{err:?}");
    assert_eq!(old.state().await, ShardState::Fenced);
    new.close().await.unwrap();
}

#[tokio::test]
async fn merges_resolve_across_flushed_sstables() {
    let os = mem();
    let s = store(&os, config());
    s.apply(pos(1), &[put("p", "r", value(1, &[("a", 1)]))])
        .await
        .unwrap();
    s.flush().await.unwrap();
    for lsn in 2..6 {
        s.apply(
            pos(lsn),
            &[merge("p", "r", lsn, &[(&format!("m{lsn}"), 1)], false)],
        )
        .await
        .unwrap();
        s.flush().await.unwrap();
    }
    s.close().await.unwrap();

    let s = store(&os, config());
    let v = s.get("p", "r", NOW).await.unwrap().unwrap();
    assert_eq!(v.etag, 5);
    assert_eq!(v.properties.len(), 5);
    s.close().await.unwrap();
}

#[tokio::test]
async fn park_and_lazy_reopen() {
    let os = mem();
    let s = store(
        &os,
        ShardStoreConfig {
            idle_park_after: Duration::from_millis(50),
            ..config()
        },
    );
    s.apply(pos(1), &[put("p", "a", value(1, &[]))])
        .await
        .unwrap();
    assert!(!s.maybe_park().await.unwrap(), "just used");
    // Background polling of the flushed position does not count as an access.
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(s.flushed_position_if_open().await.unwrap().is_some());
    }
    assert!(s.maybe_park().await.unwrap());
    assert_eq!(s.state().await, ShardState::Parked);
    assert!(!s.maybe_park().await.unwrap(), "already parked");
    assert_eq!(s.flushed_position_if_open().await.unwrap(), None);
    assert_eq!(
        s.state().await,
        ShardState::Parked,
        "polling must not reopen"
    );

    // Parking flushed the MemTable; the next read reopens from S3.
    assert!(s.get("p", "a", NOW).await.unwrap().is_some());
    assert_eq!(s.state().await, ShardState::Open);
    assert_eq!(s.flushed_position().await.unwrap(), pos(1));
    s.apply(pos(2), &[]).await.unwrap();
    s.close().await.unwrap();
}

#[tokio::test]
async fn age_trigger_flushes_memtable() {
    let s = store(
        &mem(),
        ShardStoreConfig {
            memtable_flush_age: Duration::from_millis(100),
            ..config()
        },
    );
    s.apply(pos(1), &[put("p", "a", value(1, &[]))])
        .await
        .unwrap();
    for _ in 0..50 {
        if s.flushed_position().await.unwrap() == pos(1) {
            s.close().await.unwrap();
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("memtable was not flushed by age");
}

#[tokio::test]
async fn shared_foyer_cache() {
    let os = mem();
    let cache = build_db_cache(&CacheConfig::default()).await.unwrap();
    let mk = |shard| {
        ShardStore::new(
            Arc::clone(&os),
            shard_prefix("t", "tbl", shard),
            Some(Arc::clone(&cache)),
            config(),
        )
    };
    let (a, b) = (mk(0), mk(1));
    a.apply(pos(1), &[put("p", "r", value(1, &[("s", 0)]))])
        .await
        .unwrap();
    b.apply(pos(1), &[put("p", "r", value(1, &[("s", 1)]))])
        .await
        .unwrap();
    a.park().await.unwrap();
    b.park().await.unwrap();
    for (s, want) in [(&a, 0), (&b, 1)] {
        let v = s.get("p", "r", NOW).await.unwrap().unwrap();
        assert_eq!(v.properties, props(&[("s", want)]));
        s.close().await.unwrap();
    }
    cache.close().await.unwrap();
}

/// Runs against a real S3-compatible store when `CT_TEST_S3_ENDPOINT` is set, e.g.
/// LocalStack from `deploy/local` (creates the `cheaptable` bucket on start):
///
/// ```sh
/// docker compose -f deploy/local/docker-compose.yml up -d localstack
/// CT_TEST_S3_ENDPOINT=http://127.0.0.1:4566 CT_TEST_S3_BUCKET=cheaptable \
///   AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1 \
///   cargo test -p cheaptable-storage --test shard s3_compatible
/// ```
#[tokio::test]
async fn s3_compatible_roundtrip() {
    let Ok(endpoint) = std::env::var("CT_TEST_S3_ENDPOINT") else {
        eprintln!("skipping: CT_TEST_S3_ENDPOINT not set");
        return;
    };
    let os = s3_object_store(&S3Config {
        bucket: std::env::var("CT_TEST_S3_BUCKET").unwrap_or_else(|_| "cheaptable".into()),
        region: std::env::var("AWS_REGION").ok(),
        endpoint: Some(endpoint),
        allow_http: true,
    })
    .unwrap();
    let prefix = shard_prefix("it", &format!("tbl-{}", std::process::id()), 0);
    let s = ShardStore::new(Arc::clone(&os), prefix.clone(), None, config());
    s.apply(pos(1), &[put("p", "r", value(1, &[("a", 1)]))])
        .await
        .unwrap();
    s.close().await.unwrap();
    let s = ShardStore::new(os, prefix, None, config());
    assert_eq!(s.open().await.unwrap(), pos(1));
    assert!(s.get("p", "r", NOW).await.unwrap().is_some());
    s.close().await.unwrap();
}

#[tokio::test]
async fn epoch_claims_fence_stale_owners_for_good() {
    let os = mem();
    let at = |e: u64| store(&os, config()).with_epoch(e);

    // An HA primary learns whether its epoch was ever opened.
    let first = at(1);
    assert!(first.claim_new().await.unwrap());
    assert!(!at(1).claim_new().await.unwrap());
    first
        .apply(pos(1), &[put("p", "a", value(1, &[]))])
        .await
        .unwrap();
    first.flush().await.unwrap();
    assert_eq!(first.max_claim().await.unwrap(), 1);

    // A newer owner fences it, and its writes fail for good.
    let new = at(2);
    assert_eq!(new.open().await.unwrap(), pos(1));
    // (A flush only reaches the manifest with something to write.)
    let _ = first.apply(pos(2), &[put("p", "z", value(1, &[]))]).await;
    let err = first.flush().await.unwrap_err();
    assert!(matches!(err, StorageError::Fenced), "{err:?}");
    assert_eq!(first.state().await, ShardState::Fenced);

    // A stale owner (e.g. its shard was parked) cannot reopen: it would fence
    // the new owner. Nor does it leave a newer claim behind.
    let zombie = at(1);
    let err = zombie.open().await.unwrap_err();
    assert!(matches!(err, StorageError::Fenced), "{err:?}");
    assert_eq!(zombie.state().await, ShardState::Fenced);
    assert!(new.get("p", "a", NOW).await.unwrap().is_some());
    new.apply(pos(2), &[put("p", "b", value(1, &[]))])
        .await
        .unwrap();
    new.flush().await.unwrap();
    // Older claims are pruned once the new owner opened.
    assert_eq!(new.max_claim().await.unwrap(), 2);
    new.close().await.unwrap();
}

#[tokio::test]
async fn owner_fenced_by_a_stale_writer_is_superseded_and_reopens() {
    let os = mem();
    let owner = store(&os, config()).with_epoch(3);
    owner
        .apply(pos(1), &[put("p", "a", value(1, &[]))])
        .await
        .unwrap();
    owner.flush().await.unwrap();

    // A writer that slipped in without a newer claim (here: claims off).
    let stale = store(&os, config());
    stale.open().await.unwrap();

    // The owner is fenced in SlateDB, but still holds the highest claim.
    let _ = owner.apply(pos(2), &[put("p", "z", value(1, &[]))]).await;
    let err = owner.flush().await.unwrap_err();
    assert!(matches!(err, StorageError::Superseded), "{err:?}");
    assert!(owner.is_superseded());
    assert_ne!(owner.state().await, ShardState::Fenced);
    assert!(matches!(
        owner.get("p", "a", NOW).await.unwrap_err(),
        StorageError::Superseded
    ));

    // Reopening at the same epoch takes the shard back.
    let again = store(&os, config()).with_epoch(3);
    assert_eq!(again.open().await.unwrap(), pos(1));
    again
        .apply(pos(2), &[put("p", "b", value(1, &[]))])
        .await
        .unwrap();
    again.flush().await.unwrap();
    let _ = stale.apply(pos(2), &[put("p", "z", value(1, &[]))]).await;
    assert!(matches!(stale.flush().await, Err(StorageError::Fenced)));
    again.close().await.unwrap();
}
