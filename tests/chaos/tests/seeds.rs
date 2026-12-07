//! Runs chaos seeds (see the crate docs). Needs `CT_TEST_ETCD_ENDPOINTS`.
//!
//! * `CT_CHAOS_SEEDS`: how many seeds (default 2; the M3 exit criterion is 100+);
//! * `CT_CHAOS_FIRST_SEED`: the first seed (default 1), to replay a failure;
//! * `CT_CHAOS_FAULTS`: faults per seed (default 4);
//! * `CT_CHAOS_PARALLEL`: seeds run at once (default 2).

use std::sync::Arc;

use cheaptable_chaos::run_seed;
use cheaptable_integration_tests::etcd;
use tokio::sync::Semaphore;

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn chaos_seeds() {
    let Some(etcd) = etcd() else { return };
    let seeds = env("CT_CHAOS_SEEDS", 2);
    let first = env("CT_CHAOS_FIRST_SEED", 1);
    let faults = env("CT_CHAOS_FAULTS", 4) as usize;
    let parallel = Arc::new(Semaphore::new(env("CT_CHAOS_PARALLEL", 2) as usize));
    let mut runs = tokio::task::JoinSet::new();
    for seed in first..first + seeds {
        let (etcd, parallel) = (etcd.clone(), Arc::clone(&parallel));
        runs.spawn(async move {
            let _permit = parallel.acquire().await.unwrap();
            run_seed(etcd, seed, faults).await
        });
    }
    let mut failures = vec![];
    let (mut acked, mut failed) = (0, 0);
    while let Some(r) = runs.join_next().await {
        match r.unwrap() {
            Ok(o) => {
                eprintln!(
                    "seed {}: ok in {:?}, {} acked / {} failed writes, faults {:?}",
                    o.seed, o.elapsed, o.acked, o.failed, o.faults
                );
                acked += o.acked;
                failed += o.failed;
            }
            Err(e) => {
                eprintln!("FAILED {e}");
                failures.push(e);
            }
        }
    }
    eprintln!(
        "{} seeds, {} failed; {acked} acked writes checked, {failed} failed writes",
        seeds,
        failures.len()
    );
    assert!(failures.is_empty(), "{failures:#?}");
}
