//! Chaos harness (M3 exit criteria, spec §13): RPO 0 under seeded fault
//! schedules.
//!
//! One seed is one run: an in-process cluster of six nodes over three AZs, a
//! 2-shard HA table, writers that each own a few keys and write increasing
//! values to them, and a fault schedule drawn from the seed:
//!
//! * **kill-primary / kill-backup**: SIGKILL-like crash (nothing flushed), the
//!   node restarts in place after the hold;
//! * **zombie-primary**: the primary loses etcd and every peer but keeps
//!   serving its clients;
//! * **az-partition**: every node of one AZ loses etcd and its peers;
//! * **slow-disk**: each `fdatasync` on a member's WAL takes 20-300 ms.
//!
//! One fault at a time (RF 3 tolerates one): each lasts 0.5-6 s (the node
//! lease is 3 s: long ones fail over, short ones must not), then it is
//! healed and the shards must settle again (`ACTIVE`, every member `READY`).
//!
//! The check is the single-writer register rule for every key: its final value
//! is the last acknowledged one or a later attempted one (a write that failed
//! may still have reached a majority); never an older one, i.e. no
//! acknowledged write is lost. A read right after an acknowledged write must
//! return it (no stale read from a deposed primary).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cheaptable_control::ControllerConfig;
use cheaptable_core::shard::partition_hash;
use cheaptable_integration_tests::*;
use cheaptable_meta::{MetaStore, ReportState, RoutingEntry, ShardReport, ShardState};
use cheaptable_proto::v1 as pb;
use pb::data_plane_client::DataPlaneClient;
use tokio::sync::watch;
use tonic::transport::Channel;

pub const AZS: [&str; 3] = ["az-a", "az-b", "az-c"];
const TENANT: &str = "chaos";
const TABLE: &str = "kv";
const SHARDS: u32 = 2;
const WRITERS: usize = 3;
const KEYS_PER_WRITER: usize = 4;

/// splitmix64: small, seedable, good enough to draw schedules.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
    pub fn millis(&mut self, lo: u64, hi: u64) -> Duration {
        Duration::from_millis(lo + self.below(hi - lo + 1))
    }
    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    KillPrimary,
    KillBackup,
    ZombiePrimary,
    AzPartition,
    SlowDisk,
}

const FAULTS: [Fault; 5] = [
    Fault::KillPrimary,
    Fault::KillBackup,
    Fault::ZombiePrimary,
    Fault::AzPartition,
    Fault::SlowDisk,
];

#[derive(Debug, Default)]
pub struct Outcome {
    pub seed: u64,
    pub faults: Vec<String>,
    pub acked: u64,
    pub failed: u64,
    pub elapsed: Duration,
}

/// Writes to one key, in order: (value, acknowledged).
type History = Vec<(i64, bool)>;

pub async fn run_seed(etcd: Vec<String>, seed: u64, faults: usize) -> Result<Outcome, String> {
    let t0 = Instant::now();
    let mut rng = Rng::new(seed);
    let mut c = Cluster::new(etcd).await;
    c.controller_config = Box::new(|id, endpoint| {
        let mut cfg = ControllerConfig::new(id, endpoint);
        cfg.reconcile_interval = Duration::from_millis(250);
        cfg.election_ttl = Duration::from_secs(2);
        cfg.heal_grace = Duration::from_secs(3);
        cfg
    });
    c.start_controller("ctl-1").await;
    let mut links = HashMap::new();
    for az in AZS {
        for i in 1..=2 {
            let id = format!("{az}-{i}");
            links.insert(id.clone(), c.start_linked_node(&id, az).await);
        }
    }
    let table_id = c
        .admin()
        .await
        .create_table(create_req(
            TENANT,
            TABLE,
            pb::DurabilityMode::HaMultiAz,
            SHARDS,
        ))
        .await
        .map_err(|e| format!("create table: {e}"))?
        .into_inner()
        .table_id;
    settle(&c, &table_id).await?;

    let (stop_tx, stop) = watch::channel(false);
    let histories: Arc<Mutex<BTreeMap<String, History>>> = Default::default();
    let violations: Arc<Mutex<Vec<String>>> = Default::default();
    let mut writers = vec![];
    for w in 0..WRITERS {
        writers.push(tokio::spawn(writer(
            c.meta.clone(),
            w,
            stop.clone(),
            Arc::clone(&histories),
            Arc::clone(&violations),
        )));
    }

    let mut out = Outcome {
        seed,
        ..Default::default()
    };
    let mut result = Ok(());
    for _ in 0..faults {
        tokio::time::sleep(rng.millis(200, 1500)).await;
        let fault = *rng.pick(&FAULTS);
        let shard = c.shard(&table_id, rng.below(SHARDS as u64) as u32).await;
        let members: Vec<String> = s_members(&shard);
        let hold = rng.millis(500, 6000);
        let what = match fault {
            Fault::KillPrimary | Fault::KillBackup => {
                let id = if fault == Fault::KillPrimary {
                    shard.primary_node_id.clone()
                } else {
                    rng.pick(&shard.replicas).clone()
                };
                let az = c.nodes[&id].az.clone();
                c.crash_node(&id).await;
                tokio::time::sleep(hold).await;
                links.insert(id.clone(), c.start_linked_node(&id, &az).await);
                format!("{fault:?}({id}, {hold:?})")
            }
            Fault::ZombiePrimary => {
                let id = shard.primary_node_id.clone();
                links[&id].cut();
                c.cut_peers(&id, true);
                tokio::time::sleep(hold).await;
                links[&id].heal();
                c.cut_peers(&id, false);
                format!("{fault:?}({id}, {hold:?})")
            }
            Fault::AzPartition => {
                let az = c.nodes[rng.pick(&members)].az.clone();
                let ids: Vec<String> = c
                    .nodes
                    .values()
                    .filter(|n| n.az == az)
                    .map(|n| n.id.clone())
                    .collect();
                for id in &ids {
                    links[id].cut();
                    c.cut_peers(id, true);
                }
                tokio::time::sleep(hold).await;
                for id in &ids {
                    links[id].heal();
                    c.cut_peers(id, false);
                }
                format!("{fault:?}({az}, {hold:?})")
            }
            Fault::SlowDisk => {
                let id = rng.pick(&members).clone();
                let delay = rng.millis(20, 300);
                c.nodes[&id].sync_delay.set(delay);
                tokio::time::sleep(hold).await;
                c.nodes[&id].sync_delay.set(Duration::ZERO);
                format!("{fault:?}({id}, {delay:?}, {hold:?})")
            }
        };
        out.faults.push(what);
        if let Err(e) = settle(&c, &table_id).await {
            result = Err(e);
            break;
        }
    }

    let _ = stop_tx.send(true);
    for w in writers {
        let _ = w.await;
    }
    if result.is_ok() {
        result = settle(&c, &table_id).await;
    }
    if result.is_ok() {
        let h = histories.lock().unwrap().clone();
        result = check(&c, &h, &mut out).await;
    }
    let v = violations.lock().unwrap().clone();
    if result.is_ok() && !v.is_empty() {
        result = Err(v.join("; "));
    }
    c.shutdown().await;
    out.elapsed = t0.elapsed();
    result
        .map(|()| out)
        .map_err(|e| format!("seed {seed}: {e}"))
}

fn s_members(s: &cheaptable_meta::ShardRecord) -> Vec<String> {
    s.log_members().into_iter().map(str::to_owned).collect()
}

/// Waits until every shard is `ACTIVE` with each member `READY` at its epoch.
async fn settle(c: &Cluster, table_id: &str) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        let shards = c.shards(table_id).await;
        let mut ok = shards.len() == SHARDS as usize;
        for s in &shards {
            ok &= s.state == ShardState::Active && s.replicas.len() == 2;
            for n in s.log_members() {
                let r = c
                    .meta
                    .get::<ShardReport>(&c.meta.keys().report(n, table_id, s.shard_id))
                    .await
                    .map_err(|e| e.to_string())?
                    .map(|v| v.value);
                ok &= r.is_some_and(|r| r.epoch == s.epoch && r.state == ReportState::Ready);
            }
        }
        if ok {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err(format!("shards did not settle: {shards:?}"));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Every key's final value is its last acknowledged one or a later attempt.
async fn check(
    c: &Cluster,
    histories: &BTreeMap<String, History>,
    out: &mut Outcome,
) -> Result<(), String> {
    let r = Router::new(c, TENANT, TABLE);
    for (key, h) in histories {
        out.acked += h.iter().filter(|w| w.1).count() as u64;
        out.failed += h.iter().filter(|w| !w.1).count() as u64;
        let got = r
            .get(key, "row")
            .await
            .map_err(|e| format!("read {key}: {e}"))?;
        let from = h.iter().rposition(|w| w.1);
        let ok = match (from, got) {
            (Some(i), Some(v)) => h[i..].iter().any(|w| w.0 == v),
            (Some(_), None) => false,
            (None, None) => true,
            (None, Some(v)) => h.iter().any(|w| w.0 == v),
        };
        if !ok {
            return Err(format!(
                "{key}: read {got:?}; last acked {:?}, then {:?}",
                from.map(|i| h[i].0),
                from.map_or(&h[..], |i| &h[i + 1..])
            ));
        }
    }
    Ok(())
}

/// Writes increasing values to its keys until stopped; records each attempt.
async fn writer(
    meta: MetaStore,
    w: usize,
    stop: watch::Receiver<bool>,
    histories: Arc<Mutex<BTreeMap<String, History>>>,
    violations: Arc<Mutex<Vec<String>>>,
) {
    let mut clients: HashMap<String, DataPlaneClient<Channel>> = HashMap::new();
    let mut value = 0i64;
    while !*stop.borrow() {
        value += 1;
        let key = format!("w{w}-k{}", value as usize % KEYS_PER_WRITER);
        let res = attempt(&meta, &mut clients, &key, Some(value)).await;
        histories
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .push((value, res.is_ok()));
        match res {
            Ok(_) if value % 4 == 0 => {
                // Read your write: a deposed primary must not serve it stale.
                if let Ok(Some(got)) = attempt(&meta, &mut clients, &key, None).await
                    && got != value
                {
                    violations
                        .lock()
                        .unwrap()
                        .push(format!("{key}: wrote {value}, then read {got}"));
                }
            }
            Ok(_) => {}
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
}

/// One write (`Some`) or read (`None`) of `key`, routed like the proxy; no retry.
async fn attempt(
    meta: &MetaStore,
    clients: &mut HashMap<String, DataPlaneClient<Channel>>,
    key: &str,
    write: Option<i64>,
) -> Result<Option<i64>, String> {
    let h = partition_hash(key);
    let route = meta
        .list::<RoutingEntry>(&meta.keys().table_routing(TENANT, TABLE))
        .await
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|v| v.value)
        .find(|r| h >= r.hash_start && h <= r.hash_end)
        .ok_or("no route")?;
    if route.primary_grpc_addr.is_empty() {
        return Err("no address".into());
    }
    let addr = format!("http://{}", route.primary_grpc_addr);
    let client = match clients.get(&addr) {
        Some(c) => c.clone(),
        None => {
            let ch = tonic::transport::Endpoint::from_shared(addr.clone())
                .map_err(|e| e.to_string())?
                .connect_timeout(Duration::from_secs(1))
                .timeout(Duration::from_secs(5))
                .connect_lazy();
            let c = DataPlaneClient::new(ch);
            clients.insert(addr.clone(), c.clone());
            c
        }
    };
    let shard_route = Some(pb::ShardRoute {
        table_id: route.table_id.clone(),
        shard_id: route.shard_id,
        expected_epoch: route.epoch,
    });
    let mut client = client;
    match write {
        Some(v) => client
            .upsert(pb::WriteEntityRequest {
                tenant: tenant(TENANT),
                route: shard_route,
                entity: Some(entity(key, "row", v)),
                if_match: None,
                upsert_mode: 0,
            })
            .await
            .map(|_| Some(v))
            .map_err(|s| s.to_string()),
        None => match client
            .get_entity(pb::GetEntityRequest {
                tenant: tenant(TENANT),
                route: shard_route,
                partition_key: key.into(),
                row_key: "row".into(),
                select: vec![],
            })
            .await
        {
            Ok(r) => Ok(r.into_inner().entity.as_ref().and_then(int_prop)),
            Err(s) if s.code() == tonic::Code::NotFound => Ok(None),
            Err(s) => Err(s.to_string()),
        },
    }
}
