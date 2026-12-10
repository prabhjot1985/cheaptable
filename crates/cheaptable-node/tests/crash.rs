//! Process-level crash tests: run the real `cheaptable-node` binary, write
//! concurrently, `SIGKILL` it at a random point, restart, and check (spec M1 exit):
//! * intact NVMe: every acknowledged write is present (RPO 0 for `FSYNC`);
//! * wiped NVMe: everything flushed to S3 is present (loss bounded by the tail);
//! * always: every EGT is all-or-nothing.
//!
//! The object store is a local directory, so no S3 emulator is needed.

mod common;

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cheaptable_proto::v1::BatchOpType;
use common::*;

const SHARDS: u32 = 4;

struct Env {
    _tmp: tempfile::TempDir,
    root: PathBuf,
}

impl Env {
    fn new(wal_sync: &str) -> Env {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        std::fs::write(
            root.join("shards.json"),
            format!(
                r#"{{"tables":[{{"table_id":"{TABLE}","shard_count":{SHARDS},"wal_sync":"{wal_sync}"}}]}}"#
            ),
        )
        .unwrap();
        Env { _tmp: tmp, root }
    }

    fn wal_dir(&self) -> PathBuf {
        self.root.join("wal")
    }

    fn spawn(&self) -> (Child, SocketAddr) {
        let mut child = Command::new(env!("CARGO_BIN_EXE_cheaptable-node"))
            .args(["--node-id", "n1", "--az", "az1", "--listen", "127.0.0.1:0"])
            .arg("--shards-config")
            .arg(self.root.join("shards.json"))
            .arg("--wal-dir")
            .arg(self.wal_dir())
            .arg("--object-store-dir")
            .arg(self.root.join("s3"))
            .args(["--memtable-flush-age-ms", "300", "--cache-memory-mb", "16"])
            .env(
                "CT_WAL_IO",
                std::env::var("CT_WAL_IO").unwrap_or("auto".into()),
            )
            .env("RUST_LOG", "warn")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let addr = line
            .trim()
            .strip_prefix("listening on ")
            .unwrap_or_else(|| panic!("unexpected node output {line:?}"))
            .parse()
            .unwrap();
        (child, addr)
    }
}

fn seed() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .subsec_nanos() as u64
}

/// What the writers saw acknowledged.
#[derive(Default)]
struct Acked {
    singles: BTreeSet<(String, String)>,
    /// `(pk, egt id)`: rows `egt-<id>-0..3`.
    egts: BTreeSet<(String, u64)>,
    /// Every EGT attempted, acknowledged or not.
    attempted_egts: BTreeSet<(String, u64)>,
}

/// Writes until the node dies or `stop` is set. Single inserts and 3-row EGTs,
/// interleaved.
async fn writers(
    addr: SocketAddr,
    tag: String,
    workers: usize,
    acked: Arc<Mutex<Acked>>,
    stop: Arc<AtomicBool>,
) {
    let r = Router::new(SHARDS);
    let mut tasks = vec![];
    for w in 0..workers {
        let acked = Arc::clone(&acked);
        let stop = Arc::clone(&stop);
        let r = r.clone();
        let pk = format!("{tag}-w{w}");
        tasks.push(tokio::spawn(async move {
            let Ok(mut c) = cheaptable_proto::v1::data_plane_client::DataPlaneClient::connect(
                format!("http://{addr}"),
            )
            .await
            else {
                return;
            };
            for i in 0u64.. {
                if stop.load(Ordering::Relaxed) {
                    return;
                }
                if i % 4 == 3 {
                    acked.lock().unwrap().attempted_egts.insert((pk.clone(), i));
                    let ops = (0..3)
                        .map(|j| {
                            let e = entity(&pk, &format!("egt-{i}-{j}"), &[("i", int(i as i64))]);
                            (BatchOpType::BatchInsert, e, None)
                        })
                        .collect();
                    if c.batch(batch_req(&r, &pk, ops)).await.is_err() {
                        return;
                    }
                    acked.lock().unwrap().egts.insert((pk.clone(), i));
                } else {
                    let rk = format!("s-{i:06}");
                    let e = entity(&pk, &rk, &[("i", int(i as i64))]);
                    if c.insert(write_req(&r, e, None)).await.is_err() {
                        return;
                    }
                    acked.lock().unwrap().singles.insert((pk.clone(), rk));
                }
            }
        }));
    }
    for t in tasks {
        let _ = t.await;
    }
}

/// Checks EGT atomicity for every attempted EGT, and returns how many acked
/// singles / EGTs are missing.
async fn verify(addr: SocketAddr, acked: &Acked) -> (usize, usize) {
    let r = Router::new(SHARDS);
    let mut c = connect(addr).await;
    let pks: BTreeSet<_> = acked
        .singles
        .iter()
        .map(|(p, _)| p.clone())
        .chain(acked.attempted_egts.iter().map(|(p, _)| p.clone()))
        .collect();
    let mut missing_singles = 0;
    let mut missing_egts = 0;
    for pk in pks {
        let got = scan_all(&mut c, &r, &pk).await;
        for (p, id) in acked.attempted_egts.iter().filter(|(p, _)| *p == pk) {
            let n = (0..3)
                .filter(|j| got.contains_key(&format!("egt-{id}-{j}")))
                .count();
            assert!(n == 0 || n == 3, "EGT {p}/{id} partially applied: {n}/3");
            if n == 0 && acked.egts.contains(&(p.clone(), *id)) {
                missing_egts += 1;
            }
        }
        missing_singles += acked
            .singles
            .iter()
            .filter(|(p, rk)| *p == pk && !got.contains_key(rk))
            .count();
    }
    (missing_singles, missing_egts)
}

fn no_stop() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(false))
}

fn sigkill(child: &mut Child) {
    child.kill().unwrap(); // SIGKILL on unix
    child.wait().unwrap();
}

async fn run_and_kill(env: &Env, tag: &str, kill_after: Duration) -> Acked {
    let (mut child, addr) = env.spawn();
    let acked = Arc::new(Mutex::new(Acked::default()));
    let w = tokio::spawn(writers(
        addr,
        tag.to_string(),
        8,
        Arc::clone(&acked),
        no_stop(),
    ));
    // Count from the first ack: a cold start (CI) can take longer than
    // `kill_after` by itself.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while acked.lock().unwrap().singles.is_empty() && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(kill_after).await;
    sigkill(&mut child);
    w.await.unwrap();
    take(acked)
}

/// Takes the record once every writer has finished.
fn take(acked: Arc<Mutex<Acked>>) -> Acked {
    Arc::try_unwrap(acked)
        .ok()
        .expect("writers still running")
        .into_inner()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sigkill_with_intact_nvme_loses_no_acked_write() {
    let env = Env::new("fsync");
    let mut s = seed();
    let mut history = vec![];
    for round in 0..4 {
        s = s
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let kill_after = Duration::from_millis(150 + (s >> 33) % 600);
        let acked = run_and_kill(&env, &format!("r{round}"), kill_after).await;
        assert!(!acked.singles.is_empty(), "round {round} acked nothing");
        history.push(acked);

        // Restart and check every round so far: nothing acked is ever lost.
        let (mut child, addr) = env.spawn();
        for (i, acked) in history.iter().enumerate() {
            let (ms, me) = verify(addr, acked).await;
            assert_eq!(
                (ms, me),
                (0, 0),
                "round {i} lost acked writes after kill in round {round} ({kill_after:?})"
            );
        }
        sigkill(&mut child);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sigkill_with_wiped_nvme_keeps_everything_flushed() {
    let env = Env::new("fsync");
    // Phase 1: write, then wait well past the 300 ms age flush.
    let (mut child, addr) = env.spawn();
    let acked1 = Arc::new(Mutex::new(Acked::default()));
    let stop = no_stop();
    let w = tokio::spawn(writers(
        addr,
        "flushed".into(),
        4,
        Arc::clone(&acked1),
        Arc::clone(&stop),
    ));
    tokio::time::sleep(Duration::from_millis(400)).await;
    // Stop phase-1 writers without killing the node, then let the age flush run.
    stop.store(true, Ordering::Relaxed);
    w.await.unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    // Phase 2: a tail that may not reach S3.
    let acked2 = Arc::new(Mutex::new(Acked::default()));
    let w = tokio::spawn(writers(
        addr,
        "tail".into(),
        8,
        Arc::clone(&acked2),
        no_stop(),
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;
    sigkill(&mut child);
    w.await.unwrap();

    std::fs::remove_dir_all(env.wal_dir()).unwrap();
    let (mut child, addr) = env.spawn();
    let acked1 = take(acked1);
    assert!(!acked1.singles.is_empty());
    assert_eq!(verify(addr, &acked1).await, (0, 0), "flushed data lost");
    // The tail may be partly lost, but EGTs stay atomic (asserted in verify).
    let (ms, me) = verify(addr, &take(acked2)).await;
    eprintln!("wiped-NVMe tail loss: {ms} singles, {me} EGTs");
    sigkill(&mut child);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sigterm_flushes_and_buffered_mode_loses_nothing() {
    let env = Env::new("buffered");
    let (mut child, addr) = env.spawn();
    let acked = Arc::new(Mutex::new(Acked::default()));
    let w = tokio::spawn(writers(addr, "g".into(), 8, Arc::clone(&acked), no_stop()));
    tokio::time::sleep(Duration::from_millis(500)).await;
    unsafe { libc::kill(child.id() as i32, libc::SIGTERM) };
    let status = child.wait().unwrap();
    assert!(status.success(), "graceful shutdown failed: {status}");
    w.await.unwrap();

    // A graceful stop flushed everything to S3: even a wiped NVMe loses nothing.
    std::fs::remove_dir_all(env.wal_dir()).unwrap();
    let (mut child, addr) = env.spawn();
    assert_eq!(verify(addr, &take(acked)).await, (0, 0));
    sigkill(&mut child);
}
