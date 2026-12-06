//! Kills a writer process with SIGKILL at varying points and checks that every
//! acknowledged frame is recovered, with gapless LSNs, while segments rotate and are
//! truncated and recycled underneath.
//!
//! The child is this same test binary, re-run with `CT_WAL_CRASH_CHILD=<dir>`. It
//! prints `ACK <lsn> <payload>` after each acknowledged append and `TRUNC <lsn>`
//! before each truncate request.
//!
//! SIGKILL leaves the page cache intact, so this covers process crashes; power-loss
//! torn writes are covered by the tail-damage tests in `journal.rs`.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use bytes::Bytes;
use cheaptable_wal::{FrameFlags, IoMode, Wal, WalConfig, WalError};

const CHILD_ENV: &str = "CT_WAL_CRASH_CHILD";

fn config() -> WalConfig {
    let io = match std::env::var("CT_WAL_IO").as_deref() {
        Ok("std") => IoMode::Std,
        Ok("uring") => IoMode::Uring,
        _ => IoMode::Auto,
    };
    WalConfig {
        segment_bytes: 64 * 1024,
        spare_segments: 2,
        io,
        ..WalConfig::default()
    }
}

fn child(dir: &Path) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (wal, rec) = Wal::open(dir, config(), 0).await.unwrap();
        assert!(rec.frames.is_empty());
        let out = std::sync::Arc::new(std::sync::Mutex::new(std::io::stdout()));
        let mut tasks = Vec::new();
        for t in 0..8u64 {
            let (wal, out) = (wal.clone(), out.clone());
            tasks.push(tokio::spawn(async move {
                // Runs until the parent kills the process.
                for i in 0u64..u64::MAX {
                    let body = format!(
                        "t{t}-{i}-{}",
                        "x".repeat(((t * 131 + i * 17) % 900) as usize)
                    );
                    let lsn = wal
                        .append(1, FrameFlags::default(), Bytes::from(body.clone()))
                        .await
                        .unwrap();
                    let truncate = t == 0 && i % 64 == 63 && lsn > 200;
                    {
                        let mut o = out.lock().unwrap();
                        writeln!(o, "ACK {lsn} {body}").unwrap();
                        if truncate {
                            writeln!(o, "TRUNC {}", lsn - 200).unwrap();
                        }
                        o.flush().unwrap();
                    }
                    if truncate {
                        wal.truncate(lsn - 200).await.unwrap();
                    }
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
    });
}

#[test]
fn sigkill_loses_no_acknowledged_frame() {
    if let Ok(dir) = std::env::var(CHILD_ENV) {
        child(Path::new(&dir));
        return;
    }
    for round in 0..8u64 {
        let d = tempfile::tempdir().unwrap();
        let mut proc = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "sigkill_loses_no_acknowledged_frame",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD_ENV, d.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let kill_after = 300 + round * 450;
        let mut acked = BTreeMap::new();
        let mut max_trunc = 0;
        let mut lines = BufReader::new(proc.stdout.take().unwrap()).lines();
        while acked.len() < kill_after as usize {
            let Some(line) = lines.next() else { break };
            let line = line.unwrap();
            if let Some(rest) = line.strip_prefix("ACK ") {
                let (lsn, body) = rest.split_once(' ').unwrap();
                acked.insert(lsn.parse::<u64>().unwrap(), body.to_string());
            } else if let Some(lsn) = line.strip_prefix("TRUNC ") {
                max_trunc = max_trunc.max(lsn.parse().unwrap());
            }
        }
        proc.kill().unwrap(); // SIGKILL
        proc.wait().unwrap();
        // Drain anything acked after our count but before the kill.
        for line in lines.map_while(Result::ok) {
            if let Some(rest) = line.strip_prefix("ACK ") {
                let (lsn, body) = rest.split_once(' ').unwrap();
                acked.insert(lsn.parse().unwrap(), body.to_string());
            } else if let Some(lsn) = line.strip_prefix("TRUNC ") {
                max_trunc = max_trunc.max(lsn.parse().unwrap());
            }
        }
        assert!(acked.len() >= kill_after as usize, "child exited early");

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // A truncate may have reclaimed segments without our seeing its line;
            // never beyond the highest one requested.
            let (wal, rec) = match Wal::open(d.path(), config(), 0).await {
                Err(WalError::MissingLsn {
                    first_available, ..
                }) => {
                    assert!(first_available - 1 <= max_trunc);
                    Wal::open(d.path(), config(), first_available - 1)
                        .await
                        .unwrap()
                }
                r => r.unwrap(),
            };
            let first = rec.frames.first().map_or(rec.next_lsn, |f| f.header.lsn);
            assert!(first <= max_trunc + 1);
            let recovered: BTreeMap<u64, Bytes> = rec
                .frames
                .iter()
                .map(|f| (f.header.lsn, f.payload.clone()))
                .collect();
            assert_eq!(
                recovered.keys().copied().collect::<Vec<_>>(),
                (first..rec.next_lsn).collect::<Vec<_>>(),
                "LSNs must be gapless"
            );
            for (lsn, body) in acked.range(first..) {
                assert_eq!(
                    recovered.get(lsn),
                    Some(&Bytes::from(body.clone())),
                    "round {round}: acked lsn {lsn} lost"
                );
            }
            // The log continues where it stopped.
            let next = wal
                .append(1, FrameFlags::default(), "after".into())
                .await
                .unwrap();
            assert_eq!(next, rec.next_lsn);
            wal.close().await.unwrap();
        });
        std::thread::sleep(Duration::from_millis(10));
    }
}
