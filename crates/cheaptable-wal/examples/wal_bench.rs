//! Group-commit throughput/latency baseline.
//!
//! ```sh
//! cargo run --release -p cheaptable-wal --example wal_bench -- <dir> [writers=64] [secs=5] [payload=4096]
//! ```
//! Point `<dir>` at the NVMe under test. `CT_WAL_IO=std|uring` pins the backend.

use std::time::{Duration, Instant};

use bytes::Bytes;
use cheaptable_wal::{FrameFlags, IoMode, Wal, WalConfig};

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let dir = args
        .get(1)
        .expect("usage: wal_bench <dir> [writers] [secs] [payload]");
    let arg = |i: usize, d: u64| args.get(i).map_or(d, |s| s.parse().unwrap());
    let (writers, secs, size) = (arg(2, 64), arg(3, 5), arg(4, 4096) as usize);
    let io = match std::env::var("CT_WAL_IO").as_deref() {
        Ok("std") => IoMode::Std,
        Ok("uring") => IoMode::Uring,
        _ => IoMode::Auto,
    };
    let _ = std::fs::remove_dir_all(dir);
    let (wal, _) = Wal::open(
        dir,
        WalConfig {
            io,
            ..WalConfig::default()
        },
        0,
    )
    .await
    .unwrap();
    let payload = Bytes::from(vec![0x5A; size]);
    let stop = Instant::now() + Duration::from_secs(secs);
    let tasks: Vec<_> = (0..writers)
        .map(|_| {
            let (wal, payload) = (wal.clone(), payload.clone());
            tokio::spawn(async move {
                let mut lat = Vec::new();
                while Instant::now() < stop {
                    let t = Instant::now();
                    wal.append(1, FrameFlags::default(), payload.clone())
                        .await
                        .unwrap();
                    lat.push(t.elapsed());
                }
                lat
            })
        })
        .collect();
    let mut lat = Vec::new();
    for t in tasks {
        lat.extend(t.await.unwrap());
    }
    lat.sort();
    let s = wal.stats();
    let pct = |p: f64| lat[((lat.len() as f64 * p) as usize).min(lat.len() - 1)];
    println!(
        "backend={} writers={writers} payload={size}B: {:.0} appends/s, {:.0} fsyncs/s, {:.1} frames/fsync, {:.1} MB/s",
        wal.backend(),
        s.frames as f64 / secs as f64,
        s.flushes as f64 / secs as f64,
        s.frames as f64 / s.flushes as f64,
        s.bytes as f64 / secs as f64 / 1e6,
    );
    println!(
        "latency p50={:?} p99={:?} p99.9={:?} max={:?}",
        pct(0.50),
        pct(0.99),
        pct(0.999),
        lat[lat.len() - 1]
    );
    wal.close().await.unwrap();
}
