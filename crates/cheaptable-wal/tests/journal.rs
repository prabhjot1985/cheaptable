//! End-to-end tests for the shard journal: group commit, recovery, rotation,
//! truncation/recycling, torn tails and fencing.

use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use cheaptable_wal::frame::{HEADER_LEN, TRAILER_LEN};
use cheaptable_wal::segment::parse_segment_file_name;
use cheaptable_wal::{Frame, FrameFlags, IoMode, Position, Wal, WalConfig, WalError};
use proptest::prelude::*;

/// `CT_WAL_IO=std|uring` pins the backend (default: auto).
fn io_mode() -> IoMode {
    match std::env::var("CT_WAL_IO").as_deref() {
        Ok("std") => IoMode::Std,
        Ok("uring") => IoMode::Uring,
        _ => IoMode::Auto,
    }
}

fn cfg() -> WalConfig {
    WalConfig {
        max_delay: Duration::ZERO,
        segment_bytes: 16 * 1024,
        io: io_mode(),
        ..WalConfig::default()
    }
}

fn payload(lsn: u64, len: usize) -> Bytes {
    let seed = format!("lsn-{lsn}-");
    seed.bytes().cycle().take(len).collect::<Vec<_>>().into()
}

fn segments(dir: &Path) -> Vec<(u64, PathBuf)> {
    let mut v: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| {
            let e = e.unwrap();
            let lsn = parse_segment_file_name(e.file_name().to_str()?)?;
            Some((lsn, e.path()))
        })
        .collect();
    v.sort();
    v
}

fn spares(dir: &Path) -> usize {
    fs::read_dir(dir)
        .unwrap()
        .filter(|e| {
            let n = e.as_ref().unwrap().file_name();
            n.to_str().unwrap().starts_with("spare_")
        })
        .count()
}

fn lsns(frames: &[Frame]) -> Vec<u64> {
    frames.iter().map(|f| f.header.lsn).collect()
}

fn frame_len(payload: usize) -> u64 {
    (HEADER_LEN + payload + TRAILER_LEN) as u64
}

/// File offset of the frame with `lsn` in the segment at `path`.
fn frame_offset(path: &Path, lsn: u64) -> u64 {
    let buf = fs::read(path).unwrap();
    (0..buf.len())
        .find(|&o| matches!(Frame::decode(&buf[o..]), Ok((f, _)) if f.header.lsn == lsn))
        .unwrap_or_else(|| panic!("frame {lsn} not found")) as u64
}

/// Where the flush after the one holding frame `lsn` starts: the next 4 KiB block.
fn next_flush_offset(path: &Path, lsn: u64, payload: usize) -> u64 {
    (frame_offset(path, lsn) + frame_len(payload)).next_multiple_of(4096)
}

async fn append_n(wal: &Wal, epoch: u64, range: std::ops::RangeInclusive<u64>, len: usize) {
    for lsn in range {
        let got = wal
            .append(epoch, FrameFlags::default(), payload(lsn, len))
            .await
            .unwrap();
        assert_eq!(got, lsn);
    }
}

#[tokio::test]
async fn append_then_recover() {
    let d = tempfile::tempdir().unwrap();
    let (wal, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert!(rec.frames.is_empty());
    assert_eq!(rec.next_lsn, 1);
    append_n(&wal, 1, 1..=10, 100).await;
    assert_eq!(wal.durable_position(), Position { epoch: 1, lsn: 10 });
    let s = wal.stats();
    assert_eq!((s.frames, s.flushes), (10, 10));
    wal.close().await.unwrap();

    let (wal, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert_eq!(lsns(&rec.frames), (1..=10).collect::<Vec<_>>());
    for f in &rec.frames {
        assert_eq!(f.payload, payload(f.header.lsn, 100));
        assert_eq!(f.header.epoch, 1);
    }
    assert!(
        rec.frames
            .windows(2)
            .all(|w| w[0].header.timestamp_ms <= w[1].header.timestamp_ms)
    );
    assert_eq!(rec.last, Position { epoch: 1, lsn: 10 });
    assert!(!rec.torn_tail);
    assert_eq!(wal.durable_position(), Position { epoch: 1, lsn: 10 });
    assert_eq!(
        wal.append(1, FrameFlags::default(), "x".into())
            .await
            .unwrap(),
        11
    );
    wal.close().await.unwrap();
}

/// A flush never writes into a block that holds earlier, acknowledged frames: each
/// one starts on the next 4 KiB block, so a torn write can only hurt unacked data.
#[tokio::test]
async fn each_flush_starts_on_a_fresh_block() {
    let d = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    append_n(&wal, 1, 1..=3, 10).await;
    wal.close().await.unwrap();
    let (_, path) = segments(d.path()).pop().unwrap();
    for lsn in 1..=3 {
        assert_eq!(frame_offset(&path, lsn), (lsn - 1) * 4096);
    }
    let (wal, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert_eq!(lsns(&rec.frames), vec![1, 2, 3]);
    // After restart, writing resumes on the next block too.
    append_n(&wal, 1, 4..=4, 10).await;
    wal.close().await.unwrap();
    assert_eq!(frame_offset(&path, 4), 3 * 4096);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_appends_are_group_committed() {
    let d = tempfile::tempdir().unwrap();
    let config = WalConfig {
        segment_bytes: 1 << 20,
        io: io_mode(),
        ..WalConfig::default()
    };
    let (wal, _) = Wal::open(d.path(), config.clone(), 0).await.unwrap();
    let tasks: Vec<_> = (0..32u64)
        .map(|t| {
            let wal = wal.clone();
            tokio::spawn(async move {
                let mut out = Vec::new();
                for i in 0..25u64 {
                    let body = Bytes::from(format!("task{t}-op{i}"));
                    let lsn = wal
                        .append(1, FrameFlags::default(), body.clone())
                        .await
                        .unwrap();
                    out.push((lsn, body));
                }
                out
            })
        })
        .collect();
    let mut written = Vec::new();
    for t in tasks {
        written.extend(t.await.unwrap());
    }
    let got: BTreeSet<u64> = written.iter().map(|w| w.0).collect();
    assert_eq!(got, (1..=800).collect());
    let s = wal.stats();
    assert_eq!(s.frames, 800);
    assert!(s.flushes < 800, "expected batching, got {s:?}");
    wal.close().await.unwrap();

    let (_, rec) = Wal::open(d.path(), config, 0).await.unwrap();
    written.sort();
    assert_eq!(rec.frames.len(), 800);
    for (f, (lsn, body)) in rec.frames.iter().zip(&written) {
        assert_eq!((f.header.lsn, &f.payload), (*lsn, body));
    }
}

#[tokio::test]
async fn rotation_truncation_and_recycling() {
    let d = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    // Each lone append is its own flush and takes a 4 KiB block: 4 per segment.
    append_n(&wal, 1, 1..=100, 1000).await;
    assert!(wal.stats().rotations >= 5);
    let before = segments(d.path()).len();
    assert!(before >= 6);

    let reclaimed = wal.truncate(50).await.unwrap();
    assert!(reclaimed <= 50 && reclaimed > 30, "reclaimed {reclaimed}");
    let segs = segments(d.path());
    assert!(segs.len() < before);
    assert_eq!(segs[0].0, reclaimed + 1);
    assert!(spares(d.path()) >= 1);

    // Recycled segments come back into service holding stale frames.
    append_n(&wal, 1, 101..=200, 1000).await;
    wal.close().await.unwrap();

    match Wal::open(d.path(), cfg(), 0).await {
        Err(WalError::MissingLsn {
            flushed: 0,
            first_available,
        }) => {
            assert_eq!(first_available, reclaimed + 1)
        }
        other => panic!("expected MissingLsn, got {:?}", other.map(|r| r.1)),
    }
    let (wal, rec) = Wal::open(d.path(), cfg(), reclaimed).await.unwrap();
    assert_eq!(lsns(&rec.frames), (reclaimed + 1..=200).collect::<Vec<_>>());
    for f in &rec.frames {
        assert_eq!(f.payload, payload(f.header.lsn, 1000));
    }
    // Truncating everything keeps the active segment.
    let r = wal.truncate(200).await.unwrap();
    assert_eq!(segments(d.path()).len(), 1);
    assert_eq!(segments(d.path())[0].0, r + 1);
    wal.close().await.unwrap();
}

#[tokio::test]
async fn open_filters_and_reclaims_flushed_frames() {
    let d = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    append_n(&wal, 1, 1..=60, 1000).await;
    wal.close().await.unwrap();
    let n = segments(d.path()).len();
    let (wal, rec) = Wal::open(d.path(), cfg(), 40).await.unwrap();
    assert_eq!(lsns(&rec.frames), (41..=60).collect::<Vec<_>>());
    assert!(segments(d.path()).len() < n);
    assert!(segments(d.path())[0].0 <= 41);
    wal.close().await.unwrap();
}

#[tokio::test]
async fn log_behind_s3_restarts_after_flushed_lsn() {
    let d = tempfile::tempdir().unwrap();
    // Fresh disk (Non-HA lost-NVMe recovery): numbering continues after S3.
    let (wal, rec) = Wal::open(d.path(), cfg(), 1000).await.unwrap();
    assert_eq!(rec.next_lsn, 1001);
    append_n(&wal, 2, 1001..=1003, 10).await;
    wal.close().await.unwrap();

    // Everything on disk is already in S3: start over after it.
    let (wal, rec) = Wal::open(d.path(), cfg(), 2000).await.unwrap();
    assert!(rec.frames.is_empty());
    assert_eq!(rec.last.lsn, 1003);
    assert_eq!(rec.next_lsn, 2001);
    append_n(&wal, 2, 2001..=2002, 10).await;
    wal.close().await.unwrap();

    let (_, rec) = Wal::open(d.path(), cfg(), 2000).await.unwrap();
    assert_eq!(lsns(&rec.frames), vec![2001, 2002]);
    assert_eq!(segments(d.path()).len(), 1);
}

#[tokio::test]
async fn torn_tail_is_cut_and_log_continues() {
    let d = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    append_n(&wal, 1, 1..=10, 100).await;
    wal.close().await.unwrap();

    // Corrupt the payload of frame 10.
    let (_, path) = segments(d.path()).pop().unwrap();
    let f = OpenOptions::new().write(true).open(&path).unwrap();
    f.write_all_at(b"X", frame_offset(&path, 10) + HEADER_LEN as u64 + 5)
        .unwrap();

    let (wal, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert!(rec.torn_tail);
    assert_eq!(lsns(&rec.frames), (1..=9).collect::<Vec<_>>());
    assert_eq!(rec.next_lsn, 10);
    assert_eq!(
        wal.append(1, FrameFlags::default(), "new-10".into())
            .await
            .unwrap(),
        10
    );
    wal.close().await.unwrap();

    let (_, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert!(!rec.torn_tail);
    assert_eq!(rec.frames.len(), 10);
    assert_eq!(rec.frames[9].payload, Bytes::from("new-10"));
}

/// A crash mid-batch can persist a later frame without an earlier one. After
/// recovery, a new frame of the same size must not splice that orphan back in.
#[tokio::test]
async fn orphaned_frames_from_torn_batch_never_resurrect() {
    let d = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    append_n(&wal, 1, 1..=5, 100).await;
    wal.close().await.unwrap();

    let (_, path) = segments(d.path()).pop().unwrap();
    let mut torn = BytesMut::new();
    Frame::new(FrameFlags::default(), 1, 6, 0, payload(6, 100)).encode(&mut torn);
    Frame::new(FrameFlags::default(), 1, 7, 0, payload(7, 100)).encode(&mut torn);
    torn[HEADER_LEN + 1] ^= 0xFF; // frame 6 never fully reached disk
    let f = OpenOptions::new().write(true).open(&path).unwrap();
    f.write_all_at(&torn, next_flush_offset(&path, 5, 100))
        .unwrap();

    let (wal, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert!(rec.torn_tail);
    assert_eq!(rec.next_lsn, 6);
    // Same length as the old frame 6, so it ends exactly where the orphan 7 began.
    append_n(&wal, 1, 6..=6, 100).await;
    wal.close().await.unwrap();

    let (_, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert_eq!(lsns(&rec.frames), (1..=6).collect::<Vec<_>>());
}

#[tokio::test]
async fn segments_after_a_gap_are_discarded() {
    let d = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    append_n(&wal, 1, 1..=40, 1000).await;
    wal.close().await.unwrap();
    let segs = segments(d.path());
    assert!(segs.len() >= 3);
    // Wipe the second segment's last frame: it and everything after was never acked.
    let (_, p1) = &segs[1];
    let (s2, _) = &segs[2];
    let last_in_s1 = s2 - 1;
    let off = frame_offset(p1, last_in_s1);
    let f = OpenOptions::new().write(true).open(p1).unwrap();
    f.write_all_at(&[0u8; 64], off).unwrap();

    let (wal, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert_eq!(lsns(&rec.frames), (1..last_in_s1).collect::<Vec<_>>());
    assert_eq!(segments(d.path()).len(), 2);
    append_n(&wal, 1, last_in_s1..=last_in_s1 + 3, 1000).await;
    wal.close().await.unwrap();
    let (_, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert_eq!(lsns(&rec.frames), (1..=last_in_s1 + 3).collect::<Vec<_>>());
}

#[tokio::test]
async fn epochs_are_fenced() {
    let d = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert_eq!(
        wal.append(2, FrameFlags::default(), "a".into())
            .await
            .unwrap(),
        1
    );
    assert!(matches!(
        wal.append(1, FrameFlags::default(), "b".into()).await,
        Err(WalError::StaleEpoch {
            frame: 1,
            accepted: 2
        })
    ));
    assert_eq!(wal.fence(5).await.unwrap(), Position { epoch: 2, lsn: 1 });
    assert!(matches!(
        wal.append(4, FrameFlags::default(), "c".into()).await,
        Err(WalError::StaleEpoch {
            frame: 4,
            accepted: 5
        })
    ));
    assert!(matches!(
        wal.fence(3).await,
        Err(WalError::StaleEpoch { .. })
    ));
    // A rejected append does not consume an LSN.
    assert_eq!(
        wal.append(5, FrameFlags::default(), "d".into())
            .await
            .unwrap(),
        2
    );
    wal.close().await.unwrap();

    // The accepted epoch survives restart through the frames themselves.
    let (wal, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert_eq!(rec.last, Position { epoch: 5, lsn: 2 });
    assert!(matches!(
        wal.append(4, FrameFlags::default(), "e".into()).await,
        Err(WalError::StaleEpoch { .. })
    ));
    wal.close().await.unwrap();
}

fn encoded(epoch: u64, lsn: u64, body: &str) -> Bytes {
    let mut b = BytesMut::new();
    Frame::new(
        FrameFlags::default(),
        epoch,
        lsn,
        1_700_000_000_000 + lsn,
        Bytes::copy_from_slice(body.as_bytes()),
    )
    .encode(&mut b);
    b.freeze()
}

#[tokio::test]
async fn backup_sink_appends_raw_frames() {
    let d = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(d.path(), cfg(), 100).await.unwrap();
    wal.append_raw(3, 101, encoded(3, 101, "a")).await.unwrap();
    assert!(matches!(
        wal.append_raw(3, 103, encoded(3, 103, "c")).await,
        Err(WalError::LsnGap {
            expected: 102,
            got: 103
        })
    ));
    // A frame from a later epoch than the stream's.
    assert!(matches!(
        wal.append_raw(3, 102, encoded(4, 102, "b")).await,
        Err(WalError::FrameMismatch { .. })
    ));
    let mut bad = BytesMut::from(&encoded(3, 102, "b")[..]);
    bad[HEADER_LEN] ^= 1;
    assert!(matches!(
        wal.append_raw(3, 102, bad.freeze()).await,
        Err(WalError::Checksum)
    ));
    assert!(matches!(
        wal.append_raw(2, 102, encoded(2, 102, "b")).await,
        Err(WalError::StaleEpoch { .. })
    ));
    wal.append_raw(3, 102, encoded(3, 102, "b")).await.unwrap();
    assert_eq!(wal.durable_position(), Position { epoch: 3, lsn: 102 });
    // A new primary (epoch 4) re-sends its predecessor's frames as they are,
    // but a frame's epoch never goes back in the log.
    assert!(matches!(
        wal.append_raw(4, 103, encoded(2, 103, "x")).await,
        Err(WalError::FrameMismatch { .. })
    ));
    wal.append_raw(4, 103, encoded(3, 103, "c")).await.unwrap();
    assert_eq!(wal.durable_position(), Position { epoch: 3, lsn: 103 });
    assert!(matches!(
        wal.append_raw(3, 104, encoded(3, 104, "d")).await,
        Err(WalError::StaleEpoch { .. })
    ));
    wal.close().await.unwrap();

    let (_, rec) = Wal::open(d.path(), cfg(), 100).await.unwrap();
    assert_eq!(lsns(&rec.frames), vec![101, 102, 103]);
    // Raw frames are stored byte-for-byte, timestamps included.
    assert_eq!(rec.frames[1].header.timestamp_ms, 1_700_000_000_102);
    assert_eq!(rec.frames[1].payload, Bytes::from("b"));
}

#[tokio::test]
async fn submit_raw_preserves_submission_order() {
    let d = tempfile::tempdir().unwrap();
    let (wal, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert_eq!(rec.next_lsn, 1);
    // Queue many frames back to back without awaiting: each is enqueued before
    // `submit_raw` returns, so LSN order is preserved and they group-commit.
    let acks: Vec<_> = (1..=50)
        .map(|lsn| {
            wal.submit_raw(1, lsn, encoded(1, lsn, &format!("f{lsn}")))
                .unwrap()
        })
        .collect();
    for (i, ack) in acks.into_iter().enumerate() {
        assert_eq!(ack.wait().await.unwrap(), i as u64 + 1);
    }
    assert!(wal.stats().flushes < 50, "frames should share fsyncs");
    // A gap is still rejected through the ack.
    assert!(matches!(
        wal.submit_raw(1, 52, encoded(1, 52, "x"))
            .unwrap()
            .wait()
            .await,
        Err(WalError::LsnGap { .. })
    ));
    wal.close().await.unwrap();
    let (_, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert_eq!(lsns(&rec.frames), (1..=50).collect::<Vec<_>>());
}

#[tokio::test]
async fn oversized_frame_is_rejected() {
    let d = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert!(matches!(
        wal.append(1, FrameFlags::default(), vec![0u8; 16 * 1024].into())
            .await,
        Err(WalError::FrameTooLarge { .. })
    ));
    // A frame that fills a whole segment is fine.
    let max = 16 * 1024 - HEADER_LEN - TRAILER_LEN;
    assert_eq!(
        wal.append(1, FrameFlags::default(), vec![1u8; max].into())
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        wal.append(1, FrameFlags::default(), "x".into())
            .await
            .unwrap(),
        2
    );
    wal.close().await.unwrap();
    let (_, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    assert_eq!(lsns(&rec.frames), vec![1, 2]);
}

#[tokio::test]
async fn closed_handle_reports_closed() {
    let d = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    let other = wal.clone();
    wal.close().await.unwrap();
    assert!(matches!(
        other.append(1, FrameFlags::default(), "x".into()).await,
        Err(WalError::Closed)
    ));
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 32, ..ProptestConfig::default() })]

    /// Whatever a crash does to the unsynced end of the log, recovery yields a prefix
    /// of what was written, and the log stays appendable.
    #[test]
    fn recovery_after_arbitrary_tail_damage_is_a_prefix(
        sizes in prop::collection::vec(1usize..3000, 1..60),
        cut in any::<prop::sample::Index>(),
        zero_rest in any::<bool>(),
        flip in any::<u8>(),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let d = tempfile::tempdir().unwrap();
            let (wal, _) = Wal::open(d.path(), cfg(), 0).await.unwrap();
            for (i, &len) in sizes.iter().enumerate() {
                let lsn = i as u64 + 1;
                wal.append(1, FrameFlags::default(), payload(lsn, len)).await.unwrap();
            }
            wal.close().await.unwrap();

            let (_, path) = segments(d.path()).pop().unwrap();
            let len = fs::metadata(&path).unwrap().len();
            let at = cut.index(len as usize) as u64;
            let f = OpenOptions::new().write(true).open(&path).unwrap();
            if zero_rest {
                f.write_all_at(&vec![0u8; (len - at) as usize], at).unwrap();
            } else {
                f.write_all_at(&[flip | 1], at).unwrap();
            }
            drop(f);

            let (wal, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
            let n = rec.frames.len();
            prop_assert!(n <= sizes.len());
            for (i, fr) in rec.frames.iter().enumerate() {
                prop_assert_eq!(fr.header.lsn, i as u64 + 1);
                prop_assert_eq!(&fr.payload, &payload(i as u64 + 1, sizes[i]));
            }
            let next = n as u64 + 1;
            prop_assert_eq!(rec.next_lsn, next);
            prop_assert_eq!(
                wal.append(1, FrameFlags::default(), payload(next, 77)).await.unwrap(),
                next
            );
            wal.close().await.unwrap();

            let (_, rec) = Wal::open(d.path(), cfg(), 0).await.unwrap();
            prop_assert_eq!(rec.frames.len(), n + 1);
            prop_assert_eq!(&rec.frames[n].payload, &payload(next, 77));
            Ok(())
        })?;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tail_reader_follows_a_live_journal_across_segments() {
    let d = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(d.path(), cfg(), 0).await.unwrap();
    // Mixed sizes so frames share blocks, pad to blocks, and rotate segments.
    for lsn in 1..=60u64 {
        let len = if lsn % 7 == 0 { 3000 } else { 200 };
        assert_eq!(
            wal.append(1, FrameFlags::default(), payload(lsn, len))
                .await
                .unwrap(),
            lsn
        );
    }
    assert!(wal.stats().rotations >= 2);
    let len_of = |lsn: u64| if lsn % 7 == 0 { 3000 } else { 200 };

    // From the start, in small batches, up to the durable end.
    let mut r = wal.reader(1);
    let mut got = vec![];
    loop {
        let batch = r.read(wal.durable_position().lsn, 2000).unwrap();
        if batch.is_empty() {
            break;
        }
        got.extend(batch);
    }
    assert_eq!(lsns(&got), (1..=60).collect::<Vec<_>>());
    for f in &got {
        assert_eq!(f.payload, payload(f.header.lsn, len_of(f.header.lsn)));
    }
    assert_eq!(r.next_lsn(), 61);

    // From the middle of a segment; then the journal grows and the reader follows.
    let mut r = wal.reader(33);
    assert_eq!(
        lsns(&r.read(40, usize::MAX).unwrap()),
        (33..=40).collect::<Vec<_>>()
    );
    for lsn in 61..=80u64 {
        wal.append(1, FrameFlags::default(), payload(lsn, 200))
            .await
            .unwrap();
    }
    assert_eq!(
        lsns(&r.read(wal.durable_position().lsn, usize::MAX).unwrap()),
        (41..=80).collect::<Vec<_>>()
    );
    assert!(r.read(80, usize::MAX).unwrap().is_empty());

    // Reclaimed frames can no longer be read.
    let reclaimed = wal.truncate(50).await.unwrap();
    assert!(reclaimed > 1);
    assert!(matches!(
        wal.reader(1).read(80, usize::MAX),
        Err(WalError::MissingLsn { .. })
    ));
    assert_eq!(
        lsns(&wal.reader(reclaimed + 1).read(80, usize::MAX).unwrap())[0],
        reclaimed + 1
    );
    wal.close().await.unwrap();
}

#[tokio::test]
async fn sink_open_keeps_a_truncated_log() {
    let d = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open_sink(d.path(), cfg()).await.unwrap();
    for lsn in 1..=40u64 {
        wal.append_raw(2, lsn, encoded(2, lsn, "x")).await.unwrap();
    }
    let reclaimed = wal.truncate(30).await.unwrap();
    assert!(reclaimed > 0);
    wal.close().await.unwrap();

    // A plain open from 0 refuses (frames 1.. are gone); a sink open keeps
    // what is there.
    assert!(Wal::open(d.path(), cfg(), 0).await.is_err());
    let (wal, rec) = Wal::open_sink(d.path(), cfg()).await.unwrap();
    assert_eq!(rec.last, Position { epoch: 2, lsn: 40 });
    assert_eq!(rec.frames.first().unwrap().header.lsn, reclaimed + 1);
    assert_eq!(wal.durable_position(), Position { epoch: 2, lsn: 40 });
    wal.append_raw(2, 41, encoded(2, 41, "y")).await.unwrap();
    wal.close().await.unwrap();

    // An empty directory starts at LSN 1.
    let e = tempfile::tempdir().unwrap();
    let (wal, rec) = Wal::open_sink(e.path(), cfg()).await.unwrap();
    assert_eq!(rec.next_lsn, 1);
    wal.close().await.unwrap();
}

#[tokio::test]
async fn sync_delay_slows_every_flush() {
    let d = tempfile::tempdir().unwrap();
    let c = cfg();
    let (wal, _) = Wal::open(d.path(), c.clone(), 0).await.unwrap();
    c.sync_delay.set(Duration::from_millis(50));
    let t = std::time::Instant::now();
    append_n(&wal, 1, 1..=3, 10).await;
    assert!(t.elapsed() >= Duration::from_millis(150));
    c.sync_delay.set(Duration::ZERO);
    let t = std::time::Instant::now();
    append_n(&wal, 1, 4..=6, 10).await;
    assert!(t.elapsed() < Duration::from_millis(150));
    wal.close().await.unwrap();
}
