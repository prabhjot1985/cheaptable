//! Startup scan of a WAL directory (spec §10.1 recovery rule, FR-2.3).
//!
//! Segments are read in LSN order. Within a segment, frames are accepted while they
//! decode (both CRCs), carry exactly the next LSN, and do not lower the epoch. The first
//! frame that fails any check ends the log:
//!
//! * the rest of that segment is zeroed if it holds anything but zeros, so a torn
//!   batch can never be stitched onto frames written after restart;
//! * later segments are deleted. A batch is acknowledged only after every segment it
//!   touched is `fdatasync`ed, and the next batch starts only after that, so nothing
//!   past the first bad frame was ever acknowledged.
//!
//! A segment that ends early but is followed by a segment starting at the expected LSN
//! is a sealed segment with unused space at its end: a frame did not fit and the
//! journal rotated.

use std::fs::{self, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use crate::frame::{self, Frame};
use crate::io::align_up;
use crate::journal::{Lsn, Position, WalError};
use crate::segment::{list_dir, sync_dir};

#[derive(Debug)]
pub(crate) struct LiveSegment {
    pub start_lsn: Lsn,
    pub path: PathBuf,
    /// Byte offset just past the last valid frame.
    pub end: u64,
}

#[derive(Debug)]
pub(crate) struct Scan {
    /// Every valid frame, in LSN order (the caller filters by `flushed_lsn`).
    pub frames: Vec<Frame>,
    /// Segments that survived, ascending; the last one is the active segment.
    pub segments: Vec<LiveSegment>,
    /// LSN the next frame must carry, if any segment survived.
    pub next_lsn: Option<Lsn>,
    /// Last valid frame.
    pub last: Option<Position>,
    /// A frame was cut short or failed its checksum at the end of the log.
    pub torn_tail: bool,
    /// Spare segment files, ascending.
    pub spares: Vec<(u64, PathBuf)>,
}

pub(crate) fn scan_dir(dir: &Path) -> Result<Scan, WalError> {
    let listing = list_dir(dir)?;
    let mut scan = Scan {
        frames: Vec::new(),
        segments: Vec::new(),
        next_lsn: None,
        last: None,
        torn_tail: false,
        spares: listing.spares,
    };
    let mut removed = false;
    // Segment length if the active segment's unused tail is dirty and must be zeroed.
    let mut dirty_tail: Option<u64> = None;
    for (start, path) in listing.segments {
        if scan.next_lsn.is_some_and(|n| n != start) {
            // Gap: the previous segment was cut short, so this one is unacknowledged.
            fs::remove_file(&path)?;
            removed = true;
            continue;
        }
        let buf = fs::read(&path)?;
        let min_epoch = scan.last.map_or(0, |p| p.epoch);
        let (frames, end) = scan_segment(&buf, start, min_epoch);
        let next = start + frames.len() as u64;
        if let Some(f) = frames.last() {
            scan.last = Some(Position {
                epoch: f.header.epoch,
                lsn: f.header.lsn,
            });
        }
        scan.frames.extend(frames);
        scan.next_lsn = Some(next);
        // A torn batch starts either right after the last frame or, if that frame's
        // batch was padded, at the next block.
        let after_pad = align_up(end).min(buf.len());
        scan.torn_tail = is_torn(&buf[end..], next) || is_torn(&buf[after_pad..], next);
        dirty_tail = (!buf[end..].iter().all(|&b| b == 0)).then_some(buf.len() as u64);
        scan.segments.push(LiveSegment {
            start_lsn: start,
            path,
            end: end as u64,
        });
    }
    // Only the active (last) segment receives new writes; clean its unused tail.
    if let (Some(seg), Some(len)) = (scan.segments.last(), dirty_tail) {
        zero_range(&seg.path, seg.end, len)?;
    }
    if removed {
        sync_dir(dir)?;
    }
    Ok(scan)
}

/// Accepts frames from the front of `buf` while they are valid, gapless from
/// `start_lsn`, and have epoch `>= min_epoch`, skipping the zero padding that ends each
/// flush. Returns them and the offset just past the last one.
fn scan_segment(buf: &[u8], start_lsn: Lsn, min_epoch: u64) -> (Vec<Frame>, usize) {
    let mut frames = Vec::new();
    let mut off = 0;
    let mut end = 0;
    let mut lsn = start_lsn;
    let mut epoch = min_epoch;
    loop {
        if let Ok((f, n)) = Frame::decode(&buf[off..]) {
            if f.header.lsn == lsn && f.header.epoch >= epoch {
                epoch = f.header.epoch;
                lsn += 1;
                off += n;
                end = off;
                frames.push(f);
                continue;
            }
        }
        // Flush padding: zeros up to the next block, where the next flush began.
        let next_block = align_up(off).min(buf.len());
        if next_block > off && buf[off..next_block].iter().all(|&b| b == 0) {
            off = next_block;
            continue;
        }
        break;
    }
    (frames, end)
}

/// What follows the valid prefix is a torn write (as opposed to zeros, or stale frames
/// from a recycled segment, whose LSNs are all below `next_lsn`).
fn is_torn(rest: &[u8], next_lsn: Lsn) -> bool {
    if !frame::starts_with_magic(rest) {
        return false;
    }
    match Frame::decode(rest) {
        Ok((f, _)) => f.header.lsn >= next_lsn,
        Err(_) => true,
    }
}

fn zero_range(path: &Path, from: u64, to: u64) -> io::Result<()> {
    let f = OpenOptions::new().write(true).open(path)?;
    let chunk = vec![0u8; 1 << 20];
    let mut off = from;
    while off < to {
        let n = (to - off).min(chunk.len() as u64) as usize;
        f.write_all_at(&chunk[..n], off)?;
        off += n as u64;
    }
    f.sync_data()
}
