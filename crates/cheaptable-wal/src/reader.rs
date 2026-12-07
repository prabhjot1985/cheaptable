//! Reads frames of a live journal back from disk, by LSN (spec §10.3).
//!
//! A Primary streams frames to a backup from memory while the backup keeps up;
//! a backup that fell behind (reconnected, newly assigned, reset) is fed from
//! the segments on disk with a [`TailReader`], concurrently with the writer.
//!
//! Only frames up to the journal's durable position are read: those blocks are
//! written and synced, and the writer never touches them again (it starts each
//! flush on the block after the previous one). Within a segment the reader
//! accepts frames while they carry consecutive LSNs from the segment's start;
//! zero padding up to the next block is skipped, and anything else (stale
//! frames of a recycled segment) ends the segment. If `TRUNCATE` reclaimed the
//! segment holding the next LSN, the read fails with [`WalError::MissingLsn`]:
//! the caller resets the backup to what is in S3.

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use crate::frame::{Frame, HEADER_LEN, TRAILER_LEN, starts_with_magic};
use crate::io::align_up;
use crate::journal::{Lsn, WalError};
use crate::segment::{list_dir, segment_file_name};

struct OpenSegment {
    file: File,
    len: u64,
    /// Offset of the next frame to look at.
    off: u64,
    /// LSN the frame at `off` must carry.
    cur: Lsn,
}

/// Sequential reader over a journal directory, starting at an LSN.
pub struct TailReader {
    dir: PathBuf,
    seg: Option<OpenSegment>,
    next: Lsn,
}

impl TailReader {
    /// A reader whose first frame will be `from_lsn`.
    pub fn new(dir: impl Into<PathBuf>, from_lsn: Lsn) -> Self {
        Self {
            dir: dir.into(),
            seg: None,
            next: from_lsn.max(1),
        }
    }

    /// LSN of the next frame [`Self::read`] returns.
    pub fn next_lsn(&self) -> Lsn {
        self.next
    }

    /// Reads frames with LSNs in `[next_lsn, upto]`, stopping once they total
    /// `max_bytes` (at least one frame is returned if any is available).
    /// `upto` must not exceed the journal's durable LSN. Blocking I/O.
    pub fn read(&mut self, upto: Lsn, max_bytes: usize) -> Result<Vec<Frame>, WalError> {
        let mut out = Vec::new();
        let mut bytes = 0;
        while self.next <= upto && (out.is_empty() || bytes < max_bytes) {
            if self.seg.is_none() {
                self.seg = Some(open_segment(&self.dir, self.next)?);
            }
            let seg = self.seg.as_mut().expect("segment open");
            match read_frame_at(&seg.file, seg.off, seg.len)? {
                Some((f, n)) if f.header.lsn == seg.cur => {
                    seg.off += n as u64;
                    seg.cur += 1;
                    if f.header.lsn >= self.next {
                        self.next = f.header.lsn + 1;
                        bytes += n;
                        out.push(f);
                    }
                }
                _ => {
                    // Flush padding: zeros up to the next block.
                    let block = align_up(seg.off as usize) as u64;
                    if block > seg.off && block <= seg.len && is_zero(&seg.file, seg.off, block)? {
                        seg.off = block;
                        continue;
                    }
                    // End of this segment's frames: the log continues in the
                    // segment that starts at the next LSN, once it exists.
                    let cur = seg.cur;
                    let path = self.dir.join(segment_file_name(cur));
                    match File::open(&path) {
                        Ok(file) => {
                            let len = file.metadata()?.len();
                            self.seg = Some(OpenSegment {
                                file,
                                len,
                                off: 0,
                                cur,
                            });
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            // Frame `cur` is durable, so its segment existed:
                            // it was reclaimed under us.
                            if cur <= upto {
                                return Err(WalError::MissingLsn {
                                    flushed: self.next - 1,
                                    first_available: cur,
                                });
                            }
                            break;
                        }
                        Err(e) => return Err(e.into()),
                    }
                }
            }
        }
        Ok(out)
    }
}

/// Opens the segment that holds `lsn`: the one with the highest start `<= lsn`.
fn open_segment(dir: &Path, lsn: Lsn) -> Result<OpenSegment, WalError> {
    let listing = list_dir(dir)?;
    let Some((start, path)) = listing
        .segments
        .iter()
        .rev()
        .find(|(start, _)| *start <= lsn)
        .cloned()
    else {
        return Err(WalError::MissingLsn {
            flushed: lsn.saturating_sub(1),
            first_available: listing.segments.first().map_or(0, |s| s.0),
        });
    };
    let file = File::open(&path)?;
    let len = file.metadata()?.len();
    Ok(OpenSegment {
        file,
        len,
        off: 0,
        cur: start,
    })
}

/// The frame at `off`, if a whole valid one starts there.
fn read_frame_at(file: &File, off: u64, len: u64) -> Result<Option<(Frame, usize)>, WalError> {
    if off + (HEADER_LEN + TRAILER_LEN) as u64 > len {
        return Ok(None);
    }
    let mut header = [0u8; HEADER_LEN];
    file.read_exact_at(&mut header, off)?;
    if !starts_with_magic(&header) {
        return Ok(None);
    }
    let payload_len = u32::from_le_bytes(header[32..36].try_into().expect("4 bytes")) as u64;
    let total = HEADER_LEN as u64 + payload_len + TRAILER_LEN as u64;
    if off + total > len {
        return Ok(None);
    }
    let mut buf = vec![0u8; total as usize];
    file.read_exact_at(&mut buf, off)?;
    match Frame::decode(&buf) {
        Ok(f) => Ok(Some(f)),
        Err(_) => Ok(None),
    }
}

fn is_zero(file: &File, from: u64, to: u64) -> Result<bool, WalError> {
    let mut buf = vec![0u8; (to - from) as usize];
    file.read_exact_at(&mut buf, from)?;
    Ok(buf.iter().all(|&b| b == 0))
}
