//! Ring-buffer segment files (spec §10.1).
//!
//! * `wal_<start_lsn:020>.seg` – a live segment whose first frame has LSN `start_lsn`.
//! * `spare_<n:020>.seg` – a full-size segment ready to be renamed into service: either
//!   freshly pre-zeroed, or recycled after `TRUNCATE`. Recycled spares keep their stale
//!   frames; recovery ignores them because their LSNs are below the segment's start.
//! * `*.tmp` – a spare being pre-zeroed; removed on startup.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

pub fn segment_file_name(start_lsn: u64) -> String {
    format!("wal_{start_lsn:020}.seg")
}

pub fn parse_segment_file_name(name: &str) -> Option<u64> {
    name.strip_prefix("wal_")?
        .strip_suffix(".seg")?
        .parse()
        .ok()
}

pub(crate) fn spare_file_name(n: u64) -> String {
    format!("spare_{n:020}.seg")
}

pub(crate) fn parse_spare_file_name(name: &str) -> Option<u64> {
    name.strip_prefix("spare_")?
        .strip_suffix(".seg")?
        .parse()
        .ok()
}

/// What is in a WAL directory, sorted.
#[derive(Debug, Default)]
pub(crate) struct DirListing {
    /// `(start_lsn, path)`, ascending.
    pub segments: Vec<(u64, PathBuf)>,
    /// `(n, path)`, ascending.
    pub spares: Vec<(u64, PathBuf)>,
}

pub(crate) fn list_dir(dir: &Path) -> io::Result<DirListing> {
    let mut out = DirListing::default();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let path = entry.path();
        if let Some(lsn) = parse_segment_file_name(name) {
            out.segments.push((lsn, path));
        } else if let Some(n) = parse_spare_file_name(name) {
            out.spares.push((n, path));
        } else if name.ends_with(".tmp") {
            fs::remove_file(&path)?;
        }
    }
    out.segments.sort();
    out.spares.sort();
    Ok(out)
}

/// Makes renames, creations and deletions in `dir` durable.
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Creates a full-size segment at `path` by writing zeros, so later writes do not
/// allocate blocks or update extent metadata on the hot path.
pub(crate) fn create_prezeroed(dir: &Path, path: &Path, len: u64) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut f = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp)?;
    let chunk = vec![0u8; 1 << 20];
    let mut left = len;
    while left > 0 {
        let n = left.min(chunk.len() as u64) as usize;
        f.write_all(&chunk[..n])?;
        left -= n as u64;
    }
    f.sync_all()?;
    drop(f);
    fs::rename(&tmp, path)?;
    sync_dir(dir)
}

/// Creates a full-size segment at `path` without writing it (sparse). Used when no
/// pre-zeroed spare is ready; correct, but the first writes allocate blocks.
pub(crate) fn create_sparse(dir: &Path, path: &Path, len: u64) -> io::Result<()> {
    let f = OpenOptions::new().write(true).create_new(true).open(path)?;
    f.set_len(len)?;
    f.sync_all()?;
    sync_dir(dir)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_sorts() {
        let a = segment_file_name(9);
        let b = segment_file_name(10);
        assert_eq!(a, "wal_00000000000000000009.seg");
        assert!(a < b);
        assert_eq!(parse_segment_file_name(&b), Some(10));
        assert_eq!(parse_spare_file_name(&spare_file_name(3)), Some(3));
        assert_eq!(parse_segment_file_name(&spare_file_name(3)), None);
    }

    #[test]
    fn listing_skips_and_cleans() {
        let d = tempfile::tempdir().unwrap();
        create_sparse(d.path(), &d.path().join(segment_file_name(10)), 4096).unwrap();
        create_sparse(d.path(), &d.path().join(segment_file_name(2)), 4096).unwrap();
        create_prezeroed(d.path(), &d.path().join(spare_file_name(1)), 8192).unwrap();
        fs::write(d.path().join("spare_x.tmp"), b"junk").unwrap();
        fs::write(d.path().join("README"), b"other").unwrap();
        let l = list_dir(d.path()).unwrap();
        assert_eq!(
            l.segments.iter().map(|s| s.0).collect::<Vec<_>>(),
            vec![2, 10]
        );
        assert_eq!(l.spares.len(), 1);
        assert_eq!(fs::metadata(&l.spares[0].1).unwrap().len(), 8192);
        assert!(!d.path().join("spare_x.tmp").exists());
        assert!(d.path().join("README").exists());
    }
}
