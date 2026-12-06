//! Segment I/O backends.
//!
//! Every write is a whole number of 4 KiB blocks at a 4 KiB-aligned offset, from a
//! 4 KiB-aligned buffer, so the same write stream works with `O_DIRECT`. The journal
//! rewrites the partially filled last block of a segment on the next batch (see
//! [`crate::journal`]).
//!
//! * [`StdIo`] – `pwrite` + `fdatasync` (`F_FULLFSYNC` on macOS). Portable; used for
//!   development and as the fallback when `io_uring` is unavailable.
//! * `UringIo` (Linux) – `IORING_OP_WRITE` linked to `IORING_OP_FSYNC(DATASYNC)`, one
//!   submission per flush, on files opened with `O_DIRECT`.

use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;
use std::ptr::NonNull;

/// Alignment for `O_DIRECT` buffers, offsets and lengths.
pub const BLOCK: usize = 4096;

pub(crate) fn align_down(v: u64) -> u64 {
    v & !(BLOCK as u64 - 1)
}

pub(crate) fn align_up(v: usize) -> usize {
    (v + BLOCK - 1) & !(BLOCK - 1)
}

/// How the journal talks to the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IoMode {
    /// `io_uring` + `O_DIRECT` on Linux when the kernel allows it, else [`IoMode::Std`].
    #[default]
    Auto,
    /// Portable `pwrite` + `fdatasync` through the page cache.
    Std,
    /// `io_uring` + `O_DIRECT`; opening the journal fails if unavailable (Linux only).
    Uring,
}

/// A segment file held open for writing.
pub(crate) struct SegmentFile {
    pub file: File,
}

pub(crate) trait IoBackend: Send {
    fn name(&self) -> &'static str;
    fn open(&self, path: &Path) -> io::Result<SegmentFile>;
    /// Writes `buf` (block-aligned length) at `offset` (block-aligned), then makes it
    /// durable with `fdatasync`. Returns only once both have completed.
    fn write_sync(&mut self, seg: &SegmentFile, offset: u64, buf: &[u8]) -> io::Result<()>;
}

pub(crate) fn backend(mode: IoMode) -> io::Result<Box<dyn IoBackend>> {
    match mode {
        IoMode::Std => Ok(Box::new(StdIo)),
        #[cfg(target_os = "linux")]
        IoMode::Uring => Ok(Box::new(uring::UringIo::new()?)),
        #[cfg(not(target_os = "linux"))]
        IoMode::Uring => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "io_uring is only available on Linux",
        )),
        #[cfg(target_os = "linux")]
        IoMode::Auto => match uring::UringIo::new() {
            Ok(u) => Ok(Box::new(u)),
            Err(e) => {
                tracing::warn!(error = %e, "io_uring unavailable; using pwrite/fdatasync");
                Ok(Box::new(StdIo))
            }
        },
        #[cfg(not(target_os = "linux"))]
        IoMode::Auto => Ok(Box::new(StdIo)),
    }
}

pub(crate) fn open_rw(path: &Path) -> io::Result<File> {
    OpenOptions::new().read(true).write(true).open(path)
}

pub(crate) struct StdIo;

impl IoBackend for StdIo {
    fn name(&self) -> &'static str {
        "std"
    }

    fn open(&self, path: &Path) -> io::Result<SegmentFile> {
        Ok(SegmentFile {
            file: open_rw(path)?,
        })
    }

    fn write_sync(&mut self, seg: &SegmentFile, offset: u64, buf: &[u8]) -> io::Result<()> {
        use std::os::unix::fs::FileExt;
        seg.file.write_all_at(buf, offset)?;
        seg.file.sync_data()
    }
}

#[cfg(target_os = "linux")]
mod uring {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::OpenOptionsExt;

    use io_uring::{IoUring, opcode, squeue, types};

    use super::*;

    const WRITE: u64 = 1;
    const FSYNC: u64 = 2;

    pub(crate) struct UringIo {
        ring: IoUring,
    }

    impl UringIo {
        pub(crate) fn new() -> io::Result<Self> {
            Ok(Self {
                ring: IoUring::new(8)?,
            })
        }

        fn submit_wait(&mut self, want: usize) -> io::Result<()> {
            loop {
                match self.ring.submit_and_wait(want) {
                    Ok(_) => return Ok(()),
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
        }

        /// Collects `n` completions as `(user_data, result)`.
        fn reap(&mut self, n: usize) -> io::Result<Vec<(u64, i32)>> {
            let mut out = Vec::with_capacity(n);
            while out.len() < n {
                self.submit_wait(n - out.len())?;
                out.extend(self.ring.completion().map(|c| (c.user_data(), c.result())));
            }
            Ok(out)
        }

        fn push(&mut self, e: squeue::Entry) -> io::Result<()> {
            // SAFETY: the buffers referenced by `e` outlive the submission: every caller
            // reaps all of its completions before returning.
            unsafe { self.ring.submission().push(&e) }
                .map_err(|_| io::Error::other("io_uring submission queue full"))
        }

        fn fsync(&mut self, fd: types::Fd) -> io::Result<()> {
            self.push(
                opcode::Fsync::new(fd)
                    .flags(types::FsyncFlags::DATASYNC)
                    .build()
                    .user_data(FSYNC),
            )?;
            let (_, res) = self.reap(1)?[0];
            check(res).map(|_| ())
        }
    }

    fn check(res: i32) -> io::Result<usize> {
        if res < 0 {
            Err(io::Error::from_raw_os_error(-res))
        } else {
            Ok(res as usize)
        }
    }

    impl IoBackend for UringIo {
        fn name(&self) -> &'static str {
            "io_uring"
        }

        fn open(&self, path: &Path) -> io::Result<SegmentFile> {
            let direct = OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(libc::O_DIRECT)
                .open(path);
            let file = match direct {
                Ok(f) => f,
                // tmpfs and some overlay filesystems reject O_DIRECT.
                Err(e) if e.raw_os_error() == Some(libc::EINVAL) => {
                    tracing::warn!(path = %path.display(), "O_DIRECT rejected; using page cache");
                    open_rw(path)?
                }
                Err(e) => return Err(e),
            };
            Ok(SegmentFile { file })
        }

        fn write_sync(&mut self, seg: &SegmentFile, offset: u64, buf: &[u8]) -> io::Result<()> {
            let fd = types::Fd(seg.file.as_raw_fd());
            // Fast path: WRITE linked to FSYNC, one submit, two completions.
            self.push(
                opcode::Write::new(fd, buf.as_ptr(), buf.len() as u32)
                    .offset(offset)
                    .build()
                    .flags(squeue::Flags::IO_LINK)
                    .user_data(WRITE),
            )?;
            self.push(
                opcode::Fsync::new(fd)
                    .flags(types::FsyncFlags::DATASYNC)
                    .build()
                    .user_data(FSYNC),
            )?;
            let mut written = 0;
            let mut synced = false;
            for (tag, res) in self.reap(2)? {
                match tag {
                    WRITE => written = check(res)?,
                    // A short write breaks the link and cancels the fsync; handled below.
                    _ if res == -libc::ECANCELED => {}
                    _ => synced = check(res).map(|_| true)?,
                }
            }
            if synced && written == buf.len() {
                return Ok(());
            }
            // Slow path: finish a short write, then fsync.
            while written < buf.len() {
                let rest = &buf[written..];
                self.push(
                    opcode::Write::new(fd, rest.as_ptr(), rest.len() as u32)
                        .offset(offset + written as u64)
                        .build()
                        .user_data(WRITE),
                )?;
                let (_, res) = self.reap(1)?[0];
                match check(res)? {
                    0 => return Err(io::ErrorKind::WriteZero.into()),
                    n => written += n,
                }
            }
            self.fsync(fd)
        }
    }
}

/// A growable, zero-initialised buffer aligned to [`BLOCK`].
pub(crate) struct AlignedBuf {
    ptr: NonNull<u8>,
    len: usize,
    cap: usize,
}

// SAFETY: AlignedBuf uniquely owns its allocation, like Vec<u8>.
unsafe impl Send for AlignedBuf {}

impl AlignedBuf {
    pub fn with_capacity(cap: usize) -> Self {
        let cap = align_up(cap.max(BLOCK));
        Self {
            ptr: Self::alloc(cap),
            len: 0,
            cap,
        }
    }

    fn alloc(cap: usize) -> NonNull<u8> {
        let layout = Layout::from_size_align(cap, BLOCK).expect("valid layout");
        // SAFETY: layout has non-zero size.
        NonNull::new(unsafe { alloc_zeroed(layout) })
            .unwrap_or_else(|| std::alloc::handle_alloc_error(layout))
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.len
    }

    #[cfg(test)]
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: the first `len` bytes are initialised (allocation is zeroed).
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    fn reserve(&mut self, additional: usize) {
        let need = self.len + additional;
        if need <= self.cap {
            return;
        }
        let cap = align_up(need.max(self.cap * 2));
        let ptr = Self::alloc(cap);
        // SAFETY: both allocations hold at least `len` bytes and do not overlap.
        unsafe {
            std::ptr::copy_nonoverlapping(self.ptr.as_ptr(), ptr.as_ptr(), self.len);
            dealloc(
                self.ptr.as_ptr(),
                Layout::from_size_align_unchecked(self.cap, BLOCK),
            );
        }
        self.ptr = ptr;
        self.cap = cap;
    }

    pub fn extend_from_slice(&mut self, s: &[u8]) {
        self.reserve(s.len());
        // SAFETY: reserve guarantees room for `s.len()` more bytes.
        unsafe {
            std::ptr::copy_nonoverlapping(s.as_ptr(), self.ptr.as_ptr().add(self.len), s.len())
        };
        self.len += s.len();
    }

    /// The contents zero-padded to a whole number of blocks (padding is not kept).
    pub fn padded(&mut self) -> &[u8] {
        let padded = align_up(self.len);
        self.reserve(padded - self.len);
        // SAFETY: `padded <= cap`; bytes past `len` may hold stale data, so zero them.
        unsafe {
            std::ptr::write_bytes(self.ptr.as_ptr().add(self.len), 0, padded - self.len);
            std::slice::from_raw_parts(self.ptr.as_ptr(), padded)
        }
    }

    /// Drops the first `n` bytes, moving the rest to the front.
    pub fn consume_front(&mut self, n: usize) {
        assert!(n <= self.len);
        // SAFETY: source and destination lie within the initialised prefix.
        unsafe { std::ptr::copy(self.ptr.as_ptr().add(n), self.ptr.as_ptr(), self.len - n) };
        self.len -= n;
    }

    pub fn clear(&mut self) {
        self.len = 0;
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        // SAFETY: allocated in `alloc` with this exact layout.
        unsafe {
            dealloc(
                self.ptr.as_ptr(),
                Layout::from_size_align_unchecked(self.cap, BLOCK),
            )
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligned_buf_grows_pads_and_consumes() {
        let mut b = AlignedBuf::with_capacity(1);
        assert_eq!(b.as_slice().as_ptr() as usize % BLOCK, 0);
        b.extend_from_slice(&[7; 5000]);
        assert_eq!(b.as_slice().as_ptr() as usize % BLOCK, 0);
        let p = b.padded();
        assert_eq!(p.len(), 8192);
        assert!(p[5000..].iter().all(|&x| x == 0));
        b.consume_front(4096);
        assert_eq!(b.len(), 904);
        assert!(b.as_slice().iter().all(|&x| x == 7));
        b.clear();
        b.extend_from_slice(&[1]);
        assert_eq!(b.padded()[1..].iter().filter(|&&x| x != 0).count(), 0);
    }

    /// Writes through io_uring on an `O_DIRECT` file, when the kernel/sandbox allows
    /// io_uring at all, and reads the data back.
    #[cfg(target_os = "linux")]
    #[test]
    fn uring_direct_write_sync() {
        use std::os::fd::AsRawFd;
        let mut io = match uring::UringIo::new() {
            Ok(io) => io,
            Err(e) => return eprintln!("skipping: io_uring unavailable: {e}"),
        };
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("seg");
        std::fs::write(&path, vec![0u8; 3 * BLOCK]).unwrap();
        let seg = io.open(&path).unwrap();
        // SAFETY: plain fcntl query on an open fd.
        let fl = unsafe { libc::fcntl(seg.file.as_raw_fd(), libc::F_GETFL) };
        if fl & libc::O_DIRECT == 0 {
            eprintln!("note: filesystem rejected O_DIRECT; tested buffered io_uring");
        }
        let mut buf = AlignedBuf::with_capacity(BLOCK);
        buf.extend_from_slice(&[0xAB; 5000]);
        io.write_sync(&seg, BLOCK as u64, buf.padded()).unwrap();
        let back = std::fs::read(&path).unwrap();
        assert!(back[..BLOCK].iter().all(|&b| b == 0));
        assert!(back[BLOCK..BLOCK + 5000].iter().all(|&b| b == 0xAB));
        assert!(back[BLOCK + 5000..].iter().all(|&b| b == 0));
    }

    #[test]
    fn alignment_helpers() {
        assert_eq!(align_down(4097), 4096);
        assert_eq!(align_down(4096), 4096);
        assert_eq!(align_up(1), 4096);
        assert_eq!(align_up(0), 0);
    }
}
