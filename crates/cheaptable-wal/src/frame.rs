//! CTWL frame format (spec §10.1).
//!
//! ```text
//! | Magic 4B | Version 2B | Flags 2B | Epoch 8B | LSN 8B | TimestampMs 8B | Len 4B | HeaderCRC 4B |
//! | payload (Len bytes) | PayloadCRC32C 4B |
//! ```
//! All integers little-endian. `HeaderCRC` covers the first 36 bytes.

use bytes::{BufMut, Bytes, BytesMut};

use crate::journal::WalError;

pub const MAGIC: u32 = 0x4354_574C; // "CTWL"
pub const VERSION: u16 = 1;
pub const HEADER_LEN: usize = 40;
pub const TRAILER_LEN: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FrameFlags(pub u16);

impl FrameFlags {
    pub const EGT_ATOMIC_BATCH: u16 = 1 << 0;
    pub const COMPRESSED_LZ4: u16 = 1 << 1;
    pub const CHECKPOINT_MARKER: u16 = 1 << 2;

    pub fn contains(self, bit: u16) -> bool {
        self.0 & bit != 0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub flags: FrameFlags,
    pub epoch: u64,
    pub lsn: u64,
    pub timestamp_ms: u64,
    pub len: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub header: FrameHeader,
    pub payload: Bytes,
}

impl Frame {
    pub fn new(flags: FrameFlags, epoch: u64, lsn: u64, timestamp_ms: u64, payload: Bytes) -> Self {
        let len = payload.len() as u32;
        Self {
            header: FrameHeader {
                flags,
                epoch,
                lsn,
                timestamp_ms,
                len,
            },
            payload,
        }
    }

    pub fn encoded_len(&self) -> usize {
        HEADER_LEN + self.payload.len() + TRAILER_LEN
    }

    pub fn encode(&self, out: &mut BytesMut) {
        let start = out.len();
        out.put_u32_le(MAGIC);
        out.put_u16_le(VERSION);
        out.put_u16_le(self.header.flags.0);
        out.put_u64_le(self.header.epoch);
        out.put_u64_le(self.header.lsn);
        out.put_u64_le(self.header.timestamp_ms);
        out.put_u32_le(self.header.len);
        let hcrc = crc32c::crc32c(&out[start..start + HEADER_LEN - 4]);
        out.put_u32_le(hcrc);
        out.put_slice(&self.payload);
        out.put_u32_le(crc32c::crc32c(&self.payload));
    }

    /// Decodes one frame from the front of `buf`, returning it and bytes consumed.
    pub fn decode(buf: &[u8]) -> Result<(Frame, usize), WalError> {
        if buf.len() < HEADER_LEN {
            return Err(WalError::Torn);
        }
        let u16_at = |o: usize| u16::from_le_bytes(buf[o..o + 2].try_into().unwrap());
        let u32_at = |o: usize| u32::from_le_bytes(buf[o..o + 4].try_into().unwrap());
        let u64_at = |o: usize| u64::from_le_bytes(buf[o..o + 8].try_into().unwrap());

        if u32_at(0) != MAGIC {
            return Err(WalError::Torn);
        }
        if u32_at(36) != crc32c::crc32c(&buf[..36]) {
            return Err(WalError::Checksum);
        }
        let version = u16_at(4);
        if version != VERSION {
            return Err(WalError::UnsupportedVersion(version));
        }
        let header = FrameHeader {
            flags: FrameFlags(u16_at(6)),
            epoch: u64_at(8),
            lsn: u64_at(16),
            timestamp_ms: u64_at(24),
            len: u32_at(32),
        };
        let total = HEADER_LEN + header.len as usize + TRAILER_LEN;
        if buf.len() < total {
            return Err(WalError::Torn);
        }
        let payload = &buf[HEADER_LEN..HEADER_LEN + header.len as usize];
        if u32_at(total - 4) != crc32c::crc32c(payload) {
            return Err(WalError::Checksum);
        }
        Ok((
            Frame {
                header,
                payload: Bytes::copy_from_slice(payload),
            },
            total,
        ))
    }
}

/// Scans frames from `buf`, stopping at the first torn/corrupt frame.
/// Returns valid frames and the byte offset at which to truncate (spec §10.1 recovery rule).
pub fn scan_valid_prefix(buf: &[u8]) -> (Vec<Frame>, usize) {
    let mut frames = Vec::new();
    let mut off = 0;
    while off < buf.len() {
        match Frame::decode(&buf[off..]) {
            Ok((f, n)) => {
                frames.push(f);
                off += n;
            }
            Err(_) => break,
        }
    }
    (frames, off)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(lsn: u64) -> Frame {
        Frame::new(
            FrameFlags(FrameFlags::EGT_ATOMIC_BATCH),
            3,
            lsn,
            1_700_000_000_000,
            Bytes::from_static(b"payload"),
        )
    }

    #[test]
    fn roundtrip() {
        let f = sample(1);
        let mut buf = BytesMut::new();
        f.encode(&mut buf);
        assert_eq!(buf.len(), f.encoded_len());
        let (d, n) = Frame::decode(&buf).unwrap();
        assert_eq!(d, f);
        assert_eq!(n, buf.len());
    }

    #[test]
    fn torn_tail_is_truncated() {
        let mut buf = BytesMut::new();
        sample(1).encode(&mut buf);
        sample(2).encode(&mut buf);
        let good = buf.len();
        sample(3).encode(&mut buf);
        buf.truncate(buf.len() - 3); // tear the last frame
        let (frames, off) = scan_valid_prefix(&buf);
        assert_eq!(frames.len(), 2);
        assert_eq!(off, good);
    }

    #[test]
    fn corrupt_payload_detected() {
        let mut buf = BytesMut::new();
        sample(1).encode(&mut buf);
        buf[HEADER_LEN] ^= 0xFF;
        assert!(matches!(Frame::decode(&buf), Err(WalError::Checksum)));
    }
}
