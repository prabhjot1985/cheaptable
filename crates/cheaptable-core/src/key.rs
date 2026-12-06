//! Order-preserving SlateDB key codec (spec §10.2).
//!
//! Layout: `[escape(pk)][0x00 0x01][rk]`, where `escape` replaces each `0x00` byte
//! with `0x00 0xFF`.
//!
//! Byte order of encoded keys equals `(PartitionKey, RowKey)` tuple order (UTF-8
//! byte order, the same as Rust `str` ordering), including across partitions:
//! * `0x00` inside a PK is followed by `0xFF`, the terminator by `0x01`, so the
//!   terminator sorts below any continuation of the PK.
//! * Every row of a PartitionKey shares the prefix [`partition_prefix`], and no other
//!   PartitionKey's keys start with it.
//!
//! A `u16` length prefix (`[pk_len][pk][rk]`) was rejected: it groups partitions but
//! orders them by length first (`"b"` would sort before `"aa"`), which breaks
//! cross-partition scans that must return rows in `(PK, RK)` order.

use crate::entity::validate_key;
use crate::{CoreError, Result};

const ESC: u8 = 0x00;
const ESC_NUL: u8 = 0xFF;
const ESC_END: u8 = 0x01;

fn push_escaped(out: &mut Vec<u8>, s: &str) {
    for &b in s.as_bytes() {
        out.push(b);
        if b == ESC {
            out.push(ESC_NUL);
        }
    }
}

pub fn encode_key(pk: &str, rk: &str) -> Result<Vec<u8>> {
    validate_key(pk, "PartitionKey must be 1..=1024 bytes")?;
    validate_key(rk, "RowKey must be 1..=1024 bytes")?;
    let mut out = Vec::with_capacity(pk.len() + 2 + rk.len());
    push_escaped(&mut out, pk);
    out.extend_from_slice(&[ESC, ESC_END]);
    out.extend_from_slice(rk.as_bytes());
    Ok(out)
}

pub fn decode_key(buf: &[u8]) -> Result<(String, &str)> {
    let mut pk = Vec::new();
    let mut i = 0;
    loop {
        match buf.get(i) {
            None => return Err(CoreError::InvalidKey("unterminated PartitionKey")),
            Some(&ESC) => match buf.get(i + 1) {
                Some(&ESC_NUL) => {
                    pk.push(ESC);
                    i += 2;
                }
                Some(&ESC_END) => {
                    i += 2;
                    break;
                }
                _ => return Err(CoreError::InvalidKey("bad escape in PartitionKey")),
            },
            Some(&b) => {
                pk.push(b);
                i += 1;
            }
        }
    }
    let pk = String::from_utf8(pk).map_err(|_| CoreError::InvalidKey("PartitionKey not UTF-8"))?;
    let rk =
        std::str::from_utf8(&buf[i..]).map_err(|_| CoreError::InvalidKey("RowKey not UTF-8"))?;
    Ok((pk, rk))
}

/// Prefix shared by every row of a PartitionKey and by no other PartitionKey.
pub fn partition_prefix(pk: &str) -> Result<Vec<u8>> {
    validate_key(pk, "PartitionKey must be 1..=1024 bytes")?;
    let mut out = Vec::with_capacity(pk.len() + 2);
    push_escaped(&mut out, pk);
    out.extend_from_slice(&[ESC, ESC_END]);
    Ok(out)
}

/// Half-open SlateDB scan range `[start, end)` covering every row of a PartitionKey.
pub fn partition_range(pk: &str) -> Result<(Vec<u8>, Vec<u8>)> {
    let start = partition_prefix(pk)?;
    let mut end = start.clone();
    *end.last_mut().expect("non-empty") = ESC_END + 1;
    Ok((start, end))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn roundtrip() {
        let k = encode_key("tenant_1", "2026-01-01").unwrap();
        let (pk, rk) = decode_key(&k).unwrap();
        assert_eq!((pk.as_str(), rk), ("tenant_1", "2026-01-01"));
    }

    #[test]
    fn rejects_empty_keys() {
        assert!(encode_key("", "rk").is_err());
        assert!(encode_key("pk", "").is_err());
    }

    #[test]
    fn rejects_malformed() {
        assert!(decode_key(b"abc").is_err());
        assert!(decode_key(&[b'a', 0x00]).is_err());
        assert!(decode_key(&[b'a', 0x00, 0x07]).is_err());
    }

    #[test]
    fn partitions_sort_lexicographically_not_by_length() {
        let b = encode_key("b", "1").unwrap();
        let aa = encode_key("aa", "1").unwrap();
        assert!(aa < b);
    }

    #[test]
    fn nul_and_prefix_edge_cases() {
        // ("a", "\u{ff}..") must sort before ("a\0", ..) and ("ab", ..).
        let a = encode_key("a", "\u{7f}").unwrap();
        let a_nul = encode_key("a\0", "x").unwrap();
        let ab = encode_key("ab", "x").unwrap();
        assert!(a < a_nul && a_nul < ab);
        let (pk, rk) = decode_key(&a_nul).unwrap();
        assert_eq!((pk.as_str(), rk), ("a\0", "x"));
    }

    fn key_str() -> impl Strategy<Value = String> {
        // Bias toward NULs, short strings and shared prefixes.
        prop_oneof!["[a\u{0}b]{1,4}", "\\PC{1,16}",]
    }

    proptest! {
        #[test]
        fn key_roundtrip(pk in key_str(), rk in key_str()) {
            let k = encode_key(&pk, &rk).unwrap();
            let (dpk, drk) = decode_key(&k).unwrap();
            prop_assert_eq!((dpk.as_str(), drk), (pk.as_str(), rk.as_str()));
        }

        #[test]
        fn byte_order_equals_tuple_order(
            pk1 in key_str(), rk1 in key_str(), pk2 in key_str(), rk2 in key_str()
        ) {
            let k1 = encode_key(&pk1, &rk1).unwrap();
            let k2 = encode_key(&pk2, &rk2).unwrap();
            prop_assert_eq!((&pk1, &rk1).cmp(&(&pk2, &rk2)), k1.cmp(&k2));
        }

        #[test]
        fn partition_range_is_exact(pk in key_str(), other in key_str(), rk in key_str()) {
            let (start, end) = partition_range(&pk).unwrap();
            let k = encode_key(&other, &rk).unwrap();
            let inside = start <= k && k < end;
            prop_assert_eq!(inside, other == pk);
            prop_assert_eq!(k.starts_with(&partition_prefix(&pk).unwrap()), other == pk);
        }

        #[test]
        fn decode_never_panics(buf in proptest::collection::vec(any::<u8>(), 0..64)) {
            let _ = decode_key(&buf);
        }
    }
}
