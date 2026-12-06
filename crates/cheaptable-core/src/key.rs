//! SlateDB key codec: `[pk_len: u16 BE][pk bytes][rk bytes]` (spec §10.2).
//!
//! The big-endian length prefix keeps all rows of one PartitionKey contiguous
//! and lexicographically ordered by RowKey.

use crate::entity::validate_key;
use crate::{CoreError, Result};

pub fn encode_key(pk: &str, rk: &str) -> Result<Vec<u8>> {
    validate_key(pk, "PartitionKey must be 1..=1024 bytes")?;
    validate_key(rk, "RowKey must be 1..=1024 bytes")?;
    let mut out = Vec::with_capacity(2 + pk.len() + rk.len());
    out.extend_from_slice(&(pk.len() as u16).to_be_bytes());
    out.extend_from_slice(pk.as_bytes());
    out.extend_from_slice(rk.as_bytes());
    Ok(out)
}

pub fn decode_key(buf: &[u8]) -> Result<(&str, &str)> {
    if buf.len() < 2 {
        return Err(CoreError::InvalidKey("key shorter than length prefix"));
    }
    let pk_len = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    let rest = &buf[2..];
    if rest.len() < pk_len {
        return Err(CoreError::InvalidKey("truncated PartitionKey"));
    }
    let pk = std::str::from_utf8(&rest[..pk_len])
        .map_err(|_| CoreError::InvalidKey("PartitionKey not UTF-8"))?;
    let rk = std::str::from_utf8(&rest[pk_len..])
        .map_err(|_| CoreError::InvalidKey("RowKey not UTF-8"))?;
    Ok((pk, rk))
}

/// Prefix covering every row of a PartitionKey (`[pk_len][pk]`).
pub fn partition_prefix(pk: &str) -> Result<Vec<u8>> {
    validate_key(pk, "PartitionKey must be 1..=1024 bytes")?;
    let mut out = Vec::with_capacity(2 + pk.len());
    out.extend_from_slice(&(pk.len() as u16).to_be_bytes());
    out.extend_from_slice(pk.as_bytes());
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn roundtrip() {
        let k = encode_key("tenant_1", "2026-01-01").unwrap();
        assert_eq!(decode_key(&k).unwrap(), ("tenant_1", "2026-01-01"));
    }

    #[test]
    fn rejects_empty_keys() {
        assert!(encode_key("", "rk").is_err());
        assert!(encode_key("pk", "").is_err());
    }

    proptest! {
        #[test]
        fn rowkey_order_preserved_within_partition(
            pk in "[a-z]{1,16}", a in "[ -~]{1,32}", b in "[ -~]{1,32}"
        ) {
            let ka = encode_key(&pk, &a).unwrap();
            let kb = encode_key(&pk, &b).unwrap();
            prop_assert_eq!(a.cmp(&b), ka.cmp(&kb));
        }

        #[test]
        fn partition_prefix_matches(pk in "[a-z]{1,16}", rk in "[ -~]{1,32}") {
            let k = encode_key(&pk, &rk).unwrap();
            prop_assert!(k.starts_with(&partition_prefix(&pk).unwrap()));
        }
    }
}
