//! Entity value codec (spec §10.2).
//!
//! Layout: `[format_ver: u8][flags: u8][etag: u64][created_at_ms: i64]
//! [updated_at_ms: i64][expires_at_ms: i64 (0 = none)][prop_count: u16][properties...]`
//!
//! TODO(M0): replace the MessagePack body with the compact binary layout above.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::entity::{MAX_ENTITY_BYTES, PropertyValue};
use crate::{CoreError, Result};

pub const FORMAT_VERSION: u8 = 1;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredValue {
    pub flags: u8,
    pub etag: u64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub expires_at_ms: i64,
    pub properties: BTreeMap<String, PropertyValue>,
}

pub fn encode_value(v: &StoredValue) -> Result<Vec<u8>> {
    let mut out = vec![FORMAT_VERSION];
    rmp_serde::encode::write(&mut out, v).map_err(|e| CoreError::Codec(e.to_string()))?;
    if out.len() > MAX_ENTITY_BYTES {
        return Err(CoreError::EntityTooLarge(out.len()));
    }
    Ok(out)
}

pub fn decode_value(buf: &[u8]) -> Result<StoredValue> {
    match buf.split_first() {
        Some((&FORMAT_VERSION, body)) => {
            rmp_serde::from_slice(body).map_err(|e| CoreError::Codec(e.to_string()))
        }
        Some((v, _)) => Err(CoreError::Codec(format!("unknown value format {v}"))),
        None => Err(CoreError::Codec("empty value".into())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let mut props = BTreeMap::new();
        props.insert("a".into(), PropertyValue::Int64(42));
        props.insert("b".into(), PropertyValue::String("x".into()));
        let v = StoredValue {
            flags: 0,
            etag: 7,
            created_at_ms: 1,
            updated_at_ms: 2,
            expires_at_ms: 0,
            properties: props,
        };
        assert_eq!(decode_value(&encode_value(&v).unwrap()).unwrap(), v);
    }
}
