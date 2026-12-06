//! Entity value codec (spec §10.2).
//!
//! Layout (integers little-endian):
//! `[format_ver: u8 = 1][flags: u8][etag: u64][created_at_ms: i64][updated_at_ms: i64]
//! [expires_at_ms: i64 (0 = none)][prop_count: u16][properties...]`
//!
//! Property encoding is defined in [`crate::codec`]. Encoding is canonical: equal
//! values always produce identical bytes, and decoding rejects non-canonical input.

use std::collections::BTreeMap;

use crate::codec::{Reader, put_i64, put_props, put_u64};
use crate::entity::{MAX_ENTITY_BYTES, MAX_PROPERTIES, PropertyValue};
use crate::{CoreError, Result};

/// Leading byte of a stored entity value. Merge-operand records use a different
/// tag ([`crate::merge::OPS_FORMAT`]) so both can share one SlateDB key.
pub const FORMAT_VERSION: u8 = 1;

const HEADER_BYTES: usize = 1 + 1 + 8 + 8 + 8 + 8;

#[derive(Debug, Clone, PartialEq)]
pub struct StoredValue {
    pub flags: u8,
    pub etag: u64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    /// UTC epoch ms; `0` means no TTL.
    pub expires_at_ms: i64,
    pub properties: BTreeMap<String, PropertyValue>,
}

impl StoredValue {
    pub fn is_expired(&self, now_ms: i64) -> bool {
        self.expires_at_ms != 0 && self.expires_at_ms <= now_ms
    }
}

/// Encodes a value, enforcing the property-count and 1 MB entity limits (FR-5.1).
pub fn encode_value(v: &StoredValue) -> Result<Vec<u8>> {
    let out = encode_value_unchecked(v)?;
    if v.properties.len() > MAX_PROPERTIES {
        return Err(CoreError::TooManyProperties(v.properties.len()));
    }
    if out.len() > MAX_ENTITY_BYTES {
        return Err(CoreError::EntityTooLarge(out.len()));
    }
    Ok(out)
}

/// Encodes without enforcing entity limits. Used by the merge operator, which runs
/// inside SlateDB reads/compactions and must not fail on a value that grew past the
/// limits; the node enforces limits on the merged pre-image at write time.
pub(crate) fn encode_value_unchecked(v: &StoredValue) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(HEADER_BYTES + 2 + 32 * v.properties.len());
    write_value(&mut out, v)?;
    Ok(out)
}

fn write_value(out: &mut Vec<u8>, v: &StoredValue) -> Result<()> {
    out.push(FORMAT_VERSION);
    out.push(v.flags);
    put_u64(out, v.etag);
    put_i64(out, v.created_at_ms);
    put_i64(out, v.updated_at_ms);
    put_i64(out, v.expires_at_ms);
    put_props(out, &v.properties)
}

pub fn decode_value(buf: &[u8]) -> Result<StoredValue> {
    let mut r = Reader::new(buf);
    match r.u8() {
        Ok(FORMAT_VERSION) => {}
        Ok(v) => return Err(CoreError::Codec(format!("unknown value format {v}"))),
        Err(_) => return Err(CoreError::Codec("empty value".into())),
    }
    let v = read_value_body(&mut r)?;
    r.finish()?;
    Ok(v)
}

pub(crate) fn read_value_body(r: &mut Reader<'_>) -> Result<StoredValue> {
    Ok(StoredValue {
        flags: r.u8()?,
        etag: r.u64()?,
        created_at_ms: r.i64()?,
        updated_at_ms: r.i64()?,
        expires_at_ms: r.i64()?,
        properties: r.props()?,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::codec::strategies;
    use proptest::prelude::*;

    pub fn stored_value() -> impl Strategy<Value = StoredValue> {
        (
            any::<u8>(),
            any::<u64>(),
            any::<i64>(),
            any::<i64>(),
            prop_oneof![Just(0i64), 1i64..2_000],
            strategies::props(8),
        )
            .prop_map(
                |(flags, etag, created_at_ms, updated_at_ms, expires_at_ms, properties)| {
                    StoredValue {
                        flags,
                        etag,
                        created_at_ms,
                        updated_at_ms,
                        expires_at_ms,
                        properties,
                    }
                },
            )
    }

    fn sample() -> StoredValue {
        let mut props = BTreeMap::new();
        props.insert("a".into(), PropertyValue::Int64(42));
        props.insert("b".into(), PropertyValue::String("x".into()));
        StoredValue {
            flags: 0,
            etag: 7,
            created_at_ms: 1,
            updated_at_ms: 2,
            expires_at_ms: 0,
            properties: props,
        }
    }

    #[test]
    fn roundtrip() {
        let v = sample();
        assert_eq!(decode_value(&encode_value(&v).unwrap()).unwrap(), v);
    }

    #[test]
    fn golden_layout() {
        let mut v = sample();
        v.properties.clear();
        v.properties
            .insert("k".into(), PropertyValue::Boolean(true));
        let mut want = vec![1u8, 0];
        want.extend_from_slice(&7u64.to_le_bytes());
        want.extend_from_slice(&1i64.to_le_bytes());
        want.extend_from_slice(&2i64.to_le_bytes());
        want.extend_from_slice(&0i64.to_le_bytes());
        want.extend_from_slice(&[1, 0, 1, 0, b'k', 4, 1]);
        assert_eq!(encode_value(&v).unwrap(), want);
    }

    #[test]
    fn nan_bits_roundtrip() {
        let mut v = sample();
        let nan = f64::from_bits(0x7ff8_0000_0000_beef);
        v.properties.insert("n".into(), PropertyValue::Double(nan));
        let back = decode_value(&encode_value(&v).unwrap()).unwrap();
        match back.properties["n"] {
            PropertyValue::Double(f) => assert_eq!(f.to_bits(), nan.to_bits()),
            ref other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn rejects_oversized_entity() {
        let mut v = sample();
        v.properties.insert(
            "blob".into(),
            PropertyValue::Binary(vec![0; MAX_ENTITY_BYTES]),
        );
        assert!(matches!(
            encode_value(&v),
            Err(CoreError::EntityTooLarge(_))
        ));
    }

    #[test]
    fn rejects_too_many_properties() {
        let mut v = sample();
        for i in 0..=MAX_PROPERTIES {
            v.properties
                .insert(format!("p{i}"), PropertyValue::Int64(0));
        }
        assert!(matches!(
            encode_value(&v),
            Err(CoreError::TooManyProperties(_))
        ));
    }

    #[test]
    fn rejects_malformed() {
        let good = encode_value(&sample()).unwrap();
        assert!(decode_value(&[]).is_err());
        assert!(decode_value(&[9]).is_err());
        assert!(decode_value(&good[..good.len() - 1]).is_err());
        let mut trailing = good.clone();
        trailing.push(0);
        assert!(decode_value(&trailing).is_err());
    }

    #[test]
    fn rejects_unsorted_properties() {
        let mut v = sample();
        v.properties.clear();
        v.properties
            .insert("a".into(), PropertyValue::Boolean(true));
        v.properties
            .insert("b".into(), PropertyValue::Boolean(true));
        let mut buf = encode_value(&v).unwrap();
        // Swap the two single-char names so they appear as "b", "a".
        let a = buf.iter().position(|&c| c == b'a').unwrap();
        let b = buf.iter().position(|&c| c == b'b').unwrap();
        buf.swap(a, b);
        assert!(decode_value(&buf).is_err());
    }

    proptest! {
        #[test]
        fn value_roundtrip(v in stored_value()) {
            let enc = encode_value(&v).unwrap();
            prop_assert_eq!(decode_value(&enc).unwrap(), v);
        }

        #[test]
        fn decode_is_canonical(v in stored_value()) {
            let enc = encode_value(&v).unwrap();
            prop_assert_eq!(encode_value(&decode_value(&enc).unwrap()).unwrap(), enc);
        }

        #[test]
        fn decode_never_panics(buf in proptest::collection::vec(any::<u8>(), 0..256)) {
            let _ = decode_value(&buf);
        }
    }
}
