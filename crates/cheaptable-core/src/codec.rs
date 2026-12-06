//! Little-endian binary primitives shared by the value and merge-operand codecs.
//!
//! Property encoding (canonical: names strictly ascending, as `BTreeMap` yields them):
//! `[name_len: u16][name: UTF-8][type: u8][payload]`
//!
//! | type | tag | payload |
//! | :--- | :-- | :------ |
//! | String | 1 | `[len: u32][UTF-8]` |
//! | Int64 | 2 | `i64` |
//! | Double | 3 | `f64` bits (`u64`) |
//! | Boolean | 4 | `u8` (0 or 1) |
//! | Binary | 5 | `[len: u32][bytes]` |
//! | DateTime | 6 | `i64` epoch ms |
//! | Guid | 7 | 16 bytes |

use std::collections::BTreeMap;

use crate::entity::{PropertyValue, validate_property_name};
use crate::{CoreError, Result};

const T_STRING: u8 = 1;
const T_INT64: u8 = 2;
const T_DOUBLE: u8 = 3;
const T_BOOL: u8 = 4;
const T_BINARY: u8 = 5;
const T_DATETIME: u8 = 6;
const T_GUID: u8 = 7;

fn err(msg: &str) -> CoreError {
    CoreError::Codec(msg.to_owned())
}

pub(crate) fn put_u16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_le_bytes());
}

pub(crate) fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

pub(crate) fn put_i64(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put_len_u32(out: &mut Vec<u8>, b: &[u8]) -> Result<()> {
    let len = u32::try_from(b.len()).map_err(|_| err("field longer than u32::MAX"))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(b);
    Ok(())
}

pub(crate) fn put_name(out: &mut Vec<u8>, name: &str) -> Result<()> {
    validate_property_name(name)?;
    put_u16(out, name.len() as u16);
    out.extend_from_slice(name.as_bytes());
    Ok(())
}

pub(crate) fn put_props(out: &mut Vec<u8>, props: &BTreeMap<String, PropertyValue>) -> Result<()> {
    let count = u16::try_from(props.len()).map_err(|_| err("too many properties"))?;
    put_u16(out, count);
    for (name, value) in props {
        put_name(out, name)?;
        match value {
            PropertyValue::String(s) => {
                out.push(T_STRING);
                put_len_u32(out, s.as_bytes())?;
            }
            PropertyValue::Int64(v) => {
                out.push(T_INT64);
                put_i64(out, *v);
            }
            PropertyValue::Double(v) => {
                out.push(T_DOUBLE);
                put_u64(out, v.to_bits());
            }
            PropertyValue::Boolean(v) => {
                out.push(T_BOOL);
                out.push(u8::from(*v));
            }
            PropertyValue::Binary(b) => {
                out.push(T_BINARY);
                put_len_u32(out, b)?;
            }
            PropertyValue::DateTime(v) => {
                out.push(T_DATETIME);
                put_i64(out, *v);
            }
            PropertyValue::Guid(g) => {
                out.push(T_GUID);
                out.extend_from_slice(g);
            }
        }
    }
    Ok(())
}

/// Bounds-checked cursor over an encoded buffer. Never panics on malformed input.
pub(crate) struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    pub(crate) fn finish(self) -> Result<()> {
        if self.buf.is_empty() {
            Ok(())
        } else {
            Err(err("trailing bytes"))
        }
    }

    pub(crate) fn bytes(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.buf.len() < n {
            return Err(err("truncated"));
        }
        let (head, tail) = self.buf.split_at(n);
        self.buf = tail;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.bytes(N)?.try_into().expect("length checked"))
    }

    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(self.array::<1>()?[0])
    }

    pub(crate) fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    pub(crate) fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    fn str(&mut self, n: usize) -> Result<&'a str> {
        std::str::from_utf8(self.bytes(n)?).map_err(|_| err("invalid UTF-8"))
    }

    pub(crate) fn name(&mut self) -> Result<&'a str> {
        let n = self.u16()? as usize;
        let name = self.str(n)?;
        validate_property_name(name)?;
        Ok(name)
    }

    pub(crate) fn props(&mut self) -> Result<BTreeMap<String, PropertyValue>> {
        let count = self.u16()? as usize;
        let mut props = BTreeMap::new();
        let mut prev: Option<&str> = None;
        for _ in 0..count {
            let name = self.name()?;
            if prev.is_some_and(|p| p >= name) {
                return Err(err("property names not strictly ascending"));
            }
            prev = Some(name);
            let value = match self.u8()? {
                T_STRING => {
                    let n = self.u32()? as usize;
                    PropertyValue::String(self.str(n)?.to_owned())
                }
                T_INT64 => PropertyValue::Int64(self.i64()?),
                T_DOUBLE => PropertyValue::Double(f64::from_bits(self.u64()?)),
                T_BOOL => match self.u8()? {
                    0 => PropertyValue::Boolean(false),
                    1 => PropertyValue::Boolean(true),
                    _ => return Err(err("invalid boolean")),
                },
                T_BINARY => {
                    let n = self.u32()? as usize;
                    PropertyValue::Binary(self.bytes(n)?.to_vec())
                }
                T_DATETIME => PropertyValue::DateTime(self.i64()?),
                T_GUID => PropertyValue::Guid(self.array()?),
                t => return Err(CoreError::Codec(format!("unknown property type {t}"))),
            };
            props.insert(name.to_owned(), value);
        }
        Ok(props)
    }
}

#[cfg(test)]
pub(crate) mod strategies {
    //! Shared proptest generators.
    use std::collections::BTreeMap;

    use proptest::prelude::*;

    use crate::entity::PropertyValue;

    pub fn prop_value() -> impl Strategy<Value = PropertyValue> {
        prop_oneof![
            ".{0,16}".prop_map(PropertyValue::String),
            any::<i64>().prop_map(PropertyValue::Int64),
            // NaN != NaN would break equality assertions; bit patterns are covered separately.
            any::<f64>()
                .prop_filter("not NaN", |f| !f.is_nan())
                .prop_map(PropertyValue::Double),
            any::<bool>().prop_map(PropertyValue::Boolean),
            proptest::collection::vec(any::<u8>(), 0..16).prop_map(PropertyValue::Binary),
            any::<i64>().prop_map(PropertyValue::DateTime),
            any::<[u8; 16]>().prop_map(PropertyValue::Guid),
        ]
    }

    pub fn prop_name() -> impl Strategy<Value = String> {
        // Small alphabet so merge tests hit overlapping names often.
        "[a-e]{1,2}"
    }

    pub fn props(max: usize) -> impl Strategy<Value = BTreeMap<String, PropertyValue>> {
        proptest::collection::btree_map(prop_name(), prop_value(), 0..max)
    }
}
