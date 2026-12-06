//! WAL frame payload: the [`Mutation`]s of one write or EGT (spec §10.1).
//!
//! One WAL frame carries one batch and is applied as one SlateDB `WriteBatch`, so an
//! EGT is all-or-nothing on replay. Layout (integers little-endian):
//!
//! `[format: u8 = 1][count: u32]` then per mutation
//! `[kind: u8][pk_len: u16][pk][rk_len: u16][rk][body_len: u32][body]`, where the
//! body is a Value record (`Put`), a one-operand Ops record (`Merge`), or empty
//! (`Delete`): the same bytes that end up in SlateDB.

use cheaptable_core::CoreError;
use cheaptable_core::merge::{Record, decode_record, encode_ops};
use cheaptable_core::value::{decode_value, encode_value};

use crate::{Mutation, Result};

const FORMAT: u8 = 1;
const PUT: u8 = 1;
const MERGE: u8 = 2;
const DELETE: u8 = 3;

fn bad(msg: &str) -> CoreError {
    CoreError::Codec(format!("WAL batch: {msg}"))
}

/// Encodes a batch. Enforces the entity limits on `Put` values.
pub fn encode_batch(mutations: &[Mutation]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(64 * mutations.len() + 5);
    out.push(FORMAT);
    let count = u32::try_from(mutations.len()).map_err(|_| bad("too many mutations"))?;
    out.extend_from_slice(&count.to_le_bytes());
    for m in mutations {
        let (kind, pk, rk, body) = match m {
            Mutation::Put { pk, rk, value } => (PUT, pk, rk, encode_value(value)?),
            Mutation::Merge { pk, rk, operand } => {
                (MERGE, pk, rk, encode_ops(std::slice::from_ref(operand))?)
            }
            Mutation::Delete { pk, rk } => (DELETE, pk, rk, Vec::new()),
        };
        out.push(kind);
        for k in [pk, rk] {
            let len = u16::try_from(k.len()).map_err(|_| bad("key too long"))?;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(k.as_bytes());
        }
        let len = u32::try_from(body.len()).map_err(|_| bad("body too long"))?;
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&body);
    }
    Ok(out)
}

struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> std::result::Result<&'a [u8], CoreError> {
        if self.0.len() < n {
            return Err(bad("truncated"));
        }
        let (h, t) = self.0.split_at(n);
        self.0 = t;
        Ok(h)
    }

    fn u16(&mut self) -> std::result::Result<usize, CoreError> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().expect("2 bytes")) as usize)
    }

    fn u32(&mut self) -> std::result::Result<usize, CoreError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().expect("4 bytes")) as usize)
    }

    fn string(&mut self) -> std::result::Result<String, CoreError> {
        let n = self.u16()?;
        String::from_utf8(self.take(n)?.to_vec()).map_err(|_| bad("key not UTF-8"))
    }
}

pub fn decode_batch(buf: &[u8]) -> Result<Vec<Mutation>> {
    let mut c = Cursor(buf);
    if c.take(1)?[0] != FORMAT {
        return Err(bad("unknown format").into());
    }
    let count = c.u32()?;
    // Each mutation takes at least 9 bytes; reject absurd counts before allocating.
    if count > buf.len() / 9 {
        return Err(bad("count exceeds payload").into());
    }
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let kind = c.take(1)?[0];
        let pk = c.string()?;
        let rk = c.string()?;
        let n = c.u32()?;
        let body = c.take(n)?;
        out.push(match kind {
            PUT => Mutation::Put {
                pk,
                rk,
                value: decode_value(body)?,
            },
            MERGE => match decode_record(body)? {
                Record::Ops(mut ops) if ops.len() == 1 => Mutation::Merge {
                    pk,
                    rk,
                    operand: ops.pop().expect("one operand"),
                },
                _ => return Err(bad("merge body is not a single operand").into()),
            },
            DELETE if body.is_empty() => Mutation::Delete { pk, rk },
            _ => return Err(bad("unknown mutation").into()),
        });
    }
    if !c.0.is_empty() {
        return Err(bad("trailing bytes").into());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cheaptable_core::entity::PropertyValue;
    use cheaptable_core::merge::MergeOperand;
    use cheaptable_core::value::StoredValue;

    fn sample() -> Vec<Mutation> {
        vec![
            Mutation::Put {
                pk: "p".into(),
                rk: "a".into(),
                value: StoredValue {
                    flags: 0,
                    etag: 9,
                    created_at_ms: 1,
                    updated_at_ms: 2,
                    expires_at_ms: 3,
                    properties: [("x".to_string(), PropertyValue::Int64(1))].into(),
                },
            },
            Mutation::Merge {
                pk: "p".into(),
                rk: "b\0".into(),
                operand: MergeOperand {
                    new_etag: 10,
                    updated_at_ms: 4,
                    expires_at_ms: Some(0),
                    set: [("y".to_string(), PropertyValue::Boolean(true))].into(),
                    remove: Default::default(),
                    upsert: true,
                },
            },
            Mutation::Delete {
                pk: "p".into(),
                rk: "c".into(),
            },
        ]
    }

    #[test]
    fn roundtrip() {
        let m = sample();
        assert_eq!(decode_batch(&encode_batch(&m).unwrap()).unwrap(), m);
        assert_eq!(decode_batch(&encode_batch(&[]).unwrap()).unwrap(), vec![]);
    }

    #[test]
    fn rejects_malformed() {
        let good = encode_batch(&sample()).unwrap();
        assert!(decode_batch(&[]).is_err());
        assert!(decode_batch(&[2, 0, 0, 0, 0]).is_err());
        for n in 0..good.len() {
            assert!(decode_batch(&good[..n]).is_err(), "prefix {n}");
        }
        let mut trailing = good.clone();
        trailing.push(0);
        assert!(decode_batch(&trailing).is_err());
        assert!(decode_batch(&[1, 255, 255, 255, 255]).is_err());
    }
}
