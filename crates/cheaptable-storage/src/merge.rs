//! SlateDB adapter for the CheapTable merge function (spec §10.2).
//!
//! All semantics live in [`cheaptable_core::merge`]; this only converts types.

use bytes::Bytes;
use cheaptable_core::merge::merge_records;
use slatedb::{MergeOperator, MergeOperatorError};

#[derive(Debug, Default, Clone, Copy)]
pub struct CheapTableMergeOperator;

fn to_err(e: cheaptable_core::CoreError) -> MergeOperatorError {
    MergeOperatorError::Callback {
        message: e.to_string(),
    }
}

impl MergeOperator for CheapTableMergeOperator {
    fn merge(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        value: Bytes,
    ) -> Result<Bytes, MergeOperatorError> {
        merge_records(existing_value.as_deref(), &value)
            .map(Bytes::from)
            .map_err(to_err)
    }

    fn merge_batch(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<Bytes, MergeOperatorError> {
        let mut acc: Option<Vec<u8>> = existing_value.map(|b| b.to_vec());
        for op in operands {
            acc = Some(merge_records(acc.as_deref(), op).map_err(to_err)?);
        }
        acc.map(Bytes::from).ok_or(MergeOperatorError::EmptyBatch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cheaptable_core::entity::PropertyValue;
    use cheaptable_core::merge::{MergeOperand, encode_ops, resolve};

    fn op(etag: u64, name: &str, upsert: bool) -> Bytes {
        Bytes::from(
            encode_ops(&[MergeOperand {
                new_etag: etag,
                updated_at_ms: etag as i64,
                expires_at_ms: None,
                set: [(name.to_string(), PropertyValue::Int64(etag as i64))].into(),
                remove: Default::default(),
                upsert,
            }])
            .unwrap(),
        )
    }

    #[test]
    fn batch_equals_pairwise() {
        let m = CheapTableMergeOperator;
        let k = Bytes::from_static(b"k");
        let ops = [op(1, "a", true), op(2, "b", false), op(3, "c", false)];
        let batch = m.merge_batch(&k, None, &ops).unwrap();
        let mut pair: Option<Bytes> = None;
        for o in &ops {
            pair = Some(m.merge(&k, pair, o.clone()).unwrap());
        }
        assert_eq!(batch, pair.unwrap());
        let v = resolve(&batch).unwrap().unwrap();
        assert_eq!(v.etag, 3);
        assert_eq!(v.properties.len(), 3);
    }

    #[test]
    fn garbage_is_an_error_not_a_panic() {
        let m = CheapTableMergeOperator;
        assert!(
            m.merge(&Bytes::new(), None, Bytes::from_static(b"\x7f"))
                .is_err()
        );
    }
}
