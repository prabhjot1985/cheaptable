//! `CheapTableMergeOperator` operand model (spec §10.2).
//!
//! TODO(M0): binary operand codec + associativity property tests;
//! TODO(M1): wire into `slatedb::MergeOperator`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::entity::PropertyValue;
use crate::value::StoredValue;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MergeOperand {
    pub new_etag: u64,
    pub updated_at_ms: i64,
    pub expires_at_ms: Option<i64>,
    pub set: BTreeMap<String, PropertyValue>,
    pub remove: Vec<String>,
    /// `true` for `InsertOrMerge`: an operand without a base creates the entity.
    pub upsert: bool,
}

/// Applies operands left-to-right onto an optional base entity.
pub fn apply(base: Option<StoredValue>, operands: &[MergeOperand]) -> Option<StoredValue> {
    let mut cur = base;
    for op in operands {
        cur = match cur {
            Some(mut v) => {
                v.etag = op.new_etag;
                v.updated_at_ms = op.updated_at_ms;
                if let Some(t) = op.expires_at_ms {
                    v.expires_at_ms = t;
                }
                for k in &op.remove {
                    v.properties.remove(k);
                }
                v.properties.extend(op.set.clone());
                Some(v)
            }
            None if op.upsert => Some(StoredValue {
                flags: 0,
                etag: op.new_etag,
                created_at_ms: op.updated_at_ms,
                updated_at_ms: op.updated_at_ms,
                expires_at_ms: op.expires_at_ms.unwrap_or(0),
                properties: op.set.clone(),
            }),
            None => None,
        };
    }
    cur
}
