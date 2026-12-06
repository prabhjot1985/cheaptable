//! Entity model and validation limits (spec FR-5.1, FR-5.3).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::{CoreError, Result};

pub const MAX_ENTITY_BYTES: usize = 1024 * 1024;
pub const MAX_PROPERTIES: usize = 252;
pub const MAX_KEY_BYTES: usize = 1024;
pub const MAX_PROPERTY_NAME_BYTES: usize = 255;
pub const MAX_EGT_OPS: usize = 100;
pub const MAX_EGT_BYTES: usize = 4 * 1024 * 1024;

/// System-managed names that user properties may not use.
pub const RESERVED_PROPERTY_NAMES: [&str; 4] = ["PartitionKey", "RowKey", "ETag", "ExpiresAt"];

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PropertyValue {
    String(String),
    Int64(i64),
    Double(f64),
    Boolean(bool),
    Binary(Vec<u8>),
    /// UTC epoch milliseconds.
    DateTime(i64),
    Guid([u8; 16]),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entity {
    pub partition_key: String,
    pub row_key: String,
    pub properties: BTreeMap<String, PropertyValue>,
    pub etag: u64,
    /// UTC epoch milliseconds; `None` means no TTL.
    pub expires_at_ms: Option<i64>,
}

pub fn validate_key(k: &str, which: &'static str) -> Result<()> {
    if k.is_empty() || k.len() > MAX_KEY_BYTES {
        return Err(CoreError::InvalidKey(which));
    }
    Ok(())
}

/// Property names: 1..=255 UTF-8 bytes, no control characters, not reserved.
pub fn validate_property_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > MAX_PROPERTY_NAME_BYTES {
        return Err(CoreError::InvalidPropertyName("must be 1..=255 bytes"));
    }
    if name.chars().any(char::is_control) {
        return Err(CoreError::InvalidPropertyName(
            "contains control characters",
        ));
    }
    if RESERVED_PROPERTY_NAMES.contains(&name) {
        return Err(CoreError::InvalidPropertyName("reserved system property"));
    }
    Ok(())
}

impl Entity {
    /// Validates keys, property names and property count. Encoded-size validation
    /// (1 MB) is performed by the value codec once serialized.
    pub fn validate(&self) -> Result<()> {
        validate_key(&self.partition_key, "PartitionKey must be 1..=1024 bytes")?;
        validate_key(&self.row_key, "RowKey must be 1..=1024 bytes")?;
        if self.properties.len() > MAX_PROPERTIES {
            return Err(CoreError::TooManyProperties(self.properties.len()));
        }
        self.properties
            .keys()
            .try_for_each(|n| validate_property_name(n))
    }

    pub fn is_expired(&self, now_ms: i64) -> bool {
        matches!(self.expires_at_ms, Some(t) if t <= now_ms)
    }
}

/// One operation of an Entity Group Transaction, reduced to what batch-level
/// validation needs.
#[derive(Debug, Clone, Copy)]
pub struct EgtOpRef<'a> {
    pub partition_key: &'a str,
    pub row_key: &'a str,
    /// Encoded payload size of this operation.
    pub encoded_bytes: usize,
}

/// Batch-level EGT rules (FR-5.3): 1..=100 ops, a single PartitionKey, each RowKey
/// at most once, and at most 4 MB of encoded payload.
pub fn validate_egt(ops: &[EgtOpRef<'_>]) -> Result<()> {
    if ops.is_empty() || ops.len() > MAX_EGT_OPS {
        return Err(CoreError::InvalidBatch("must contain 1..=100 operations"));
    }
    let pk = ops[0].partition_key;
    let mut seen = BTreeSet::new();
    let mut total = 0usize;
    for op in ops {
        if op.partition_key != pk {
            return Err(CoreError::InvalidBatch(
                "all operations must share one PartitionKey",
            ));
        }
        if !seen.insert(op.row_key) {
            return Err(CoreError::InvalidBatch("RowKey appears more than once"));
        }
        total = total.saturating_add(op.encoded_bytes);
    }
    if total > MAX_EGT_BYTES {
        return Err(CoreError::InvalidBatch("payload exceeds 4 MB"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entity() -> Entity {
        Entity {
            partition_key: "pk".into(),
            row_key: "rk".into(),
            properties: BTreeMap::new(),
            etag: 0,
            expires_at_ms: None,
        }
    }

    #[test]
    fn key_limits() {
        let mut e = entity();
        assert!(e.validate().is_ok());
        e.partition_key = "x".repeat(MAX_KEY_BYTES);
        assert!(e.validate().is_ok());
        e.partition_key.push('x');
        assert!(e.validate().is_err());
        e = entity();
        e.row_key.clear();
        assert!(e.validate().is_err());
    }

    #[test]
    fn property_limits() {
        let mut e = entity();
        for i in 0..MAX_PROPERTIES {
            e.properties
                .insert(format!("p{i}"), PropertyValue::Int64(0));
        }
        assert!(e.validate().is_ok());
        e.properties
            .insert("one_more".into(), PropertyValue::Int64(0));
        assert_eq!(
            e.validate(),
            Err(CoreError::TooManyProperties(MAX_PROPERTIES + 1))
        );
    }

    #[test]
    fn property_names() {
        assert!(validate_property_name("ok_name").is_ok());
        assert!(validate_property_name(&"n".repeat(255)).is_ok());
        assert!(validate_property_name(&"n".repeat(256)).is_err());
        assert!(validate_property_name("").is_err());
        assert!(validate_property_name("a\nb").is_err());
        assert!(validate_property_name("ETag").is_err());
    }

    #[test]
    fn ttl() {
        let mut e = entity();
        assert!(!e.is_expired(i64::MAX));
        e.expires_at_ms = Some(100);
        assert!(!e.is_expired(99));
        assert!(e.is_expired(100));
    }

    fn op<'a>(pk: &'a str, rk: &'a str, bytes: usize) -> EgtOpRef<'a> {
        EgtOpRef {
            partition_key: pk,
            row_key: rk,
            encoded_bytes: bytes,
        }
    }

    #[test]
    fn egt_rules() {
        assert!(validate_egt(&[]).is_err());
        assert!(validate_egt(&[op("p", "1", 10), op("p", "2", 10)]).is_ok());
        assert!(validate_egt(&[op("p", "1", 10), op("q", "2", 10)]).is_err());
        assert!(validate_egt(&[op("p", "1", 10), op("p", "1", 10)]).is_err());

        let rks: Vec<String> = (0..=MAX_EGT_OPS).map(|i| i.to_string()).collect();
        let max: Vec<_> = rks[..MAX_EGT_OPS].iter().map(|r| op("p", r, 1)).collect();
        assert!(validate_egt(&max).is_ok());
        let over: Vec<_> = rks.iter().map(|r| op("p", r, 1)).collect();
        assert!(validate_egt(&over).is_err());

        assert!(validate_egt(&[op("p", "1", MAX_EGT_BYTES)]).is_ok());
        assert!(validate_egt(&[op("p", "1", MAX_EGT_BYTES), op("p", "2", 1)]).is_err());
    }
}
