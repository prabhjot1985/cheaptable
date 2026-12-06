//! Entity model and validation limits (spec FR-5.1).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{CoreError, Result};

pub const MAX_ENTITY_BYTES: usize = 1024 * 1024;
pub const MAX_PROPERTIES: usize = 252;
pub const MAX_KEY_BYTES: usize = 1024;
pub const MAX_EGT_OPS: usize = 100;
pub const MAX_EGT_BYTES: usize = 4 * 1024 * 1024;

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

impl Entity {
    /// Validates key lengths and property count. Encoded-size validation is
    /// performed by the value codec once serialized.
    pub fn validate(&self) -> Result<()> {
        validate_key(&self.partition_key, "PartitionKey must be 1..=1024 bytes")?;
        validate_key(&self.row_key, "RowKey must be 1..=1024 bytes")?;
        if self.properties.len() > MAX_PROPERTIES {
            return Err(CoreError::TooManyProperties(self.properties.len()));
        }
        Ok(())
    }

    pub fn is_expired(&self, now_ms: i64) -> bool {
        matches!(self.expires_at_ms, Some(t) if t <= now_ms)
    }
}
