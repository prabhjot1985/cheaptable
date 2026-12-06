use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CoreError {
    #[error("invalid key: {0}")]
    InvalidKey(&'static str),
    #[error("entity too large: {0} bytes (max {max})", max = crate::entity::MAX_ENTITY_BYTES)]
    EntityTooLarge(usize),
    #[error("too many properties: {0} (max {max})", max = crate::entity::MAX_PROPERTIES)]
    TooManyProperties(usize),
    #[error("invalid property name: {0}")]
    InvalidPropertyName(&'static str),
    #[error("invalid entity group transaction: {0}")]
    InvalidBatch(&'static str),
    #[error("invalid shard count: {0} (must be 1..=1024)")]
    InvalidShardCount(u32),
    #[error("codec error: {0}")]
    Codec(String),
}

pub type Result<T> = std::result::Result<T, CoreError>;
