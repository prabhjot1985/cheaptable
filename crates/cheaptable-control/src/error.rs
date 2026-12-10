use cheaptable_meta::MetaError;
use tonic::metadata::MetadataValue;
use tonic::{Code, Status};

/// Control-plane failures. [`ControlError::to_status`] maps them onto gRPC
/// codes plus an `x-ct-code` metadata value (which `valkv-apg` turns into HTTP
/// codes in M4):
///
/// | Error | gRPC | `x-ct-code` | HTTP |
/// | :--- | :--- | :--- | :--- |
/// | bad request | `INVALID_ARGUMENT` | `InvalidInput` | 400 |
/// | table missing | `NOT_FOUND` | `TableNotFound` | 404 |
/// | tenant / API key / node / shard missing | `NOT_FOUND` | `TenantNotFound` / `ApiKeyNotFound` / `NodeNotFound` / `ShardNotFound` | 404 |
/// | wrong state for the call | `FAILED_PRECONDITION` | `FailedPrecondition` | 409 |
/// | tenant exists / has tables | `ALREADY_EXISTS` / `FAILED_PRECONDITION` | `TenantAlreadyExists` / `TenantNotEmpty` | 409 |
/// | table exists | `ALREADY_EXISTS` | `TableAlreadyExists` / `TableConfigMismatch` | 409 |
/// | table being deleted / busy | `ABORTED` | `TableDeletingInProgress` / `TableBusy` | 409 |
/// | quota | `PERMISSION_DENIED` | `QuotaExceeded` | 403 |
/// | no room / provisioning failed | `UNAVAILABLE` | `InsufficientCapacity` / `TableProvisioningFailed` | 503 |
/// | follower got a write | `UNAVAILABLE` | `NotLeader` (+ `x-ct-leader-endpoint`) | 503 |
/// | post-MVP feature | `UNIMPLEMENTED` | `NotImplemented` | 501 |
#[derive(Debug, thiserror::Error)]
pub enum ControlError {
    #[error("{0}")]
    Invalid(String),
    #[error("table {0} not found")]
    TableNotFound(String),
    #[error("table {0} already exists")]
    TableAlreadyExists(String),
    #[error("table {name} already exists with a different configuration: {detail}")]
    TableConfigMismatch { name: String, detail: String },
    #[error("table {0} is being deleted")]
    TableDeleting(String),
    #[error("{0}")]
    TableBusy(String),
    #[error("{0}")]
    QuotaExceeded(String),
    #[error("{0}")]
    InsufficientCapacity(String),
    #[error("table provisioning failed: {0}")]
    ProvisioningFailed(String),
    #[error("node {0} not found")]
    NodeNotFound(String),
    #[error("shard {0} not found")]
    ShardNotFound(String),
    #[error("{0}")]
    Precondition(String),
    #[error("tenant {0} not found")]
    TenantNotFound(String),
    #[error("tenant {0} already exists")]
    TenantAlreadyExists(String),
    #[error("{0}")]
    TenantNotEmpty(String),
    #[error("API key {0} not found")]
    ApiKeyNotFound(String),
    #[error("this controller is not the leader")]
    NotLeader { leader_endpoint: Option<String> },
    #[error("{0}")]
    Unimplemented(String),
    #[error("timed out: {0}")]
    Timeout(String),
    #[error("a concurrent change won; retry")]
    Conflict,
    #[error("metadata store: {0}")]
    Meta(#[from] MetaError),
}

pub type Result<T> = std::result::Result<T, ControlError>;

fn status(code: Code, ct_code: &'static str, msg: String) -> Status {
    let mut s = Status::new(code, msg);
    s.metadata_mut()
        .insert("x-ct-code", MetadataValue::from_static(ct_code));
    s
}

impl ControlError {
    pub fn to_status(&self) -> Status {
        let msg = self.to_string();
        match self {
            ControlError::Invalid(_) => status(Code::InvalidArgument, "InvalidInput", msg),
            ControlError::TableNotFound(_) => status(Code::NotFound, "TableNotFound", msg),
            ControlError::NodeNotFound(_) => status(Code::NotFound, "NodeNotFound", msg),
            ControlError::ShardNotFound(_) => status(Code::NotFound, "ShardNotFound", msg),
            ControlError::Precondition(_) => {
                status(Code::FailedPrecondition, "FailedPrecondition", msg)
            }
            ControlError::TenantNotFound(_) => status(Code::NotFound, "TenantNotFound", msg),
            ControlError::ApiKeyNotFound(_) => status(Code::NotFound, "ApiKeyNotFound", msg),
            ControlError::TenantAlreadyExists(_) => {
                status(Code::AlreadyExists, "TenantAlreadyExists", msg)
            }
            ControlError::TenantNotEmpty(_) => {
                status(Code::FailedPrecondition, "TenantNotEmpty", msg)
            }
            ControlError::TableAlreadyExists(_) => {
                status(Code::AlreadyExists, "TableAlreadyExists", msg)
            }
            ControlError::TableConfigMismatch { .. } => {
                status(Code::AlreadyExists, "TableConfigMismatch", msg)
            }
            ControlError::TableDeleting(_) => status(Code::Aborted, "TableDeletingInProgress", msg),
            ControlError::TableBusy(_) => status(Code::Aborted, "TableBusy", msg),
            ControlError::Conflict => status(Code::Aborted, "Conflict", msg),
            ControlError::QuotaExceeded(_) => status(Code::PermissionDenied, "QuotaExceeded", msg),
            ControlError::InsufficientCapacity(_) => {
                status(Code::Unavailable, "InsufficientCapacity", msg)
            }
            ControlError::ProvisioningFailed(_) => {
                status(Code::Unavailable, "TableProvisioningFailed", msg)
            }
            ControlError::NotLeader { leader_endpoint } => {
                let mut s = status(Code::Unavailable, "NotLeader", msg);
                if let Some(e) = leader_endpoint
                    && let Ok(v) = MetadataValue::try_from(e.as_str())
                {
                    s.metadata_mut().insert("x-ct-leader-endpoint", v);
                }
                s
            }
            ControlError::Unimplemented(_) => status(Code::Unimplemented, "NotImplemented", msg),
            ControlError::Timeout(_) => status(Code::DeadlineExceeded, "Timeout", msg),
            ControlError::Meta(_) => status(Code::Unavailable, "MetadataUnavailable", msg),
        }
    }
}
