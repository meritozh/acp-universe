use crate::acp;
use thiserror::Error;

/// Unified error type across `acp-universe` crates.
#[derive(Debug, Error)]
pub enum CoreError {
    #[error("binary not found on PATH or configured path: {0}")]
    BinaryNotFound(String),

    #[error("failed to spawn subprocess `{command}`: {source}")]
    SpawnFailed {
        command: String,
        #[source]
        source: std::io::Error,
    },

    #[error("subprocess exited unexpectedly (code={code:?}): {stderr}")]
    ProcessExited { code: Option<i32>, stderr: String },

    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("session not found: {0}")]
    SessionNotFound(String),

    #[error("unsupported operation: {0}")]
    Unsupported(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("ACP error: {0}")]
    Acp(#[from] acp::Error),
}

pub type Result<T> = std::result::Result<T, CoreError>;

impl From<CoreError> for acp::Error {
    fn from(err: CoreError) -> Self {
        match err {
            CoreError::Acp(e) => e,
            CoreError::Unsupported(msg) => acp::Error::method_not_found().data(msg),
            CoreError::SessionNotFound(msg) => acp::Error::invalid_params().data(msg),
            other => acp::Error::internal_error().data(other.to_string()),
        }
    }
}
