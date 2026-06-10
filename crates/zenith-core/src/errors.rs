//! Error types and result aliases for the Zenith stack.

use std::io;
use std::time::Duration;

use thiserror::Error;

/// Primary result type used throughout Zenith crates.
pub type Result<T> = std::result::Result<T, ZenithError>;

/// Top-level error for all Zenith operations.
#[derive(Debug, Error)]
pub enum ZenithError {
    #[error(transparent)]
    Network(#[from] NetworkError),

    #[error(transparent)]
    Storage(#[from] StorageError),

    #[error(transparent)]
    Security(#[from] SecurityError),

    #[error(transparent)]
    System(#[from] SystemError),

    #[error("invalid configuration: {0}")]
    Config(String),

    #[error("operation cancelled")]
    Cancelled,

    #[error("internal error: {0}")]
    Internal(String),
}

/// Errors originating from the networking layer.
#[derive(Debug, Error)]
pub enum NetworkError {
    #[error("connection failed to {endpoint}: {source}")]
    ConnectionFailed {
        endpoint: String,
        #[source]
        source: io::Error,
    },

    #[error("connection to {endpoint} timed out after {timeout:?}")]
    ConnectionTimeout { endpoint: String, timeout: Duration },

    #[error("peer {peer_id} not found")]
    PeerNotFound { peer_id: String },

    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("message framing error: {0}")]
    Framing(String),

    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Errors originating from storage and replication.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error("chunk not found: {key}")]
    ChunkNotFound { key: String },

    #[error("chunk already exists: {key}")]
    ChunkAlreadyExists { key: String },

    #[error("chunk size {actual} exceeds limit {limit}")]
    ChunkTooLarge { actual: u64, limit: u64 },

    #[error("replication failed for chunk {key}: {reason}")]
    ReplicationFailed { key: String, reason: String },

    #[error("storage backend unavailable: {0}")]
    BackendUnavailable(String),

    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Errors originating from security and TLS layers.
#[derive(Debug, Error)]
pub enum SecurityError {
    #[error("TLS handshake failed with {peer}: {reason}")]
    TlsHandshakeFailed { peer: String, reason: String },

    #[error("certificate validation failed: {0}")]
    CertificateInvalid(String),

    #[error("authentication failed for peer {peer_id}")]
    AuthenticationFailed { peer_id: String },

    #[error("authorization denied for operation {operation}")]
    AuthorizationDenied { operation: String },

    #[error("encryption error: {0}")]
    Encryption(String),

    #[error("decryption error: {0}")]
    Decryption(String),
}

/// Errors originating from system/runtime orchestration.
#[derive(Debug, Error)]
pub enum SystemError {
    #[error("node is not in a runnable state: {state}")]
    InvalidNodeState { state: String },

    #[error("task {task_id} not found")]
    TaskNotFound { task_id: String },

    #[error("task {task_id} failed: {reason}")]
    TaskFailed { task_id: String, reason: String },

    #[error("resource limit exceeded: {resource}")]
    ResourceLimitExceeded { resource: String },

    #[error("event channel lagged; dropped {count} events")]
    EventChannelLagged { count: u64 },

    #[error("shutdown in progress")]
    ShuttingDown,

    #[error(transparent)]
    Io(#[from] io::Error),
}

impl ZenithError {
    /// Returns `true` if the error indicates a transient condition worth retrying.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Network(NetworkError::ConnectionTimeout { .. })
                | Self::Network(NetworkError::Io(_))
                | Self::Storage(StorageError::BackendUnavailable(_))
                | Self::System(SystemError::EventChannelLagged { .. })
        )
    }
}
