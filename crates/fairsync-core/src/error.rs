use thiserror::Error;

/// Unified error type for all FairSync core operations.
#[derive(Debug, Error)]
pub enum FairSyncError {
    #[error("I/O error at {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    #[error("Database error: {0}")]
    Database(#[from] rusqlite::Error),

    #[error("HTTP/Network error: {0}")]
    Network(#[from] reqwest::Error),

    #[error("Rate limited by remote provider (retry after {retry_after_secs:?}s): {message}")]
    RateLimited {
        retry_after_secs: Option<u64>,
        message: String,
    },

    #[error("Authentication error: {0}")]
    Auth(String),

    #[error("Invalid path or configuration: {0}")]
    InvalidConfig(String),

    #[error("Operation cancelled by user")]
    Cancelled,

    #[error("Remote API error ({status}): {message}")]
    RemoteApi { status: u16, message: String },
}

pub type Result<T> = std::result::Result<T, FairSyncError>;

impl FairSyncError {
    pub fn io(path: impl Into<String>, source: std::io::Error) -> Self {
        Self::Io {
            path: path.into(),
            source,
        }
    }

    /// Returns true if the error is transient and safe to retry with backoff.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::RateLimited { .. } => true,
            Self::Network(err) => err.is_timeout() || err.is_connect() || err.is_request(),
            Self::RemoteApi { status, .. } => *status == 429 || (500..600).contains(status),
            Self::Io { source, .. } => matches!(
                source.kind(),
                std::io::ErrorKind::Interrupted
                    | std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::WouldBlock
            ),
            _ => false,
        }
    }
}
