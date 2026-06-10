//! Storage configuration.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use zenith_core::ByteSize;

/// Local storage layout settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageConfig {
    /// Root directory for chunk files.
    pub data_dir: PathBuf,
    /// Maximum bytes per chunk.
    pub max_chunk_bytes: ByteSize,
}

impl StorageConfig {
    #[must_use]
    pub fn new(data_dir: impl Into<PathBuf>, max_chunk_bytes: ByteSize) -> Self {
        Self {
            data_dir: data_dir.into(),
            max_chunk_bytes,
        }
    }

    #[must_use]
    pub fn chunks_dir(&self) -> PathBuf {
        self.data_dir.join("chunks")
    }

    /// Ensures the chunk directory exists.
    pub async fn ensure_dirs(&self) -> std::io::Result<()> {
        tokio::fs::create_dir_all(self.chunks_dir()).await
    }
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self::new(
            "data/storage",
            zenith_core::ResourceLimits::default().max_chunk_bytes,
        )
    }
}
