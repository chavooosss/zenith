//! Chunk-based local storage for Zenith nodes.

#![deny(missing_debug_implementations)]

mod chunk;
mod config;
pub mod erasure;
mod manager;
mod store;

pub use config::StorageConfig;
pub use erasure::{
    decode as erasure_decode, encode as erasure_encode, ErasureDecoder, ErasureEncoder,
    ErasureError, ErasureSet, DATA_SHARDS, PARITY_SHARDS, TOTAL_SHARDS,
};
pub use manager::ChunkManager;
pub use store::{ChunkStore, LocalChunkStore, SharedChunkStore};

use std::sync::Arc;

use zenith_core::{EventBus, NodeId, Result};
use zenith_system::SystemMetrics;

/// Builds a local chunk manager with the default filesystem backend.
pub async fn local_manager(
    config: StorageConfig,
    events: EventBus,
    node_id: NodeId,
    metrics: Option<Arc<SystemMetrics>>,
) -> Result<Arc<ChunkManager>> {
    config
        .ensure_dirs()
        .await
        .map_err(|e| zenith_core::ZenithError::Storage(zenith_core::StorageError::Io(e)))?;
    let store: SharedChunkStore = Arc::new(LocalChunkStore::new(config));
    Ok(ChunkManager::new(store, events, node_id, metrics))
}
