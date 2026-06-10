//! Chunk storage trait and local filesystem backend.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::fs;
use tokio::sync::Mutex;
use tracing::{debug, warn};
use zenith_core::{
    now_epoch_millis, ByteSize, ChunkKey, ChunkMetadata, Result, SequenceNumber, StorageError,
    ZenithError,
};

use crate::chunk::{self, chunk_dir, data_path, meta_path};
use crate::config::StorageConfig;

/// Async chunk persistence backend.
#[async_trait]
pub trait ChunkStore: Send + Sync {
    /// Stores bytes under `key`, creating or replacing the chunk.
    async fn put(
        &self,
        key: ChunkKey,
        data: Bytes,
        sequence: SequenceNumber,
    ) -> Result<ChunkMetadata>;

    /// Reads the full chunk payload.
    async fn get(&self, key: ChunkKey) -> Result<Bytes>;

    /// Removes a chunk if it exists.
    async fn delete(&self, key: ChunkKey) -> Result<()>;

    /// Returns metadata for an existing chunk.
    async fn metadata(&self, key: ChunkKey) -> Result<ChunkMetadata>;

    /// Returns `true` when the chunk exists on disk.
    async fn exists(&self, key: ChunkKey) -> Result<bool>;

    /// Lists all chunk metadata entries.
    async fn list(&self) -> Result<Vec<ChunkMetadata>>;
}

/// Filesystem-backed [`ChunkStore`].
#[derive(Debug)]
pub struct LocalChunkStore {
    config: StorageConfig,
    init: Mutex<bool>,
}

impl LocalChunkStore {
    #[must_use]
    pub fn new(config: StorageConfig) -> Self {
        Self {
            config,
            init: Mutex::new(false),
        }
    }

    async fn ensure_ready(&self) -> Result<()> {
        let mut guard = self.init.lock().await;
        if !*guard {
            self.config
                .ensure_dirs()
                .await
                .map_err(|e| ZenithError::Storage(StorageError::Io(e)))?;
            *guard = true;
        }
        Ok(())
    }

    fn validate_size(&self, size: usize) -> Result<()> {
        let max = self.config.max_chunk_bytes as usize;
        if size > max {
            return Err(ZenithError::Storage(StorageError::ChunkTooLarge {
                actual: size as u64,
                limit: self.config.max_chunk_bytes,
            }));
        }
        Ok(())
    }
}

#[async_trait]
impl ChunkStore for LocalChunkStore {
    async fn put(
        &self,
        key: ChunkKey,
        data: Bytes,
        sequence: SequenceNumber,
    ) -> Result<ChunkMetadata> {
        self.ensure_ready().await?;
        self.validate_size(data.len())?;

        let dir = chunk_dir(self.config.chunks_dir(), key);
        fs::create_dir_all(&dir).await.map_err(StorageError::Io)?;

        let meta = ChunkMetadata {
            key,
            size: data.len() as ByteSize,
            sequence,
            created_at: now_epoch_millis(),
            replica_count: 1,
        };

        fs::write(data_path(&dir), &data)
            .await
            .map_err(StorageError::Io)?;
        let json = serde_json::to_vec_pretty(&meta)
            .map_err(|e| ZenithError::Storage(StorageError::BackendUnavailable(e.to_string())))?;
        fs::write(meta_path(&dir), json)
            .await
            .map_err(StorageError::Io)?;

        debug!(%key, size = meta.size, "chunk stored");
        Ok(meta)
    }

    async fn get(&self, key: ChunkKey) -> Result<Bytes> {
        self.ensure_ready().await?;
        let path = data_path(chunk_dir(self.config.chunks_dir(), key));
        if !fs::try_exists(&path).await.map_err(StorageError::Io)? {
            return Err(ZenithError::Storage(StorageError::ChunkNotFound {
                key: key.to_string(),
            }));
        }
        let data = fs::read(&path).await.map_err(StorageError::Io)?;
        Ok(Bytes::from(data))
    }

    async fn delete(&self, key: ChunkKey) -> Result<()> {
        self.ensure_ready().await?;
        let dir = chunk_dir(self.config.chunks_dir(), key);
        if !fs::try_exists(&dir).await.map_err(StorageError::Io)? {
            return Err(ZenithError::Storage(StorageError::ChunkNotFound {
                key: key.to_string(),
            }));
        }
        fs::remove_dir_all(&dir).await.map_err(StorageError::Io)?;
        debug!(%key, "chunk deleted");
        Ok(())
    }

    async fn metadata(&self, key: ChunkKey) -> Result<ChunkMetadata> {
        self.ensure_ready().await?;
        let path = meta_path(chunk_dir(self.config.chunks_dir(), key));
        if !fs::try_exists(&path).await.map_err(StorageError::Io)? {
            return Err(ZenithError::Storage(StorageError::ChunkNotFound {
                key: key.to_string(),
            }));
        }
        let raw = fs::read(&path).await.map_err(StorageError::Io)?;
        serde_json::from_slice(&raw).map_err(|e| {
            ZenithError::Storage(StorageError::BackendUnavailable(format!(
                "corrupt metadata for {key}: {e}"
            )))
        })
    }

    async fn exists(&self, key: ChunkKey) -> Result<bool> {
        self.ensure_ready().await?;
        let path = data_path(chunk_dir(self.config.chunks_dir(), key));
        fs::try_exists(&path)
            .await
            .map_err(|e| ZenithError::Storage(StorageError::Io(e)))
    }

    async fn list(&self) -> Result<Vec<ChunkMetadata>> {
        self.ensure_ready().await?;
        let root = self.config.chunks_dir();
        let mut out = Vec::new();

        // İki seviyeli yapı: <root>/<prefix>/<uuid>/
        let mut prefix_dirs = fs::read_dir(&root).await.map_err(StorageError::Io)?;
        while let Some(prefix_entry) = prefix_dirs.next_entry().await.map_err(StorageError::Io)? {
            if !prefix_entry
                .file_type()
                .await
                .map_err(StorageError::Io)?
                .is_dir()
            {
                continue;
            }
            let mut chunk_dirs = fs::read_dir(prefix_entry.path())
                .await
                .map_err(StorageError::Io)?;
            while let Some(entry) = chunk_dirs.next_entry().await.map_err(StorageError::Io)? {
                if !entry.file_type().await.map_err(StorageError::Io)?.is_dir() {
                    continue;
                }
                let meta_file = entry.path().join(format!("chunk.{}", chunk::META_EXT));
                if !fs::try_exists(&meta_file).await.map_err(StorageError::Io)? {
                    continue;
                }
                let raw = fs::read(&meta_file).await.map_err(StorageError::Io)?;
                match serde_json::from_slice::<ChunkMetadata>(&raw) {
                    Ok(meta) => out.push(meta),
                    Err(e) => {
                        warn!(path = %meta_file.display(), error = %e, "skipping corrupt chunk metadata");
                    }
                }
            }
        }
        Ok(out)
    }
}

/// Shared reference to a chunk store.
pub type SharedChunkStore = Arc<dyn ChunkStore>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::StorageConfig;
    use bytes::Bytes;

    async fn temp_store() -> LocalChunkStore {
        let dir = tempfile::tempdir().expect("tempdir failed");
        let path = dir.keep();
        let config = StorageConfig::new(path.to_str().unwrap(), 8 * 1024 * 1024);
        LocalChunkStore::new(config)
    }

    #[tokio::test]
    async fn put_and_get_roundtrip() {
        let store = temp_store().await;
        let key = ChunkKey::new();
        let data = Bytes::from("merhaba zenith");

        store.put(key, data.clone(), 0).await.expect("put failed");
        let got = store.get(key).await.expect("get failed");
        assert_eq!(got, data);
    }

    #[tokio::test]
    async fn exists_returns_true_after_put() {
        let store = temp_store().await;
        let key = ChunkKey::new();
        assert!(!store.exists(key).await.expect("exists failed"));
        store
            .put(key, Bytes::from("veri"), 0)
            .await
            .expect("put failed");
        assert!(store.exists(key).await.expect("exists failed"));
    }

    #[tokio::test]
    async fn get_missing_chunk_returns_error() {
        let store = temp_store().await;
        let key = ChunkKey::new();
        let result = store.get(key).await;
        assert!(matches!(
            result,
            Err(ZenithError::Storage(StorageError::ChunkNotFound { .. }))
        ));
    }

    #[tokio::test]
    async fn delete_removes_chunk() {
        let store = temp_store().await;
        let key = ChunkKey::new();
        store
            .put(key, Bytes::from("silinecek"), 0)
            .await
            .expect("put failed");
        store.delete(key).await.expect("delete failed");
        assert!(!store.exists(key).await.expect("exists failed"));
    }

    #[tokio::test]
    async fn delete_missing_chunk_returns_error() {
        let store = temp_store().await;
        let key = ChunkKey::new();
        let result = store.delete(key).await;
        assert!(matches!(
            result,
            Err(ZenithError::Storage(StorageError::ChunkNotFound { .. }))
        ));
    }

    #[tokio::test]
    async fn list_returns_all_stored_chunks() {
        let store = temp_store().await;
        let key1 = ChunkKey::new();
        let key2 = ChunkKey::new();
        store
            .put(key1, Bytes::from("a"), 0)
            .await
            .expect("put failed");
        store
            .put(key2, Bytes::from("b"), 1)
            .await
            .expect("put failed");

        let list = store.list().await.expect("list failed");
        assert_eq!(list.len(), 2);
    }

    #[tokio::test]
    async fn chunk_too_large_is_rejected() {
        let dir = tempfile::tempdir().expect("tempdir failed").keep();
        let config = StorageConfig::new(dir.to_str().unwrap(), 10); // limit: 10 byte
        let store = LocalChunkStore::new(config);
        let result = store
            .put(ChunkKey::new(), Bytes::from("bu veri limitten büyük"), 0)
            .await;
        assert!(matches!(
            result,
            Err(ZenithError::Storage(StorageError::ChunkTooLarge { .. }))
        ));
    }

    #[tokio::test]
    async fn metadata_matches_stored_chunk() {
        let store = temp_store().await;
        let key = ChunkKey::new();
        let data = Bytes::from("metadata test");
        let meta = store.put(key, data.clone(), 5).await.expect("put failed");

        assert_eq!(meta.key, key);
        assert_eq!(meta.size, data.len() as u64);
        assert_eq!(meta.sequence, 5);
        assert_eq!(meta.replica_count, 1);
    }
}
