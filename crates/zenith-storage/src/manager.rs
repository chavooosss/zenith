//! High-level chunk API with limits and event emission.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use zenith_core::{
    now_epoch_millis, ChunkKey, ChunkMetadata, EventBus, NodeId, Result, SequenceNumber,
    StorageEvent,
};

use crate::store::SharedChunkStore;
use zenith_system::SystemMetrics;

/// Veri baytlarından deterministik bir `ChunkKey` türetir (SHA-256 → UUID).
/// Aynı içerik her zaman aynı key'i verir; deduplication mümkün olur.
fn key_from_data(data: &[u8]) -> ChunkKey {
    let hash = Sha256::digest(data);
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hash[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    ChunkKey(uuid::Uuid::from_bytes(bytes))
}

/// Per-key mutex tablosu — aynı key için eş zamanlı yazmaları engeller.
#[derive(Debug, Default)]
struct WriteLocks {
    locks: Mutex<HashMap<ChunkKey, Arc<Mutex<()>>>>,
}

impl WriteLocks {
    /// Verilen key için mutex döner; yoksa oluşturur.
    async fn acquire(&self, key: ChunkKey) -> Arc<Mutex<()>> {
        let mut map = self.locks.lock().await;
        Arc::clone(map.entry(key).or_insert_with(|| Arc::new(Mutex::new(()))))
    }

    /// Key için tutulan mutex'i tablodan temizler.
    async fn release(&self, key: ChunkKey) {
        let mut map = self.locks.lock().await;
        // Başka kimse beklemiyorsa (strong count == 1, sadece tablo tutuyor) sil.
        if let Some(lock) = map.get(&key) {
            if Arc::strong_count(lock) == 1 {
                map.remove(&key);
            }
        }
    }
}

/// Coordinates chunk operations and publishes storage events.
pub struct ChunkManager {
    store: SharedChunkStore,
    events: EventBus,
    node_id: NodeId,
    metrics: Option<Arc<SystemMetrics>>,
    sequence: AtomicU64,
    write_locks: WriteLocks,
}

impl std::fmt::Debug for ChunkManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkManager")
            .field("node_id", &self.node_id)
            .finish_non_exhaustive()
    }
}

impl ChunkManager {
    #[must_use]
    pub fn new(
        store: SharedChunkStore,
        events: EventBus,
        node_id: NodeId,
        metrics: Option<Arc<SystemMetrics>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            events,
            node_id,
            metrics,
            sequence: AtomicU64::new(0),
            write_locks: WriteLocks::default(),
        })
    }

    /// Depolama metriklerini diskteki gerçek durumdan yeniden kurar.
    ///
    /// AÇILIŞTA ÇAĞRILMALI. Metrikler yalnızca yazma/silme anında
    /// güncelleniyordu; yeniden başlatılan bir node, diskinde parçalar
    /// dururken "0 parça, 0 bayt" bildiriyordu. Panel de o node'u boş
    /// gösteriyordu.
    pub async fn refresh_metrics(&self) {
        self.refresh_storage_metrics().await;
    }

    async fn refresh_storage_metrics(&self) {
        let Some(metrics) = &self.metrics else {
            return;
        };
        if let Ok(chunks) = self.store.list().await {
            let count = chunks.len() as u64;
            let bytes: u64 = chunks.iter().map(|c| c.size).sum();
            metrics.set_chunks_stored(count);
            metrics.set_bytes_stored(bytes);
        }
    }

    fn next_sequence(&self) -> SequenceNumber {
        self.sequence.fetch_add(1, Ordering::SeqCst)
    }

    /// Veriyi içeriğinin hash'inden türetilen key ile saklar.
    /// Aynı veri zaten varsa mevcut metadata'yı döner (deduplication).
    /// Eş zamanlı aynı key yazmaları serialize edilir.
    pub async fn store(&self, data: Bytes) -> Result<ChunkMetadata> {
        let key = key_from_data(&data);
        let lock = self.write_locks.acquire(key).await;
        let _guard = lock.lock().await;

        let result = if self.store.exists(key).await? {
            self.store.metadata(key).await
        } else {
            let seq = self.next_sequence();
            let meta = self.store.put(key, data, seq).await?;
            self.events
                .publish_typed(StorageEvent::ChunkStored {
                    key: meta.key,
                    size: meta.size,
                    node_id: self.node_id,
                    at: now_epoch_millis(),
                })
                .map(|_| ())?;
            self.refresh_storage_metrics().await;
            Ok(meta)
        };

        self.write_locks.release(key).await;
        result
    }

    /// Veriyi belirtilen key ile saklar.
    /// Key zaten varsa `ChunkAlreadyExists` hatası döner.
    /// Eş zamanlı aynı key yazmaları serialize edilir.
    pub async fn put(&self, key: ChunkKey, data: Bytes) -> Result<ChunkMetadata> {
        let lock = self.write_locks.acquire(key).await;
        let _guard = lock.lock().await;

        if self.store.exists(key).await? {
            self.write_locks.release(key).await;
            return Err(zenith_core::ZenithError::Storage(
                zenith_core::StorageError::ChunkAlreadyExists {
                    key: key.to_string(),
                },
            ));
        }

        let seq = self.next_sequence();
        let meta = self.store.put(key, data, seq).await?;
        self.events
            .publish_typed(StorageEvent::ChunkStored {
                key: meta.key,
                size: meta.size,
                node_id: self.node_id,
                at: now_epoch_millis(),
            })
            .map(|_| ())?;
        self.refresh_storage_metrics().await;
        self.write_locks.release(key).await;
        Ok(meta)
    }

    /// Reads a chunk by key.
    pub async fn get(&self, key: ChunkKey) -> Result<Bytes> {
        self.store.get(key).await
    }

    /// Deletes a chunk and emits an event.
    pub async fn delete(&self, key: ChunkKey) -> Result<()> {
        self.store.delete(key).await?;
        self.events
            .publish_typed(StorageEvent::ChunkDeleted {
                key,
                node_id: self.node_id,
                at: now_epoch_millis(),
            })
            .map(|_| ())?;
        self.refresh_storage_metrics().await;
        Ok(())
    }

    /// Returns chunk metadata.
    pub async fn metadata(&self, key: ChunkKey) -> Result<ChunkMetadata> {
        self.store.metadata(key).await
    }

    /// Lists all stored chunks.
    pub async fn list(&self) -> Result<Vec<ChunkMetadata>> {
        self.store.list().await
    }

    /// Bu parça bu node'da var mı?
    ///
    /// Veriyi okumaz — yalnızca metadata'ya bakar. Bir dosyanın kaç parçasının
    /// kümede yaşadığını sayarken parça başına veri okumak israf olurdu.
    pub async fn has(&self, key: ChunkKey) -> bool {
        self.store.metadata(key).await.is_ok()
    }

    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_data_produces_same_key() {
        let data = b"zenith test verisi";
        let key1 = key_from_data(data);
        let key2 = key_from_data(data);
        assert_eq!(key1, key2, "aynı veri her zaman aynı key'i vermeli");
    }

    #[test]
    fn different_data_produces_different_keys() {
        let key1 = key_from_data(b"veri A");
        let key2 = key_from_data(b"veri B");
        assert_ne!(key1, key2, "farklı veri farklı key vermeli");
    }

    #[test]
    fn empty_data_has_stable_key() {
        let key1 = key_from_data(b"");
        let key2 = key_from_data(b"");
        assert_eq!(key1, key2, "boş veri de kararlı key vermeli");
    }
}
