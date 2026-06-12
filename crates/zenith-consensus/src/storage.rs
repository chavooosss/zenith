//! Raft persistent storage — term, vote, log kalıcılığı.
//!
//! Raft güvenliği şu üç şeyin crash'ten önce diske yazılmasını gerektirir:
//!   1. current_term
//!   2. voted_for
//!   3. log entries
//!
//! `RaftStorage` trait'i bu sorumluluğu soyutlar.
//! `FileRaftStorage` JSON tabanlı basit bir implementasyondur.

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::fs;
use tracing::debug;

use crate::errors::{ConsensusError, Result};
use crate::log::LogEntry;
use zenith_core::NodeId;

// ---------------------------------------------------------------------------
// Persisted data shapes
// ---------------------------------------------------------------------------

/// Diske yazılan Raft hard state.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct HardState {
    pub current_term: u64,
    pub voted_for: Option<NodeId>,
}

/// Diske yazılan Raft snapshot metadatası (şimdilik log prefix).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SnapshotMeta {
    /// Snapshot'ın kapsadığı son log index.
    pub last_included_index: u64,
    /// Snapshot'ın kapsadığı son log term.
    pub last_included_term: u64,
}

/// Tam persisted Raft durumu (tek dosyada tutulur).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PersistedRaftState {
    hard_state: HardState,
    log: Vec<LogEntry>,
    snapshot_meta: SnapshotMeta,
}

// ---------------------------------------------------------------------------
// Trait
// ---------------------------------------------------------------------------

/// Raft persistence arayüzü.
#[async_trait]
pub trait RaftStorage: Send + Sync + 'static {
    /// Hard state'i (term + vote) oku.
    async fn load_hard_state(&self) -> Result<HardState>;

    /// Hard state'i kaydet — her RPC yanıtından ÖNCE çağrılmalı.
    async fn save_hard_state(&mut self, hs: &HardState) -> Result<()>;

    /// Log entry'lerini oku.
    async fn load_log(&self) -> Result<Vec<LogEntry>>;

    /// Log entry'si ekle (append-only).
    async fn append_log_entries(&mut self, entries: &[LogEntry]) -> Result<()>;

    /// Log'u verilen index'e kadar kes (truncate).
    async fn truncate_log(&mut self, from_index: u64) -> Result<()>;

    /// Snapshot meta'sını yükle.
    async fn load_snapshot_meta(&self) -> Result<SnapshotMeta>;

    /// Snapshot meta'sını kaydet.
    async fn save_snapshot_meta(&mut self, meta: &SnapshotMeta) -> Result<()>;

    /// Snapshot verisini diske yaz.
    async fn save_snapshot_data(&mut self, data: &[u8]) -> Result<()>;

    /// Snapshot verisini diskten oku (yoksa boş Vec).
    async fn load_snapshot_data(&self) -> Result<Vec<u8>>;

    /// Snapshot'tan önceki log entry'lerini sil (compaction).
    async fn compact_log(&mut self, through_index: u64) -> Result<()>;
}

// ---------------------------------------------------------------------------
// In-memory (test) implementasyonu
// ---------------------------------------------------------------------------

/// Test ve geliştirme için in-memory storage.
#[derive(Debug, Default)]
pub struct MemoryStorage {
    state: PersistedRaftState,
    snapshot_data: Vec<u8>,
}

impl MemoryStorage {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl RaftStorage for MemoryStorage {
    async fn load_hard_state(&self) -> Result<HardState> {
        Ok(self.state.hard_state.clone())
    }

    async fn save_hard_state(&mut self, hs: &HardState) -> Result<()> {
        self.state.hard_state = hs.clone();
        Ok(())
    }

    async fn load_log(&self) -> Result<Vec<LogEntry>> {
        Ok(self.state.log.clone())
    }

    async fn append_log_entries(&mut self, entries: &[LogEntry]) -> Result<()> {
        self.state.log.extend_from_slice(entries);
        Ok(())
    }

    async fn truncate_log(&mut self, from_index: u64) -> Result<()> {
        // from_index 1-tabanlı; entries 0-tabanlı array.
        let pos = from_index.saturating_sub(1) as usize;
        self.state.log.truncate(pos);
        Ok(())
    }

    async fn load_snapshot_meta(&self) -> Result<SnapshotMeta> {
        Ok(self.state.snapshot_meta.clone())
    }

    async fn save_snapshot_meta(&mut self, meta: &SnapshotMeta) -> Result<()> {
        self.state.snapshot_meta = meta.clone();
        Ok(())
    }

    async fn save_snapshot_data(&mut self, data: &[u8]) -> Result<()> {
        self.snapshot_data = data.to_vec();
        Ok(())
    }

    async fn load_snapshot_data(&self) -> Result<Vec<u8>> {
        Ok(self.snapshot_data.clone())
    }

    async fn compact_log(&mut self, through_index: u64) -> Result<()> {
        self.state.log.retain(|e| e.index > through_index);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// File-based implementasyon
// ---------------------------------------------------------------------------

/// Dosya tabanlı Raft storage.
///
/// Tüm state tek bir JSON dosyasında tutulur: `<dir>/raft-state.json`
/// Yazma atomic değil (rename trick yok) — production'da WAL gerekir.
/// Şimdilik correctness için yeterli.
#[derive(Debug)]
pub struct FileRaftStorage {
    path: PathBuf,
    /// In-memory cache — her işlemde diskten okuma yapmaktan kaçınmak için.
    cached: PersistedRaftState,
}

impl FileRaftStorage {
    /// Verilen dizinde storage oluşturur/açar.
    pub async fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref();
        fs::create_dir_all(dir)
            .await
            .map_err(|e| ConsensusError::Internal(format!("storage dir oluşturulamadı: {e}")))?;

        let path = dir.join("raft-state.json");

        let cached = if path.exists() {
            let bytes = fs::read(&path)
                .await
                .map_err(|e| ConsensusError::Internal(format!("raft-state.json okunamadı: {e}")))?;
            serde_json::from_slice(&bytes).map_err(|e| {
                ConsensusError::Internal(format!("raft-state.json parse edilemedi: {e}"))
            })?
        } else {
            debug!(path = %path.display(), "yeni raft storage başlatılıyor");
            PersistedRaftState::default()
        };

        Ok(Self { path, cached })
    }

    /// Cache'i diske yazar.
    async fn flush(&self) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(&self.cached).map_err(|e| {
            ConsensusError::Internal(format!("raft state serialize edilemedi: {e}"))
        })?;

        // Atomic write: temp dosyaya yaz, sonra rename.
        let tmp = self.path.with_extension("json.tmp");
        fs::write(&tmp, &bytes).await.map_err(|e| {
            ConsensusError::Internal(format!("raft state geçici dosyaya yazılamadı: {e}"))
        })?;
        fs::rename(&tmp, &self.path)
            .await
            .map_err(|e| ConsensusError::Internal(format!("raft state rename başarısız: {e}")))?;

        Ok(())
    }
}

#[async_trait]
impl RaftStorage for FileRaftStorage {
    async fn load_hard_state(&self) -> Result<HardState> {
        Ok(self.cached.hard_state.clone())
    }

    async fn save_hard_state(&mut self, hs: &HardState) -> Result<()> {
        if self.cached.hard_state == *hs {
            return Ok(());
        }
        self.cached.hard_state = hs.clone();
        self.flush().await
    }

    async fn load_log(&self) -> Result<Vec<LogEntry>> {
        Ok(self.cached.log.clone())
    }

    async fn append_log_entries(&mut self, entries: &[LogEntry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        self.cached.log.extend_from_slice(entries);
        self.flush().await
    }

    async fn truncate_log(&mut self, from_index: u64) -> Result<()> {
        let pos = from_index.saturating_sub(1) as usize;
        if pos >= self.cached.log.len() {
            return Ok(());
        }
        self.cached.log.truncate(pos);
        self.flush().await
    }

    async fn load_snapshot_meta(&self) -> Result<SnapshotMeta> {
        Ok(self.cached.snapshot_meta.clone())
    }

    async fn save_snapshot_meta(&mut self, meta: &SnapshotMeta) -> Result<()> {
        self.cached.snapshot_meta = meta.clone();
        self.flush().await
    }

    async fn save_snapshot_data(&mut self, data: &[u8]) -> Result<()> {
        let snap_path = self.path.with_extension("snapshot");
        tokio::fs::write(&snap_path, data)
            .await
            .map_err(|e| ConsensusError::Storage(format!("snapshot write failed: {e}")))?;
        Ok(())
    }

    async fn load_snapshot_data(&self) -> Result<Vec<u8>> {
        let snap_path = self.path.with_extension("snapshot");
        match tokio::fs::read(&snap_path).await {
            Ok(data) => Ok(data),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(ConsensusError::Storage(format!(
                "snapshot read failed: {e}"
            )))?,
        }
    }

    async fn compact_log(&mut self, through_index: u64) -> Result<()> {
        let before = self.cached.log.len();
        self.cached.log.retain(|e| e.index > through_index);
        if self.cached.log.len() != before {
            self.flush().await?;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Yardımcı: storage'dan RaftLog yükle
// ---------------------------------------------------------------------------

/// Bir storage backend'den `RaftLog` yükler.
///
/// Node başlangıcında çağrılır.
pub async fn load_raft_log_from_storage(storage: &impl RaftStorage) -> Result<crate::log::RaftLog> {
    let entries = storage.load_log().await?;
    let mut log = crate::log::RaftLog::new();
    log.restore(entries);
    Ok(log)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use zenith_core::NodeId;

    #[tokio::test]
    async fn memory_storage_hard_state_roundtrip() {
        let mut s = MemoryStorage::new();
        let hs = HardState {
            current_term: 5,
            voted_for: Some(NodeId::new()),
        };
        s.save_hard_state(&hs).await.unwrap();
        let loaded = s.load_hard_state().await.unwrap();
        assert_eq!(loaded, hs);
    }

    #[tokio::test]
    async fn memory_storage_log_append_and_truncate() {
        let mut s = MemoryStorage::new();
        let entries = vec![
            LogEntry {
                term: 1,
                index: 1,
                command: b"a".to_vec(),
            },
            LogEntry {
                term: 1,
                index: 2,
                command: b"b".to_vec(),
            },
            LogEntry {
                term: 2,
                index: 3,
                command: b"c".to_vec(),
            },
        ];
        s.append_log_entries(&entries).await.unwrap();

        let loaded = s.load_log().await.unwrap();
        assert_eq!(loaded.len(), 3);

        // index=3'ten kes (pos=2 → entries[0..2] kalır)
        s.truncate_log(3).await.unwrap();
        let loaded = s.load_log().await.unwrap();
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[1].command, b"b");
    }

    #[tokio::test]
    async fn file_storage_persists_across_open() {
        let dir = tempfile::tempdir().unwrap();
        let node_id = NodeId::new();

        {
            let mut s = FileRaftStorage::open(dir.path()).await.unwrap();
            s.save_hard_state(&HardState {
                current_term: 7,
                voted_for: Some(node_id),
            })
            .await
            .unwrap();

            s.append_log_entries(&[LogEntry {
                term: 7,
                index: 1,
                command: b"cmd".to_vec(),
            }])
            .await
            .unwrap();
        }

        // Yeni instance aç — disk'ten yüklemeli.
        {
            let s = FileRaftStorage::open(dir.path()).await.unwrap();
            let hs = s.load_hard_state().await.unwrap();
            assert_eq!(hs.current_term, 7);
            assert_eq!(hs.voted_for, Some(node_id));

            let log = s.load_log().await.unwrap();
            assert_eq!(log.len(), 1);
            assert_eq!(log[0].command, b"cmd");
        }
    }
}
