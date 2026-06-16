//! Distributed key-value store — Raft-replicated.
//!
//! Tüm yazma işlemleri (Put/Delete) Raft propose üzerinden geçer.
//! Commit edildikten sonra lokal HashMap'e uygulanır.
//! Okuma işlemleri lokal HashMap'ten yapılır.

use std::collections::HashMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, RwLock};
use tracing::debug;

/// KV store'da yapılabilecek işlemler — Raft log entry olarak serialize edilir.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum KvCommand {
    Put { key: String, value: Vec<u8> },
    Delete { key: String },
}

impl KvCommand {
    /// Raft propose için serialize et.
    pub fn encode(&self) -> Vec<u8> {
        // Prefix: "kv:" ile başlar — diğer Raft komutlarından ayırt etmek için.
        let mut buf = b"kv:".to_vec();
        buf.extend(serde_json::to_vec(self).unwrap_or_default());
        buf
    }

    /// Raft commit'ten gelen veriyi decode et.
    pub fn decode(data: &[u8]) -> Option<Self> {
        let prefix = b"kv:";
        if data.len() <= prefix.len() || &data[..prefix.len()] != prefix {
            return None;
        }
        serde_json::from_slice(&data[prefix.len()..]).ok()
    }
}

/// KV entry — değer + metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KvEntry {
    pub key: String,
    pub value: Vec<u8>,
    /// Kaçıncı Raft index'te yazıldı.
    pub revision: u64,
    /// Yazılma zamanı (epoch ms).
    pub created_at: u64,
}

/// KV değişiklik event'i — WATCH için.
#[derive(Debug, Clone)]
pub enum KvEvent {
    Put {
        key: String,
        value: Vec<u8>,
        revision: u64,
    },
    Delete {
        key: String,
        revision: u64,
    },
}

/// Distributed key-value store.
#[derive(Debug)]
pub struct KvStore {
    data: RwLock<HashMap<String, KvEntry>>,
    event_tx: broadcast::Sender<KvEvent>,
}

impl KvStore {
    /// Yeni boş KV store oluştur.
    #[must_use]
    pub fn new() -> Arc<Self> {
        let (event_tx, _) = broadcast::channel(256);
        Arc::new(Self {
            data: RwLock::new(HashMap::new()),
            event_tx,
        })
    }

    /// Key ve value validasyonu.
    ///
    /// Kurallar:
    /// - Key: max 256 byte, boş olamaz, kontrol karakteri içeremez
    /// - Value: max 1MB (1_048_576 byte)
    pub fn validate(key: &str, value: &[u8]) -> Result<(), String> {
        if key.is_empty() {
            return Err("key cannot be empty".to_string());
        }
        if key.len() > 256 {
            return Err(format!("key too long ({} bytes, max 256)", key.len()));
        }
        if key.chars().any(|c| c.is_control()) {
            return Err("key contains control characters".to_string());
        }
        if value.len() > 1_048_576 {
            return Err(format!("value too large ({} bytes, max 1MB)", value.len()));
        }
        Ok(())
    }

    /// Raft commit sonrası komutu uygula.
    pub async fn apply(&self, cmd: &KvCommand, revision: u64) {
        match cmd {
            KvCommand::Put { key, value } => {
                let entry = KvEntry {
                    key: key.clone(),
                    value: value.clone(),
                    revision,
                    created_at: zenith_core::now_epoch_millis(),
                };
                self.data.write().await.insert(key.clone(), entry);
                let _ = self.event_tx.send(KvEvent::Put {
                    key: key.clone(),
                    value: value.clone(),
                    revision,
                });
                debug!(%key, revision, "kv: put applied");
            }
            KvCommand::Delete { key } => {
                self.data.write().await.remove(key);
                let _ = self.event_tx.send(KvEvent::Delete {
                    key: key.clone(),
                    revision,
                });
                debug!(%key, revision, "kv: delete applied");
            }
        }
    }

    /// Key'e göre değer oku.
    pub async fn get(&self, key: &str) -> Option<KvEntry> {
        self.data.read().await.get(key).cloned()
    }

    /// Tüm key'leri listele (opsiyonel prefix filtre).
    pub async fn list(&self, prefix: Option<&str>) -> Vec<KvEntry> {
        let data = self.data.read().await;
        match prefix {
            Some(p) => data
                .values()
                .filter(|e| e.key.starts_with(p))
                .cloned()
                .collect(),
            None => data.values().cloned().collect(),
        }
    }

    /// Toplam entry sayısı.
    pub async fn count(&self) -> usize {
        self.data.read().await.len()
    }

    /// Değişiklik event'lerine abone ol (WATCH).
    pub fn subscribe(&self) -> broadcast::Receiver<KvEvent> {
        self.event_tx.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn put_and_get() {
        let store = KvStore::new();
        let cmd = KvCommand::Put {
            key: "name".into(),
            value: b"zenith".to_vec(),
        };
        store.apply(&cmd, 1).await;
        let entry = store.get("name").await.unwrap();
        assert_eq!(entry.value, b"zenith");
        assert_eq!(entry.revision, 1);
    }

    #[tokio::test]
    async fn delete_removes_key() {
        let store = KvStore::new();
        store
            .apply(
                &KvCommand::Put {
                    key: "x".into(),
                    value: b"1".to_vec(),
                },
                1,
            )
            .await;
        assert!(store.get("x").await.is_some());
        store.apply(&KvCommand::Delete { key: "x".into() }, 2).await;
        assert!(store.get("x").await.is_none());
    }

    #[tokio::test]
    async fn list_with_prefix() {
        let store = KvStore::new();
        store
            .apply(
                &KvCommand::Put {
                    key: "config/db".into(),
                    value: b"pg".to_vec(),
                },
                1,
            )
            .await;
        store
            .apply(
                &KvCommand::Put {
                    key: "config/cache".into(),
                    value: b"redis".to_vec(),
                },
                2,
            )
            .await;
        store
            .apply(
                &KvCommand::Put {
                    key: "secret/token".into(),
                    value: b"abc".to_vec(),
                },
                3,
            )
            .await;

        let configs = store.list(Some("config/")).await;
        assert_eq!(configs.len(), 2);
        let all = store.list(None).await;
        assert_eq!(all.len(), 3);
    }

    #[tokio::test]
    async fn encode_decode_roundtrip() {
        let cmd = KvCommand::Put {
            key: "test".into(),
            value: b"data".to_vec(),
        };
        let encoded = cmd.encode();
        let decoded = KvCommand::decode(&encoded).unwrap();
        match decoded {
            KvCommand::Put { key, value } => {
                assert_eq!(key, "test");
                assert_eq!(value, b"data");
            }
            _ => panic!("wrong variant"),
        }
    }

    #[tokio::test]
    async fn non_kv_data_returns_none() {
        assert!(KvCommand::decode(b"task:something").is_none());
        assert!(KvCommand::decode(b"").is_none());
    }

    #[tokio::test]
    async fn watch_receives_events() {
        let store = KvStore::new();
        let mut rx = store.subscribe();

        store
            .apply(
                &KvCommand::Put {
                    key: "k".into(),
                    value: b"v".to_vec(),
                },
                1,
            )
            .await;

        match rx.recv().await.unwrap() {
            KvEvent::Put { key, revision, .. } => {
                assert_eq!(key, "k");
                assert_eq!(revision, 1);
            }
            _ => panic!("expected Put event"),
        }
    }
}
