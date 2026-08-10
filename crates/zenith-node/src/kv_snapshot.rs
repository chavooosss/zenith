//! KV durum makinesini Raft'ın fotoğraf arayüzüne bağlar.
//!
//! Raft, uygulamanın durumunu bilmez — yalnızca komutları sıraya koyar.
//! Compaction sırasında eski log entry'leri silinir; o noktadan geride kalmış
//! bir node'un yetişebilmesi için ona tek tek entry değil, durumun tamamının
//! fotoğrafı gönderilir (Raft §7).
//!
//! Bu modül o köprüyü kurar: `KvStore` ↔ `StateSnapshot`.
//!
//! Sarmalayıcı bir tip gerekiyor çünkü hem trait (`zenith-consensus`) hem tip
//! (`zenith-system`) bu crate'e yabancı — Rust'ın orphan kuralı doğrudan
//! implementasyona izin vermez.

use std::sync::Arc;

use async_trait::async_trait;
use tracing::{info, warn};
use zenith_consensus::StateSnapshot;
use zenith_system::KvStore;

/// `KvStore`'u Raft'ın fotoğraf arayüzüne bağlayan sarmalayıcı.
#[derive(Debug)]
pub struct KvSnapshot {
    store: Arc<KvStore>,
}

impl KvSnapshot {
    #[must_use]
    pub fn new(store: Arc<KvStore>) -> Arc<Self> {
        Arc::new(Self { store })
    }
}

#[async_trait]
impl StateSnapshot for KvSnapshot {
    async fn capture(&self) -> Vec<u8> {
        // `.await` çağrılarını makro dışında topla: tracing makrosunun içinde
        // await kullanmak future'ı `Send` olmaktan çıkarır.
        let data = self.store.snapshot().await;
        let keys = self.store.count().await;
        info!(bytes = data.len(), keys, "kv durum fotoğrafı alındı");
        data
    }

    async fn restore(&self, data: &[u8]) {
        match self.store.restore_snapshot(data).await {
            Ok(count) => {
                info!(keys = count, "kv durumu fotoğraftan geri yüklendi");
            }
            Err(e) => {
                // Fotoğraf uygulanamadıysa bu node'un durumu lider ile
                // ayrışmış demektir; sessiz kalmak yanlış cevap vermeye yol
                // açar, bu yüzden görünür seviyede uyarılır.
                warn!(
                    error = %e,
                    "kv fotoğrafı uygulanamadı — bu node'un durumu küme ile ayrışmış olabilir"
                );
            }
        }
    }
}
