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
use zenith_consensus::{Result, SnapshotSink, SnapshotSource, StateSnapshot};
use zenith_system::{KvRestore, KvStore};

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
    async fn capture_into(&self, sink: &mut dyn SnapshotSink) -> Result<()> {
        // Satırları önce topla, sonra yaz: `snapshot_lines` KV kilidini
        // tutarken çalışır ve sink'e yazmak `.await` gerektirir — kilidi
        // await boyunca elde tutmak yazmaları bloklardı.
        //
        // Biriktirilen şey satır satır üretildiği için, tek bir dev
        // `Vec<u8>` serileştirmesine göre tepe bellek çok daha düşük kalır.
        let mut lines: Vec<Vec<u8>> = Vec::new();
        let count = self
            .store
            .snapshot_lines(
                |line| -> std::result::Result<(), std::convert::Infallible> {
                    lines.push(line.to_vec());
                    Ok(())
                },
            )
            .await
            .unwrap_or(0);

        let mut bytes = 0usize;
        for line in lines {
            bytes += line.len();
            sink.write_chunk(&line).await?;
        }
        info!(bytes, keys = count, "kv durum fotoğrafı alındı");
        Ok(())
    }

    async fn restore_from(&self, src: &mut dyn SnapshotSource) -> Result<()> {
        let mut builder = KvRestore::new();
        let mut bytes = 0usize;

        while let Some(chunk) = src.read_chunk().await? {
            bytes += chunk.len();
            if let Err(e) = builder.push_bytes(&chunk) {
                // Fotoğraf uygulanamadıysa bu node'un durumu lider ile
                // ayrışmış demektir; sessiz kalmak yanlış cevap vermeye yol
                // açar, bu yüzden görünür seviyede uyarılır.
                warn!(
                    error = %e,
                    "kv fotoğrafı uygulanamadı — bu node'un durumu küme ile ayrışmış olabilir"
                );
                return Ok(());
            }
        }

        if let Err(e) = builder.finish() {
            warn!(
                error = %e,
                "kv fotoğrafı uygulanamadı — bu node'un durumu küme ile ayrışmış olabilir"
            );
            return Ok(());
        }

        let count = self.store.apply_restore(builder).await;
        info!(keys = count, bytes, "kv durumu fotoğraftan geri yüklendi");
        Ok(())
    }
}
