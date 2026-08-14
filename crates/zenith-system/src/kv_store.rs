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

/// Raft log entry'sinde KV komutunu işaretleyen etiket baytı.
///
/// Log formatı `[tag][payload]`. Farklı komut tipleri aynı log'da
/// yaşayabilsin diye tag var; bilinmeyen tag'ler apply sırasında yok sayılır.
pub const RAFT_TAG_KV: u8 = 0x01;

impl KvCommand {
    /// Raft propose için serialize et — `[0x01][json]`.
    ///
    /// DİKKAT: Bu fonksiyon Raft log formatının TEK tanımıdır. Eskiden burada
    /// `"kv:"` metin öneki kullanılıyordu ama üretimdeki propose/apply yolu
    /// 0x01 bayt etiketini yazıyordu; yani bu fonksiyon gerçekte hiç
    /// kullanılmıyor, sadece kendi testleri onu doğruluyordu. Biri KV yazması
    /// göndermek için bunu çağırsaydı apply tarafı etiketi tanımaz, komutu
    /// sessizce atardı — yazma kaybolurdu. Format tek yere alındı.
    pub fn encode(&self) -> Vec<u8> {
        let payload = serde_json::to_vec(self).unwrap_or_default();
        let mut buf = Vec::with_capacity(1 + payload.len());
        buf.push(RAFT_TAG_KV);
        buf.extend(payload);
        buf
    }

    /// Raft commit'ten gelen veriyi decode et.
    ///
    /// KV komutu değilse (başka tag ya da bozuk payload) `None`.
    pub fn decode(data: &[u8]) -> Option<Self> {
        match data.split_first() {
            Some((&RAFT_TAG_KV, payload)) => serde_json::from_slice(payload).ok(),
            _ => None,
        }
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

/// Akış hâlinde gelen fotoğrafı biriktiren yapı.
///
/// Kayıtlar satır satır eklenir; fotoğrafın metin hâli hiçbir zaman bütün
/// olarak bellekte durmaz. Doldurulduktan sonra
/// [`KvStore::apply_restore`] ile uygulanır.
///
/// **Eski biçim uyumluluğu:** bu sürümden önceki fotoğraflar tek bir JSON
/// dizisiydi. İlk anlamlı karakter `[` ise girdi o biçimde kabul edilir ve
/// bütün olarak çözülür (o durumda akış kazancı yoktur ama fotoğraf
/// okunabilir kalır).
#[derive(Debug, Default)]
pub struct KvRestore {
    entries: HashMap<String, KvEntry>,
    /// Eski biçim algılandıysa ham girdi burada birikir.
    legacy_buf: Option<Vec<u8>>,
    /// Henüz satır sonu görmemiş kısmi veri.
    partial: Vec<u8>,
}

impl KvRestore {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Fotoğraf akışından gelen bir parçayı işler.
    ///
    /// Parça sınırları satır sınırlarıyla hizalı olmak zorunda değildir;
    /// yarım kalan satır bir sonraki parçayla tamamlanır.
    pub fn push_bytes(&mut self, chunk: &[u8]) -> Result<(), String> {
        // Biçim tespiti: ilk anlamlı karakter.
        if self.legacy_buf.is_none() && self.entries.is_empty() && self.partial.is_empty() {
            if let Some(&first) = chunk.iter().find(|b| !b.is_ascii_whitespace()) {
                if first == b'[' {
                    self.legacy_buf = Some(Vec::new());
                }
            }
        }
        if let Some(buf) = &mut self.legacy_buf {
            buf.extend_from_slice(chunk);
            return Ok(());
        }

        self.partial.extend_from_slice(chunk);
        while let Some(pos) = self.partial.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = self.partial.drain(..=pos).collect();
            self.push_line(&line[..line.len() - 1])?;
        }
        Ok(())
    }

    fn push_line(&mut self, line: &[u8]) -> Result<(), String> {
        if line.iter().all(u8::is_ascii_whitespace) {
            return Ok(());
        }
        let entry: KvEntry = serde_json::from_slice(line)
            .map_err(|e| format!("kv fotoğraf satırı çözülemedi: {e}"))?;
        self.entries.insert(entry.key.clone(), entry);
        Ok(())
    }

    /// Akışın bittiğini bildirir — yarım kalan satır varsa işler.
    pub fn finish(&mut self) -> Result<usize, String> {
        if let Some(buf) = self.legacy_buf.take() {
            let entries: Vec<KvEntry> = serde_json::from_slice(&buf)
                .map_err(|e| format!("kv fotoğrafı (eski biçim) çözülemedi: {e}"))?;
            for entry in entries {
                self.entries.insert(entry.key.clone(), entry);
            }
            return Ok(self.entries.len());
        }
        if !self.partial.is_empty() {
            let tail = std::mem::take(&mut self.partial);
            self.push_line(&tail)?;
        }
        Ok(self.entries.len())
    }
}

/// Distributed key-value store.
///
/// İki modda çalışır:
/// - In-memory: `new()` — test ve geçici kullanım
/// - Persistent: `open(path)` — SQLite ile diske yazar
#[derive(Debug)]
pub struct KvStore {
    data: RwLock<HashMap<String, KvEntry>>,
    event_tx: broadcast::Sender<KvEvent>,
    /// SQLite bağlantısı (persistent mod).
    db: Option<std::sync::Mutex<rusqlite::Connection>>,
}

impl KvStore {
    /// Yeni boş KV store oluştur (in-memory — restart'ta kaybolur).
    #[must_use]
    pub fn new() -> Arc<Self> {
        let (event_tx, _) = broadcast::channel(256);
        Arc::new(Self {
            data: RwLock::new(HashMap::new()),
            event_tx,
            db: None,
        })
    }

    /// Persistent KV store aç — SQLite ile diske yazar.
    ///
    /// Mevcut veriler disk'ten yüklenir.
    /// Her put/delete otomatik olarak disk'e yazılır.
    pub fn open(path: &std::path::Path) -> Result<Arc<Self>, String> {
        let conn =
            rusqlite::Connection::open(path).map_err(|e| format!("kv sqlite open error: {e}"))?;

        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(|e| format!("kv pragma error: {e}"))?;

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS kv (
                key       TEXT PRIMARY KEY,
                value     BLOB NOT NULL,
                revision  INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL DEFAULT 0
            );",
        )
        .map_err(|e| format!("kv table create error: {e}"))?;

        // Mevcut verileri yükle.
        let mut data = HashMap::new();
        {
            let mut stmt = conn
                .prepare("SELECT key, value, revision, created_at FROM kv")
                .map_err(|e| format!("kv prepare error: {e}"))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(KvEntry {
                        key: row.get(0)?,
                        value: row.get(1)?,
                        revision: row.get(2)?,
                        created_at: row.get(3)?,
                    })
                })
                .map_err(|e| format!("kv query error: {e}"))?;
            for entry in rows.flatten() {
                data.insert(entry.key.clone(), entry);
            }
        }

        let count = data.len();
        tracing::info!(path = %path.display(), count, "kv store açıldı (persistent)");

        let (event_tx, _) = broadcast::channel(256);
        Ok(Arc::new(Self {
            data: RwLock::new(data),
            event_tx,
            db: Some(std::sync::Mutex::new(conn)),
        }))
    }

    /// SQLite'a yaz (varsa).
    fn persist_put(&self, key: &str, value: &[u8], revision: u64, created_at: u64) {
        if let Some(db) = &self.db {
            if let Ok(conn) = db.lock() {
                if let Err(e) = conn.execute(
                    "INSERT OR REPLACE INTO kv (key, value, revision, created_at) VALUES (?1, ?2, ?3, ?4)",
                    rusqlite::params![key, value, revision, created_at],
                ) {
                    tracing::warn!(key, error = %e, "kv persist_put diske yazamadı — bellek güncel, disk geride kaldı");
                }
            }
        }
    }

    /// SQLite'dan sil (varsa).
    fn persist_delete(&self, key: &str) {
        if let Some(db) = &self.db {
            if let Ok(conn) = db.lock() {
                if let Err(e) =
                    conn.execute("DELETE FROM kv WHERE key = ?1", rusqlite::params![key])
                {
                    tracing::warn!(key, error = %e, "kv persist_delete diske yazamadı — kayıt bellekten silindi, diskte kalabilir");
                }
            }
        }
    }

    /// Key ve value validasyonu.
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
                let created_at = zenith_core::now_epoch_millis();
                let entry = KvEntry {
                    key: key.clone(),
                    value: value.clone(),
                    revision,
                    created_at,
                };
                self.data.write().await.insert(key.clone(), entry);
                self.persist_put(key, value, revision, created_at);
                let _ = self.event_tx.send(KvEvent::Put {
                    key: key.clone(),
                    value: value.clone(),
                    revision,
                });
                debug!(%key, revision, "kv: put applied");
            }
            KvCommand::Delete { key } => {
                self.data.write().await.remove(key);
                self.persist_delete(key);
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
    /// Tüm durumu serileştirir — Raft fotoğrafı (snapshot) için.
    ///
    /// Compaction sırasında log kırpılmadan önce alınır ve çok geride kalmış
    /// node'lara gönderilir.
    pub async fn snapshot(&self) -> Vec<u8> {
        let data = self.data.read().await;
        let entries: Vec<&KvEntry> = data.values().collect();
        serde_json::to_vec(&entries).unwrap_or_else(|e| {
            tracing::error!(error = %e, "kv fotoğrafı serileştirilemedi");
            Vec::new()
        })
    }

    /// Fotoğrafı **satır başına bir kayıt** olarak üretir (JSON Lines).
    ///
    /// Tek bir dev JSON dizisi yerine bu biçim, hem yazarken hem okurken
    /// akış hâlinde işlenebilir: bellekte aynı anda yalnızca bir kayıt
    /// durur, durumun tamamının ikinci bir kopyası oluşmaz.
    ///
    /// `emit` her satır için çağrılır; hata dönerse üretim durur.
    pub async fn snapshot_lines<F, E>(&self, mut emit: F) -> Result<usize, E>
    where
        F: FnMut(&[u8]) -> Result<(), E>,
    {
        let data = self.data.read().await;
        let mut count = 0;
        let mut line = Vec::with_capacity(256);
        for entry in data.values() {
            line.clear();
            match serde_json::to_writer(&mut line, entry) {
                Ok(()) => {}
                Err(e) => {
                    tracing::error!(key = %entry.key, error = %e, "kv kaydı serileştirilemedi — atlanıyor");
                    continue;
                }
            }
            line.push(b'\n');
            emit(&line)?;
            count += 1;
        }
        Ok(count)
    }

    /// Akış hâlinde gelen fotoğrafı uygular.
    ///
    /// `builder` satır satır doldurulmuş olmalıdır; burada yalnızca mevcut
    /// durumun yerine geçer. Ayrı adım olması akışın anlamı: kayıtlar
    /// geldikçe biriktirilir, fotoğrafın metin hâli hiçbir zaman bütün
    /// olarak bellekte durmaz.
    pub async fn apply_restore(&self, builder: KvRestore) -> usize {
        let entries: Vec<KvEntry> = builder.entries.into_values().collect();

        let mut data = self.data.write().await;
        data.clear();
        for entry in &entries {
            data.insert(entry.key.clone(), entry.clone());
        }

        if self.db.is_some() {
            self.persist_replace_all(&entries);
        }
        entries.len()
    }

    /// Fotoğrafı uygular — mevcut durumun TAMAMEN yerine geçer.
    ///
    /// Fotoğraf, gönderen liderin o andaki durumudur; bu node'da fazladan
    /// kalmış anahtarlar da silinmelidir, aksi hâlde durum makineleri ayrışır.
    ///
    /// Not: bu yol fotoğrafın tamamını bellekte ister. Akış hâlinde
    /// uygulama için [`KvRestore`] + [`KvStore::apply_restore`] kullanın.
    pub async fn restore_snapshot(&self, bytes: &[u8]) -> Result<usize, String> {
        let entries: Vec<KvEntry> =
            serde_json::from_slice(bytes).map_err(|e| format!("kv fotoğrafı çözülemedi: {e}"))?;

        let mut data = self.data.write().await;
        data.clear();
        for entry in &entries {
            data.insert(entry.key.clone(), entry.clone());
        }

        // Kalıcı modda diski de fotoğrafla eşitle.
        if self.db.is_some() {
            self.persist_replace_all(&entries);
        }

        Ok(entries.len())
    }

    /// SQLite içeriğini fotoğrafla değiştirir (tek işlemde).
    fn persist_replace_all(&self, entries: &[KvEntry]) {
        let Some(db) = &self.db else { return };
        let mut conn = match db.lock() {
            Ok(c) => c,
            Err(poisoned) => poisoned.into_inner(),
        };
        let tx = match conn.transaction() {
            Ok(t) => t,
            Err(e) => {
                tracing::error!(error = %e, "kv fotoğraf işlemi başlatılamadı");
                return;
            }
        };
        if let Err(e) = tx.execute("DELETE FROM kv", []) {
            tracing::error!(error = %e, "kv tablosu temizlenemedi");
            return;
        }
        for entry in entries {
            if let Err(e) = tx.execute(
                "INSERT OR REPLACE INTO kv (key, value, revision, created_at) VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![entry.key, entry.value, entry.revision, entry.created_at],
            ) {
                tracing::error!(error = %e, key = %entry.key, "kv fotoğraf satırı yazılamadı");
                return;
            }
        }
        if let Err(e) = tx.commit() {
            tracing::error!(error = %e, "kv fotoğrafı commit edilemedi");
        }
    }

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

    /// Raft log formatını çiviye bağlar.
    ///
    /// Bu test, encode()'un ürettiği baytların apply tarafının beklediğiyle
    /// aynı olduğunu garanti eder. Eskiden encode() "kv:" öneki yazıyordu ama
    /// apply 0x01 bekliyordu; ikisi sessizce ayrışmıştı ve bu fonksiyonla
    /// gönderilen bir yazma kaybolurdu. Etiket değişirse burası kırılsın.
    #[tokio::test]
    async fn encode_uses_raft_kv_tag() {
        let cmd = KvCommand::Delete { key: "k".into() };
        let encoded = cmd.encode();

        assert_eq!(
            encoded[0], RAFT_TAG_KV,
            "raft log formatı [0x01][json] olmalı — apply tarafı bunu bekliyor"
        );
        assert_eq!(encoded[0], 0x01, "etiket baytı 0x01 olarak sabittir");

        // Apply tarafının yaptığı ayrıştırmanın aynısı.
        let (tag, payload) = encoded.split_first().unwrap();
        assert_eq!(*tag, 0x01);
        assert!(serde_json::from_slice::<KvCommand>(payload).is_ok());
    }

    /// Başka bir tag taşıyan entry KV olarak yorumlanmamalı.
    #[tokio::test]
    async fn other_tag_is_not_decoded_as_kv() {
        let cmd = KvCommand::Put {
            key: "k".into(),
            value: b"v".to_vec(),
        };
        let mut foreign = cmd.encode();
        foreign[0] = 0x02; // başka bir komut tipi

        assert!(
            KvCommand::decode(&foreign).is_none(),
            "yabancı tag KV komutu sayılmamalı"
        );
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

// --- Akis halinde fotograf (JSONL) ---

#[cfg(test)]
mod snapshot_stream_tests {
    use super::*;

    async fn store_with(pairs: &[(&str, &str)]) -> Arc<KvStore> {
        let s = KvStore::new();
        for (k, v) in pairs {
            s.apply(
                &KvCommand::Put {
                    key: (*k).to_string(),
                    value: v.as_bytes().to_vec(),
                },
                1,
            )
            .await;
        }
        s
    }

    /// Uretilen satirlari tek tampona toplar (aktarim taklidi).
    async fn capture_bytes(s: &KvStore) -> Vec<u8> {
        let mut out = Vec::new();
        s.snapshot_lines(|line| -> Result<(), std::convert::Infallible> {
            out.extend_from_slice(line);
            Ok(())
        })
        .await
        .unwrap();
        out
    }

    #[tokio::test]
    async fn stream_roundtrip_preserves_all_entries() {
        let src = store_with(&[("a", "1"), ("b", "2"), ("c", "3")]).await;
        let bytes = capture_bytes(&src).await;

        let mut r = KvRestore::new();
        r.push_bytes(&bytes).unwrap();
        r.finish().unwrap();

        let dst = KvStore::new();
        assert_eq!(dst.apply_restore(r).await, 3);
        assert_eq!(dst.get("b").await.unwrap().value, b"2");
    }

    #[tokio::test]
    async fn chunk_boundaries_may_split_lines() {
        // Aktarim parcalari 1 MiB sinirlarinda kesilir; satir ortasina
        // denk gelmesi olagan. Yarim satir bir sonraki parcayla
        // tamamlanmazsa kayit sessizce kaybolurdu.
        let src = store_with(&[("bir", "111"), ("iki", "222"), ("uc", "333")]).await;
        let bytes = capture_bytes(&src).await;

        for size in [1usize, 3, 7, 16, 64] {
            let mut r = KvRestore::new();
            for piece in bytes.chunks(size) {
                r.push_bytes(piece).unwrap();
            }
            r.finish().unwrap();
            let dst = KvStore::new();
            assert_eq!(
                dst.apply_restore(r).await,
                3,
                "parca boyutu {size} ile kayit kayboldu"
            );
        }
    }

    #[tokio::test]
    async fn restore_replaces_existing_state() {
        // Fotograf liderin durumudur; bu node'da fazladan kalan anahtar
        // silinmeli, yoksa durum makineleri ayrisir.
        let src = store_with(&[("kalan", "yeni")]).await;
        let bytes = capture_bytes(&src).await;

        let dst = store_with(&[("kalan", "eski"), ("fazlalik", "silinmeli")]).await;
        let mut r = KvRestore::new();
        r.push_bytes(&bytes).unwrap();
        r.finish().unwrap();
        dst.apply_restore(r).await;

        assert_eq!(dst.get("kalan").await.unwrap().value, b"yeni");
        assert!(
            dst.get("fazlalik").await.is_none(),
            "fazla anahtar silinmeli"
        );
    }

    #[tokio::test]
    async fn legacy_json_array_snapshot_is_still_readable() {
        // Bu surumden onceki fotograflar tek bir JSON diziydi. Surum
        // gecisinde liderin elinde eski bicimde bir fotograf kalabilir.
        let src = store_with(&[("x", "1"), ("y", "2")]).await;
        let legacy = src.snapshot().await;
        assert_eq!(legacy[0], b'[', "eski bicim JSON dizi olmali");

        let mut r = KvRestore::new();
        r.push_bytes(&legacy).unwrap();
        r.finish().unwrap();

        let dst = KvStore::new();
        assert_eq!(dst.apply_restore(r).await, 2);
        assert_eq!(dst.get("y").await.unwrap().value, b"2");
    }

    #[tokio::test]
    async fn corrupt_line_is_reported_not_silently_skipped() {
        let mut r = KvRestore::new();
        assert!(r.push_bytes(b"{bu gecerli json degil}\n").is_err());
    }

    #[tokio::test]
    async fn empty_snapshot_restores_to_empty_state() {
        let dst = store_with(&[("silinecek", "v")]).await;
        let mut r = KvRestore::new();
        r.push_bytes(b"").unwrap();
        r.finish().unwrap();
        assert_eq!(dst.apply_restore(r).await, 0);
        assert!(dst.get("silinecek").await.is_none());
    }
}
