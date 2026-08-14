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
use tokio::io::AsyncWriteExt;
use tracing::{debug, info, warn};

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

/// `raft-state.json` içeriği: hard state + snapshot meta.
///
/// Log ARTIK burada tutulmaz — ayrı bir append-only dosyadadır. `legacy_log`
/// yalnızca eski kurulumlardan göç için okunur ve bir daha yazılmaz.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PersistedMeta {
    hard_state: HardState,
    #[serde(default)]
    snapshot_meta: SnapshotMeta,
    /// ESKİ BİÇİM. Yalnızca okunur; serileştirmeye dahil edilmez.
    #[serde(default, rename = "log", skip_serializing)]
    legacy_log: Vec<LogEntry>,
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
    ///
    /// **Aktarım yolunda kullanmayın.** Fotoğrafın tamamını belleğe alır;
    /// lider parça gönderirken `load_snapshot_range` kullanmalıdır.
    async fn load_snapshot_data(&self) -> Result<Vec<u8>>;

    /// Kayıtlı fotoğrafın bayt cinsinden boyutu (yoksa 0).
    ///
    /// Aktarımın nerede biteceğini bilmek için gerekli — bunun için
    /// dosyanın tamamını okumaya gerek yok.
    async fn snapshot_len(&self) -> Result<u64> {
        Ok(self.load_snapshot_data().await?.len() as u64)
    }

    /// Fotoğrafın yalnızca `[offset, offset+len)` aralığını oku.
    ///
    /// Dosya sonu aşılırsa kalan kadarı döner (kısa okuma normaldir).
    ///
    /// Varsayılan uyarlama tamamını okuyup dilimler; bellekte tutulan
    /// storage'lar için doğru, dosya tabanlı olanlar bunu **override
    /// etmelidir**: lider her heartbeat'te parça gönderdiği için
    /// varsayılan uyarlama saniyede onlarca kez tüm dosyayı okur.
    async fn load_snapshot_range(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        let data = self.load_snapshot_data().await?;
        let start = (offset as usize).min(data.len());
        let end = start.saturating_add(len).min(data.len());
        Ok(data[start..end].to_vec())
    }

    /// Snapshot'tan önceki log entry'lerini sil (compaction).
    async fn compact_log(&mut self, through_index: u64) -> Result<()>;

    // --- Gelen fotoğrafın parça parça yazılması -------------------------
    //
    // Follower parçaları bellekte biriktirmemeli: 256 MiB'a kadar izin
    // verilen bir fotoğraf, aktarım boyunca (dakikalarca) bellekte dururdu.
    // Aşağıdaki akış parçaları geldikçe kalıcı ortama yazar.
    //
    // Yazma `commit_snapshot_write` çağrılana kadar MEVCUT fotoğrafı
    // değiştirmez: aktarım yarıda kesilirse node elindekiyle çalışmaya
    // devam eder.

    /// Yeni bir fotoğraf yazmaya başlar; yarım kalan önceki yazma atılır.
    async fn begin_snapshot_write(&mut self) -> Result<()>;

    /// Sıradaki parçayı ekler.
    ///
    /// `offset` o ana kadar yazılmış bayt sayısına eşit olmalıdır; değilse
    /// hata döner (sessiz veri bozulmasını önler).
    async fn append_snapshot_chunk(&mut self, offset: u64, chunk: &[u8]) -> Result<()>;

    /// Yazılan fotoğrafı kalıcı hâle getirir (öncekinin yerine geçer).
    async fn commit_snapshot_write(&mut self) -> Result<()>;

    /// Yarım kalmış yazmayı atar. Hata durumunda sessizce geçilir.
    async fn abort_snapshot_write(&mut self);
}

// ---------------------------------------------------------------------------
// In-memory (test) implementasyonu
// ---------------------------------------------------------------------------

/// Test ve geliştirme için in-memory storage.
#[derive(Debug, Default)]
pub struct MemoryStorage {
    state: PersistedRaftState,
    snapshot_data: Vec<u8>,
    /// Süren fotoğraf yazması — commit edilene kadar `snapshot_data`'ya
    /// dokunulmaz. `None` = süren yazma yok.
    snapshot_staging: Option<Vec<u8>>,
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

    async fn begin_snapshot_write(&mut self) -> Result<()> {
        self.snapshot_staging = Some(Vec::new());
        Ok(())
    }

    async fn append_snapshot_chunk(&mut self, offset: u64, chunk: &[u8]) -> Result<()> {
        let buf = self
            .snapshot_staging
            .as_mut()
            .ok_or_else(|| ConsensusError::Storage("fotoğraf yazması başlatılmadı".into()))?;
        if offset != buf.len() as u64 {
            return Err(ConsensusError::Storage(format!(
                "fotoğraf parçası sırasız: beklenen {}, gelen {offset}",
                buf.len()
            )));
        }
        buf.extend_from_slice(chunk);
        Ok(())
    }

    async fn commit_snapshot_write(&mut self) -> Result<()> {
        let buf = self
            .snapshot_staging
            .take()
            .ok_or_else(|| ConsensusError::Storage("fotoğraf yazması başlatılmadı".into()))?;
        self.snapshot_data = buf;
        Ok(())
    }

    async fn abort_snapshot_write(&mut self) {
        self.snapshot_staging = None;
    }
}

// ---------------------------------------------------------------------------
// File-based implementasyon
// ---------------------------------------------------------------------------

/// Dosya tabanlı Raft storage.
///
/// İki dosya kullanılır:
///
///   `<dir>/raft-state.json` — hard state (term + oy) ve snapshot meta.
///                             Küçüktür; her değişimde geçici dosyaya yazılıp
///                             rename ile atomik olarak yerine konur.
///   `<dir>/raft-log.jsonl`  — her satır bir `LogEntry`. SADECE EKLENİR.
///
/// # Neden log ayrı bir dosyada?
///
/// Önceden her şey tek JSON dosyasındaydı ve her entry eklenişinde dosyanın
/// TAMAMI yeniden yazılıyordu — N entry eklemek O(N²) disk yazması demekti.
/// 1000 entry'de her ekleme bin satırlık dosyayı baştan yazıyordu. Üstelik
/// `to_vec_pretty` kullanıldığından çıktı gereksizce büyüktü.
///
/// Append-only satır biçiminde her ekleme yalnızca kendi baytlarını yazar.
///
/// # Dayanıklılık
///
/// Her yazmadan sonra `sync_all()` çağrılır. Bu olmadan işletim sistemi veriyi
/// önbellekte tutar ve elektrik kesintisinde kaybolur — biz ise çağırana
/// "yazıldı" demiş oluruz. Raft'ın güvenlik kanıtı tam olarak bu sözün
/// tutulmasına dayanır.
///
/// Not: dizin girdisinin kendisi fsync'lenmez (Windows'ta taşınabilir
/// karşılığı yok); rename sonrası dizin metadata'sı işletim sistemine bırakılır.
#[derive(Debug)]
pub struct FileRaftStorage {
    /// Hard state + snapshot meta dosyası.
    state_path: PathBuf,
    /// Append-only log dosyası (JSON Lines).
    log_path: PathBuf,
    /// Snapshot verisi dosyası.
    snapshot_path: PathBuf,
    /// Aktarım hâlindeki fotoğrafın yazıldığı geçici dosya.
    ///
    /// Ayrı dosya olması şart: parçalar doğrudan `snapshot_path`'e
    /// yazılsaydı yarıda kesilen bir aktarım, node'un elindeki geçerli
    /// fotoğrafı bozuk bir yarımla değiştirirdi.
    snapshot_staging_path: PathBuf,
    /// Açık staging dosyası — `None` = süren yazma yok.
    snapshot_staging: Option<fs::File>,
    /// Staging dosyasına o ana kadar yazılmış bayt sayısı.
    snapshot_staged_len: u64,
    /// Bellekteki kopya — her işlemde diskten okumamak için.
    hard_state: HardState,
    snapshot_meta: SnapshotMeta,
    log: Vec<LogEntry>,
}

impl FileRaftStorage {
    /// Verilen dizinde storage oluşturur/açar.
    pub async fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref();
        fs::create_dir_all(dir)
            .await
            .map_err(|e| ConsensusError::Internal(format!("storage dir oluşturulamadı: {e}")))?;

        let state_path = dir.join("raft-state.json");
        let log_path = dir.join("raft-log.jsonl");
        let snapshot_path = dir.join("raft-state.snapshot");
        let snapshot_staging_path = dir.join("raft-state.snapshot.part");

        // Önceki çalışmadan kalan yarım aktarım varsa temizle: yeni aktarım
        // baştan başlayacak, eski parçalar yeni fotoğrafa karışmamalı.
        if let Err(e) = fs::remove_file(&snapshot_staging_path).await {
            if e.kind() != std::io::ErrorKind::NotFound {
                debug!(error = %e, "artık fotoğraf parçası silinemedi");
            }
        }

        let mut meta: PersistedMeta = if state_path.exists() {
            let bytes = fs::read(&state_path)
                .await
                .map_err(|e| ConsensusError::Internal(format!("raft-state.json okunamadı: {e}")))?;
            serde_json::from_slice(&bytes).map_err(|e| {
                ConsensusError::Internal(format!("raft-state.json parse edilemedi: {e}"))
            })?
        } else {
            debug!(path = %state_path.display(), "yeni raft storage başlatılıyor");
            PersistedMeta::default()
        };

        let mut log = if log_path.exists() {
            read_log_file(&log_path).await?
        } else {
            Vec::new()
        };

        // ESKİ BİÇİM GÖÇÜ: log eskiden raft-state.json içindeydi. Eski bir
        // kurulumdan geliniyorsa entry'ler yeni dosyaya taşınır — aksi hâlde
        // node açılışta tüm log'unu kaybeder.
        if !meta.legacy_log.is_empty() {
            if log.is_empty() {
                info!(
                    entries = meta.legacy_log.len(),
                    "eski biçimden log göçü (raft-state.json → raft-log.jsonl)"
                );
                log = std::mem::take(&mut meta.legacy_log);
                write_log_file(&log_path, &log).await?;
            } else {
                warn!("hem eski hem yeni log biçimi bulundu — yeni dosya kullanılıyor");
                meta.legacy_log.clear();
            }
            write_meta_file(&state_path, &meta).await?;
        }

        Ok(Self {
            state_path,
            log_path,
            snapshot_path,
            snapshot_staging_path,
            snapshot_staging: None,
            snapshot_staged_len: 0,
            hard_state: meta.hard_state,
            snapshot_meta: meta.snapshot_meta,
            log,
        })
    }

    /// Hard state + snapshot meta'yı diske yazar (atomik + fsync).
    async fn flush_meta(&self) -> Result<()> {
        let meta = PersistedMeta {
            hard_state: self.hard_state.clone(),
            snapshot_meta: self.snapshot_meta.clone(),
            legacy_log: Vec::new(),
        };
        write_meta_file(&self.state_path, &meta).await
    }

    /// Log dosyasını bellekteki hâliyle baştan yazar.
    ///
    /// Yalnızca truncate/compact gibi ENDER işlemlerde çağrılır; normal ekleme
    /// yolu append-only'dir.
    async fn rewrite_log(&self) -> Result<()> {
        write_log_file(&self.log_path, &self.log).await
    }
}

/// JSON Lines log dosyasını okur.
async fn read_log_file(path: &Path) -> Result<Vec<LogEntry>> {
    let bytes = fs::read(path)
        .await
        .map_err(|e| ConsensusError::Storage(format!("raft-log.jsonl okunamadı: {e}")))?;
    let text = String::from_utf8_lossy(&bytes);

    let mut entries = Vec::new();
    for (lineno, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        match serde_json::from_str::<LogEntry>(line) {
            Ok(e) => entries.push(e),
            Err(e) => {
                // Yarım yazılmış son satır çökme anında oluşabilir. Bu satırdan
                // sonrasını atmak doğru davranıştır: commit edilmemiş entry
                // kaybı Raft için güvenlidir, bozuk entry ise değildir.
                warn!(
                    line = lineno + 1,
                    error = %e,
                    "raft log satırı çözülemedi — bu satırdan sonrası atlanıyor"
                );
                break;
            }
        }
    }
    Ok(entries)
}

/// Log dosyasını baştan yazar (atomik + fsync).
async fn write_log_file(path: &Path, entries: &[LogEntry]) -> Result<()> {
    let mut buf = String::new();
    for e in entries {
        let line = serde_json::to_string(e)
            .map_err(|err| ConsensusError::Internal(format!("log entry serialize: {err}")))?;
        buf.push_str(&line);
        buf.push('\n');
    }
    atomic_write(path, buf.as_bytes()).await
}

/// Meta dosyasını atomik olarak yazar.
async fn write_meta_file(path: &Path, meta: &PersistedMeta) -> Result<()> {
    let bytes = serde_json::to_vec(meta)
        .map_err(|e| ConsensusError::Internal(format!("raft meta serialize edilemedi: {e}")))?;
    atomic_write(path, &bytes).await
}

/// Geçici dosyaya yaz → fsync → rename.
///
/// Rename atomiktir, ama fsync olmadan atomiklik veriyi kurtarmaz: içerik
/// hâlâ işletim sistemi önbelleğinde olabilir.
async fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    {
        let mut file = fs::File::create(&tmp)
            .await
            .map_err(|e| ConsensusError::Storage(format!("geçici dosya açılamadı: {e}")))?;
        file.write_all(bytes)
            .await
            .map_err(|e| ConsensusError::Storage(format!("geçici dosyaya yazılamadı: {e}")))?;
        file.sync_all()
            .await
            .map_err(|e| ConsensusError::Storage(format!("fsync başarısız: {e}")))?;
    }
    fs::rename(&tmp, path)
        .await
        .map_err(|e| ConsensusError::Storage(format!("rename başarısız: {e}")))?;
    Ok(())
}

#[async_trait]
impl RaftStorage for FileRaftStorage {
    async fn load_hard_state(&self) -> Result<HardState> {
        Ok(self.hard_state.clone())
    }

    async fn save_hard_state(&mut self, hs: &HardState) -> Result<()> {
        if self.hard_state == *hs {
            return Ok(());
        }
        self.hard_state = hs.clone();
        self.flush_meta().await
    }

    async fn load_log(&self) -> Result<Vec<LogEntry>> {
        Ok(self.log.clone())
    }

    async fn append_log_entries(&mut self, entries: &[LogEntry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }

        // Raft: gelen entry'lerle ÇAKIŞAN eski entry'ler ve sonrası silinir.
        //
        // Bellekteki log bunu zaten yapıyor ama append-only dosya yapamaz —
        // eski satırlar dosyada kalır ve restart'ta aynı index birden çok kez
        // görünür (log bozulur). Bu yüzden storage kendi tutarlılığını burada
        // korur: gelen ilk index'e eşit ya da ondan büyük eski entry varsa
        // dosya yeniden yazılır. Normal akışta (index'ler kesintisiz artıyor)
        // bu dal hiç çalışmaz, append-only hızlı yol korunur.
        let first = entries[0].index;
        if self.log.iter().any(|e| e.index >= first) {
            debug!(
                from_index = first,
                "çakışan log entry'leri siliniyor (dosya yeniden yazılıyor)"
            );
            self.log.retain(|e| e.index < first);
            self.rewrite_log().await?;
        }

        // Append-only: yalnızca yeni entry'lerin baytları yazılır.
        let mut buf = String::new();
        for e in entries {
            let line = serde_json::to_string(e)
                .map_err(|err| ConsensusError::Internal(format!("log entry serialize: {err}")))?;
            buf.push_str(&line);
            buf.push('\n');
        }

        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log_path)
            .await
            .map_err(|e| ConsensusError::Storage(format!("raft log açılamadı: {e}")))?;
        file.write_all(buf.as_bytes())
            .await
            .map_err(|e| ConsensusError::Storage(format!("raft log yazılamadı: {e}")))?;
        // fsync olmadan "yazıldı" demek yalan olur (bkz. tip dokümantasyonu).
        file.sync_all()
            .await
            .map_err(|e| ConsensusError::Storage(format!("raft log fsync başarısız: {e}")))?;

        self.log.extend_from_slice(entries);
        Ok(())
    }

    async fn truncate_log(&mut self, from_index: u64) -> Result<()> {
        let before = self.log.len();
        self.log.retain(|e| e.index < from_index);
        if self.log.len() == before {
            return Ok(());
        }
        self.rewrite_log().await
    }

    async fn load_snapshot_meta(&self) -> Result<SnapshotMeta> {
        Ok(self.snapshot_meta.clone())
    }

    async fn save_snapshot_meta(&mut self, meta: &SnapshotMeta) -> Result<()> {
        self.snapshot_meta = meta.clone();
        self.flush_meta().await
    }

    async fn save_snapshot_data(&mut self, data: &[u8]) -> Result<()> {
        atomic_write(&self.snapshot_path, data).await
    }

    async fn load_snapshot_data(&self) -> Result<Vec<u8>> {
        match fs::read(&self.snapshot_path).await {
            Ok(data) => Ok(data),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(ConsensusError::Storage(format!(
                "snapshot read failed: {e}"
            ))),
        }
    }

    async fn snapshot_len(&self) -> Result<u64> {
        match fs::metadata(&self.snapshot_path).await {
            Ok(m) => Ok(m.len()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(ConsensusError::Storage(format!(
                "snapshot metadata failed: {e}"
            ))),
        }
    }

    /// Yalnızca istenen aralığı okur — dosyanın tamamını değil.
    ///
    /// Lider, geride kalan bir peer varken her heartbeat'te (100 ms) parça
    /// gönderir. Varsayılan uyarlama her seferinde tüm fotoğrafı belleğe
    /// alırdı: 8 MB'lık bir fotoğrafta saniyede ~80 MB boşuna disk okuması.
    async fn load_snapshot_range(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};

        let mut file = match fs::File::open(&self.snapshot_path).await {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => {
                return Err(ConsensusError::Storage(format!(
                    "snapshot open failed: {e}"
                )))
            }
        };

        file.seek(std::io::SeekFrom::Start(offset))
            .await
            .map_err(|e| ConsensusError::Storage(format!("snapshot seek failed: {e}")))?;

        let mut buf = Vec::with_capacity(len);
        file.take(len as u64)
            .read_to_end(&mut buf)
            .await
            .map_err(|e| ConsensusError::Storage(format!("snapshot range read failed: {e}")))?;
        Ok(buf)
    }

    async fn compact_log(&mut self, through_index: u64) -> Result<()> {
        let before = self.log.len();
        self.log.retain(|e| e.index > through_index);
        if self.log.len() == before {
            return Ok(());
        }
        self.rewrite_log().await
    }

    async fn begin_snapshot_write(&mut self) -> Result<()> {
        // Yarım kalan varsa üzerine yazılır (create + truncate).
        let file = fs::File::create(&self.snapshot_staging_path)
            .await
            .map_err(|e| ConsensusError::Storage(format!("fotoğraf staging açılamadı: {e}")))?;
        self.snapshot_staging = Some(file);
        self.snapshot_staged_len = 0;
        Ok(())
    }

    async fn append_snapshot_chunk(&mut self, offset: u64, chunk: &[u8]) -> Result<()> {
        use tokio::io::AsyncWriteExt;

        if offset != self.snapshot_staged_len {
            return Err(ConsensusError::Storage(format!(
                "fotoğraf parçası sırasız: beklenen {}, gelen {offset}",
                self.snapshot_staged_len
            )));
        }
        let file = self
            .snapshot_staging
            .as_mut()
            .ok_or_else(|| ConsensusError::Storage("fotoğraf yazması başlatılmadı".into()))?;
        file.write_all(chunk)
            .await
            .map_err(|e| ConsensusError::Storage(format!("fotoğraf parçası yazılamadı: {e}")))?;
        self.snapshot_staged_len += chunk.len() as u64;
        Ok(())
    }

    async fn commit_snapshot_write(&mut self) -> Result<()> {
        let file = self
            .snapshot_staging
            .take()
            .ok_or_else(|| ConsensusError::Storage("fotoğraf yazması başlatılmadı".into()))?;

        // Yer değiştirmeden ÖNCE fsync: aksi hâlde rename diske inip veri
        // inmeyebilir ve çökme sonrası boş/yarım bir fotoğraf kalır.
        file.sync_all()
            .await
            .map_err(|e| ConsensusError::Storage(format!("fotoğraf fsync başarısız: {e}")))?;
        drop(file);

        fs::rename(&self.snapshot_staging_path, &self.snapshot_path)
            .await
            .map_err(|e| ConsensusError::Storage(format!("fotoğraf yerine konamadı: {e}")))?;
        self.snapshot_staged_len = 0;
        Ok(())
    }

    async fn abort_snapshot_write(&mut self) {
        self.snapshot_staging = None;
        self.snapshot_staged_len = 0;
        if let Err(e) = fs::remove_file(&self.snapshot_staging_path).await {
            if e.kind() != std::io::ErrorKind::NotFound {
                debug!(error = %e, "yarım fotoğraf parçası silinemedi");
            }
        }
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

    fn entry(index: u64, cmd: &str) -> LogEntry {
        LogEntry {
            term: 1,
            index,
            command: cmd.as_bytes().to_vec(),
        }
    }

    #[tokio::test]
    async fn log_is_appended_not_rewritten() {
        // Append-only: her ekleme dosyayı büyütmeli, baştan yazmamalı.
        let dir = tempfile::tempdir().unwrap();
        let mut s = FileRaftStorage::open(dir.path()).await.unwrap();

        for i in 1..=100u64 {
            s.append_log_entries(&[entry(i, &format!("cmd-{i}"))])
                .await
                .unwrap();
        }

        let log_path = dir.path().join("raft-log.jsonl");
        let text = std::fs::read_to_string(&log_path).unwrap();
        assert_eq!(
            text.lines().filter(|l| !l.trim().is_empty()).count(),
            100,
            "her entry bir satır olmalı"
        );

        // Yeniden açınca hepsi geri gelmeli.
        drop(s);
        let s2 = FileRaftStorage::open(dir.path()).await.unwrap();
        assert_eq!(s2.load_log().await.unwrap().len(), 100);
    }

    #[tokio::test]
    async fn legacy_single_file_log_is_migrated() {
        // ESKİ BİÇİM: log raft-state.json içindeydi. Göç olmazsa node açılışta
        // tüm log'unu kaybeder — bu testin varlık sebebi o.
        let dir = tempfile::tempdir().unwrap();
        let legacy = serde_json::json!({
            "hard_state": { "current_term": 4, "voted_for": null },
            "log": [
                { "term": 1, "index": 1, "command": [104, 101, 121] },
                { "term": 2, "index": 2, "command": [121, 111] }
            ],
            "snapshot_meta": { "last_included_index": 0, "last_included_term": 0 }
        });
        std::fs::write(
            dir.path().join("raft-state.json"),
            serde_json::to_vec(&legacy).unwrap(),
        )
        .unwrap();

        let s = FileRaftStorage::open(dir.path()).await.unwrap();

        let log = s.load_log().await.unwrap();
        assert_eq!(log.len(), 2, "eski log göç etmeliydi");
        assert_eq!(log[0].command, b"hey");
        assert_eq!(s.load_hard_state().await.unwrap().current_term, 4);

        // Yeni dosyaya taşınmış ve eski alan temizlenmiş olmalı.
        assert!(dir.path().join("raft-log.jsonl").exists());
        let meta_text = std::fs::read_to_string(dir.path().join("raft-state.json")).unwrap();
        assert!(
            !meta_text.contains("\"log\""),
            "eski log alanı meta dosyasında kalmamalı: {meta_text}"
        );
    }

    #[tokio::test]
    async fn compact_and_truncate_rewrite_log_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut s = FileRaftStorage::open(dir.path()).await.unwrap();
        for i in 1..=10u64 {
            s.append_log_entries(&[entry(i, "x")]).await.unwrap();
        }

        s.compact_log(4).await.unwrap();
        assert_eq!(s.load_log().await.unwrap().len(), 6);

        s.truncate_log(9).await.unwrap();
        let remaining = s.load_log().await.unwrap();
        assert_eq!(remaining.len(), 4, "5,6,7,8 kalmalı");
        assert_eq!(remaining.first().unwrap().index, 5);

        // Disk de aynı olmalı.
        drop(s);
        let s2 = FileRaftStorage::open(dir.path()).await.unwrap();
        assert_eq!(s2.load_log().await.unwrap().len(), 4);
    }

    #[tokio::test]
    async fn conflicting_entries_replace_old_ones_on_disk() {
        // Regresyon: append-only dosyada üzerine yazma. Follower çakışan
        // entry aldığında eskisi dosyada KALMAMALI — kalırsa restart'ta aynı
        // index birden çok kez görünür ve log bozulur.
        let dir = tempfile::tempdir().unwrap();
        let mut s = FileRaftStorage::open(dir.path()).await.unwrap();

        s.append_log_entries(&[entry(1, "eski-1"), entry(2, "eski-2"), entry(3, "eski-3")])
            .await
            .unwrap();

        // Lider değişti: index 2'den itibaren farklı entry'ler geliyor.
        s.append_log_entries(&[
            LogEntry {
                term: 2,
                index: 2,
                command: b"yeni-2".to_vec(),
            },
            LogEntry {
                term: 2,
                index: 3,
                command: b"yeni-3".to_vec(),
            },
        ])
        .await
        .unwrap();

        let log = s.load_log().await.unwrap();
        assert_eq!(log.len(), 3, "index başına tek entry kalmalı");
        assert_eq!(log[1].command, b"yeni-2");
        assert_eq!(log[2].command, b"yeni-3");
        assert_eq!(log[1].term, 2);

        // Disk de aynı olmalı — dosyada eski satırlar kalmamalı.
        drop(s);
        let s2 = FileRaftStorage::open(dir.path()).await.unwrap();
        let reloaded = s2.load_log().await.unwrap();
        assert_eq!(reloaded.len(), 3, "diskte fazladan satır kalmış");
        assert_eq!(reloaded[1].command, b"yeni-2");
    }

    #[tokio::test]
    async fn repeated_same_index_append_keeps_one() {
        // Lider birden çok kez seçilirse her seferinde kendi no-op'unu aynı
        // index'e yazabilir. Dosyada tek kopya kalmalı.
        let dir = tempfile::tempdir().unwrap();
        let mut s = FileRaftStorage::open(dir.path()).await.unwrap();

        for term in 1..=5u64 {
            s.append_log_entries(&[LogEntry {
                term,
                index: 1,
                command: Vec::new(),
            }])
            .await
            .unwrap();
        }

        let log = s.load_log().await.unwrap();
        assert_eq!(log.len(), 1, "aynı index tek kez tutulmalı");
        assert_eq!(log[0].term, 5, "en son yazılan geçerli olmalı");
    }

    #[tokio::test]
    async fn truncated_last_line_is_tolerated() {
        // Çökme anında son satır yarım kalabilir. O satır atılmalı, öncekiler
        // korunmalı — bozuk entry taşımaktansa commit edilmemiş entry kaybı
        // Raft için güvenlidir.
        let dir = tempfile::tempdir().unwrap();
        {
            let mut s = FileRaftStorage::open(dir.path()).await.unwrap();
            s.append_log_entries(&[entry(1, "bir"), entry(2, "iki")])
                .await
                .unwrap();
        }
        let log_path = dir.path().join("raft-log.jsonl");
        let mut text = std::fs::read_to_string(&log_path).unwrap();
        text.push_str("{\"term\":1,\"index\":3,\"comm");
        std::fs::write(&log_path, text).unwrap();

        let s = FileRaftStorage::open(dir.path()).await.unwrap();
        let log = s.load_log().await.unwrap();
        assert_eq!(log.len(), 2, "yarım satır atlanmalı, öncekiler kalmalı");
        assert_eq!(log[1].command, b"iki");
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

    // --- fotoğraf aralık okuması ---

    #[tokio::test]
    async fn file_storage_reads_only_requested_range() {
        let dir = tempfile::tempdir().unwrap();
        let mut s = FileRaftStorage::open(dir.path()).await.unwrap();

        let data: Vec<u8> = (0..=255u8).cycle().take(5000).collect();
        s.save_snapshot_data(&data).await.unwrap();

        assert_eq!(s.snapshot_len().await.unwrap(), 5000);

        // Baştan, ortadan ve sonu aşan aralık.
        assert_eq!(s.load_snapshot_range(0, 100).await.unwrap(), data[0..100]);
        assert_eq!(
            s.load_snapshot_range(1000, 250).await.unwrap(),
            data[1000..1250]
        );

        // Sonu aşan istek: kalan kadarı döner, hata değil.
        let tail = s.load_snapshot_range(4900, 500).await.unwrap();
        assert_eq!(tail, data[4900..5000]);

        // Tamamen sınır dışı: boş.
        assert!(s.load_snapshot_range(9000, 100).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn half_finished_transfer_does_not_touch_existing_snapshot() {
        // En kritik güvence: aktarım yarıda kesilirse node elindeki geçerli
        // fotoğrafla çalışmaya devam etmeli. Parçalar doğrudan asıl dosyaya
        // yazılsaydı, yarım kalan bir aktarım onu bozuk bir yarımla
        // değiştirirdi.
        let dir = tempfile::tempdir().unwrap();
        let mut s = FileRaftStorage::open(dir.path()).await.unwrap();

        s.save_snapshot_data(b"ESKI-GECERLI-FOTOGRAF")
            .await
            .unwrap();

        s.begin_snapshot_write().await.unwrap();
        s.append_snapshot_chunk(0, b"yarim-").await.unwrap();
        s.append_snapshot_chunk(6, b"kalan").await.unwrap();

        // Commit edilmedi: eski fotoğraf yerinde durmalı.
        assert_eq!(
            s.load_snapshot_data().await.unwrap(),
            b"ESKI-GECERLI-FOTOGRAF"
        );

        s.abort_snapshot_write().await;
        assert_eq!(
            s.load_snapshot_data().await.unwrap(),
            b"ESKI-GECERLI-FOTOGRAF",
            "iptal sonrası da eski fotoğraf korunmalı"
        );

        // Şimdi tam bir aktarım: ancak commit'te yer değiştirmeli.
        s.begin_snapshot_write().await.unwrap();
        s.append_snapshot_chunk(0, b"YENI-").await.unwrap();
        s.append_snapshot_chunk(5, b"FOTOGRAF").await.unwrap();
        assert_eq!(
            s.load_snapshot_data().await.unwrap(),
            b"ESKI-GECERLI-FOTOGRAF",
            "commit'ten önce değişmemeli"
        );
        s.commit_snapshot_write().await.unwrap();
        assert_eq!(s.load_snapshot_data().await.unwrap(), b"YENI-FOTOGRAF");
    }

    #[tokio::test]
    async fn out_of_order_chunk_is_refused_by_storage() {
        // Sıra atlaması sessizce kabul edilirse dosyada delik kalır ve
        // fotoğraf bozuk uygulanır.
        let dir = tempfile::tempdir().unwrap();
        let mut s = FileRaftStorage::open(dir.path()).await.unwrap();

        s.begin_snapshot_write().await.unwrap();
        s.append_snapshot_chunk(0, b"bir").await.unwrap();

        assert!(
            s.append_snapshot_chunk(99, b"iki").await.is_err(),
            "ileri atlayan parça reddedilmeli"
        );
        assert!(
            s.append_snapshot_chunk(0, b"tekrar").await.is_err(),
            "geriye giden parça reddedilmeli"
        );
    }

    #[tokio::test]
    async fn writing_without_begin_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let mut s = FileRaftStorage::open(dir.path()).await.unwrap();
        assert!(s.append_snapshot_chunk(0, b"x").await.is_err());
        assert!(s.commit_snapshot_write().await.is_err());
    }

    #[tokio::test]
    async fn stale_staging_file_is_cleared_on_open() {
        // Çökme sonrası kalan yarım parça dosyası yeni aktarıma karışmamalı.
        let dir = tempfile::tempdir().unwrap();
        {
            let mut s = FileRaftStorage::open(dir.path()).await.unwrap();
            s.begin_snapshot_write().await.unwrap();
            s.append_snapshot_chunk(0, b"cokme-aninda-yarim")
                .await
                .unwrap();
            // commit yok — süreç öldü sayılıyor.
        }

        let mut s = FileRaftStorage::open(dir.path()).await.unwrap();
        s.begin_snapshot_write().await.unwrap();
        s.append_snapshot_chunk(0, b"temiz").await.unwrap();
        s.commit_snapshot_write().await.unwrap();
        assert_eq!(s.load_snapshot_data().await.unwrap(), b"temiz");
    }

    #[tokio::test]
    async fn missing_snapshot_reports_zero_length_not_error() {
        // Henüz fotoğraf üretmemiş bir node'da lider tarafı bu yolu her
        // heartbeat'te yokluyor; hata dönerse gürültü olur.
        let dir = tempfile::tempdir().unwrap();
        let s = FileRaftStorage::open(dir.path()).await.unwrap();

        assert_eq!(s.snapshot_len().await.unwrap(), 0);
        assert!(s.load_snapshot_range(0, 128).await.unwrap().is_empty());
    }
}
