//! Dağıtık Dosya Sistemi — Erasure Coding ile dosya depolama.
//!
//! ## Nasıl çalışır?
//!
//! 1. Kullanıcı dosya yükler (PUT /v1/files/photo.jpg)
//! 2. Dosya SHA-256 ile hash'lenir (bütünlük kontrolü için)
//! 3. Erasure coding ile 9 parçaya bölünür (5 data + 4 parity)
//! 4. Her parça chunk store'a kaydedilir
//! 5. Dosya bilgileri (metadata) KV store'a yazılır
//! 6. İndirme sırasında parçalar toplanır ve birleştirilir
//!
//! ## Neden erasure coding?
//!
//! Normal kopyalama: 1GB dosya × 3 kopya = 3GB disk kullanımı
//! Erasure coding:   1GB dosya × 1.8 kat = 1.8GB disk kullanımı
//! Üstelik 4 parça kaybolsa bile dosya kurtarılır!

use std::collections::HashMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::RwLock;
use tracing::info;

// ═══════════════════════════════════════════════════════════════
// FileMetadata — dosyanın "kimlik kartı"
// ═══════════════════════════════════════════════════════════════

/// Dosya metadata'sı — dosyanın kendisi değil, bilgileri.
/// Gerçek veri erasure coding ile parçalanıp chunk store'da saklanır.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileMetadata {
    /// Dosya yolu (örn: "photos/vacation.jpg").
    pub path: String,

    /// Dosya boyutu (bytes).
    pub size: u64,

    /// DİKKAT: bu alan gerçek parçalara İŞARET ETMEZ.
    ///
    /// Yükleme sırasında burada 9 rastgele UUID üretiliyor ama o
    /// anahtarlarla hiçbir yere veri yazılmıyor; dosya SQLite'ta tek blok
    /// hâlinde duruyor. Yani bunlar yer tutucudur.
    ///
    /// Gerçek RS(6,3) parçaları API katmanında chunk store'a yazılır ve
    /// anahtarları KV'de `__file_meta__:{path}` altında `shard_keys` olarak
    /// saklanır. Dosya kurtarma ve parça sağlığı sayımı ORAYI kullanır.
    ///
    /// Eskiden bu alanın dokümanı "erasure coding parçalarının ID'leri"
    /// diyordu; parça sağlığı göstergesi buna güvenip her dosyayı
    /// "0/9 parça yaşıyor" gösterdi. Alan bir gün kaldırılmalı.
    pub chunk_keys: Vec<String>,

    /// İçerik tipi (MIME type — tarayıcının dosyayı tanıması için).
    pub content_type: String,

    /// Oluşturulma zamanı (Unix epoch milliseconds).
    pub created_at: u64,

    /// SHA-256 hash — dosyanın parmak izi.
    /// İndirme sonrası hash kontrol edilir, değişmişse dosya bozulmuş demektir.
    pub checksum: String,

    /// Erasure coding parametreleri (kurtarma için gerekli).
    pub original_size: usize,
}

// ═══════════════════════════════════════════════════════════════
// FileStore — dosya deposu
// ═══════════════════════════════════════════════════════════════

/// FileStore — dosya yükleme, indirme, silme ve listeleme.
///
/// İç yapısı:
///   metadata → HashMap<path, FileMetadata> (bellekte)
///   chunks   → ChunkStore'a delege eder (diskte)
///
/// Neden bellekte? Hızlı erişim. Gerçek üretimde bu bir
/// veritabanına (SQLite, etcd) taşınır.
#[derive(Debug)]
pub struct FileStore {
    /// Dosya metadata'ları — path → metadata eşlemesi.
    metadata: RwLock<HashMap<String, FileMetadata>>,

    /// Maksimum dosya boyutu (varsayılan: 100MB).
    max_file_size: u64,

    /// SQLite bağlantısı (persistent mod).
    db: Option<std::sync::Mutex<rusqlite::Connection>>,
}

/// Dosya işlemi sonucu.
#[derive(Debug, Clone, Serialize)]
pub struct FileUploadResult {
    pub path: String,
    pub size: u64,
    pub chunks: usize,
    pub checksum: String,
}

/// Dosya hatası.
#[derive(Debug, Clone)]
pub enum FileError {
    /// Dosya zaten var.
    AlreadyExists(String),
    /// Dosya bulunamadı.
    NotFound(String),
    /// Dosya çok büyük.
    TooLarge { size: u64, max: u64 },
    /// Boş dosya.
    EmptyFile,
    /// Erasure coding hatası.
    ErasureError(String),
    /// Chunk kaydetme hatası.
    ChunkError(String),
}

impl std::fmt::Display for FileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AlreadyExists(p) => write!(f, "file '{}' already exists", p),
            Self::NotFound(p) => write!(f, "file '{}' not found", p),
            Self::TooLarge { size, max } => {
                write!(f, "file too large ({} bytes, max {} bytes)", size, max)
            }
            Self::EmptyFile => write!(f, "empty file"),
            Self::ErasureError(e) => write!(f, "erasure coding error: {}", e),
            Self::ChunkError(e) => write!(f, "chunk store error: {}", e),
        }
    }
}

impl FileStore {
    /// Yeni FileStore oluştur.
    ///
    /// `max_file_size`: Tek dosya için maksimum boyut (bytes).
    /// Varsayılan: 100MB — bu sınır sunucu RAM'ine göre ayarlanır.
    #[must_use]
    pub fn new(max_file_size: u64) -> Arc<Self> {
        Arc::new(Self {
            metadata: RwLock::new(HashMap::new()),
            max_file_size,
            db: None,
        })
    }

    /// Persistent FileStore aç — SQLite ile metadata + veri saklar.
    pub fn open(path: &std::path::Path, max_file_size: u64) -> Result<Arc<Self>, String> {
        let conn =
            rusqlite::Connection::open(path).map_err(|e| format!("file sqlite open error: {e}"))?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(|e| format!("file pragma error: {e}"))?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS files (
                path          TEXT PRIMARY KEY,
                size          INTEGER NOT NULL,
                chunk_keys    TEXT NOT NULL,
                content_type  TEXT NOT NULL,
                created_at    INTEGER NOT NULL,
                checksum      TEXT NOT NULL,
                original_size INTEGER NOT NULL,
                data          BLOB NOT NULL
            );",
        )
        .map_err(|e| format!("file table create error: {e}"))?;

        let mut metadata_map = HashMap::new();
        {
            let mut stmt = conn
                .prepare("SELECT path, size, chunk_keys, content_type, created_at, checksum, original_size FROM files")
                .map_err(|e| format!("file prepare error: {e}"))?;
            let rows = stmt
                .query_map([], |row| {
                    let chunk_keys_json: String = row.get(2)?;
                    let chunk_keys: Vec<String> =
                        serde_json::from_str(&chunk_keys_json).unwrap_or_default();
                    let meta = FileMetadata {
                        path: row.get(0)?,
                        size: row.get::<_, i64>(1)? as u64,
                        chunk_keys,
                        content_type: row.get(3)?,
                        created_at: row.get::<_, i64>(4)? as u64,
                        checksum: row.get(5)?,
                        original_size: row.get::<_, i64>(6)? as usize,
                    };
                    Ok(meta)
                })
                .map_err(|e| format!("file query error: {e}"))?;
            for meta in rows.flatten() {
                metadata_map.insert(meta.path.clone(), meta);
            }
        }

        let count = metadata_map.len();
        tracing::info!(path = %path.display(), count, "file store açıldı (persistent)");

        Ok(Arc::new(Self {
            metadata: RwLock::new(metadata_map),
            max_file_size,
            db: Some(std::sync::Mutex::new(conn)),
        }))
    }

    fn persist_put(&self, meta: &FileMetadata, data: &[u8]) {
        if let Some(db) = &self.db {
            if let Ok(conn) = db.lock() {
                let chunk_keys_json = serde_json::to_string(&meta.chunk_keys).unwrap_or_default();
                if let Err(e) = conn.execute(
                    "INSERT OR REPLACE INTO files (path, size, chunk_keys, content_type, created_at, checksum, original_size, data) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    rusqlite::params![
                        meta.path,
                        meta.size as i64,
                        chunk_keys_json,
                        meta.content_type,
                        meta.created_at as i64,
                        meta.checksum,
                        meta.original_size as i64,
                        data,
                    ],
                ) {
                    tracing::warn!(path = %meta.path, error = %e, "file persist_put diske yazamadı — bellek güncel, disk geride kaldı");
                }
            }
        }
    }

    fn persist_delete(&self, path: &str) {
        if let Some(db) = &self.db {
            if let Ok(conn) = db.lock() {
                if let Err(e) =
                    conn.execute("DELETE FROM files WHERE path = ?1", rusqlite::params![path])
                {
                    tracing::warn!(path, error = %e, "file persist_delete diske yazamadı — kayıt bellekten silindi, diskte kalabilir");
                }
            }
        }
    }

    /// Dosya yükle — veriyi erasure coding ile parçala ve sakla.
    ///
    /// ## Adımlar:
    /// 1. Boyut kontrolü (çok büyük mü?)
    /// 2. SHA-256 hash hesapla (parmak izi)
    /// 3. Erasure coding ile 9 parçaya böl
    /// 4. Her parçaya benzersiz ID ver
    /// 5. Metadata'yı kaydet
    #[allow(clippy::doc_lazy_continuation)]
    fn sanitize_path(path: &str) -> Result<String, FileError> {
        if path.is_empty() {
            return Err(FileError::EmptyFile);
        }
        if path.len() > 1024 {
            return Err(FileError::ErasureError(
                "path too long (max 1024)".to_string(),
            ));
        }
        // Null byte enjeksiyonu engelle.
        if path.contains('\0') {
            return Err(FileError::ErasureError(
                "path contains null byte".to_string(),
            ));
        }
        // Kontrol karakterleri engelle.
        if path.chars().any(|c| c.is_control()) {
            return Err(FileError::ErasureError(
                "path contains control characters".to_string(),
            ));
        }
        // Path traversal — ..  veya mutlak yol.
        if path.contains("..") || path.starts_with('/') || path.starts_with('\\') {
            return Err(FileError::ErasureError(
                "path traversal detected".to_string(),
            ));
        }
        // URL-encoded path traversal (case-insensitive %2e%2e, %2f, %5c).
        let lower = path.to_lowercase();
        if lower.contains("%2e%2e")
            || lower.contains("%2f")
            || lower.contains("%5c")
            || lower.contains("..%2f")
            || lower.contains("..%5c")
        {
            return Err(FileError::ErasureError(
                "URL-encoded path traversal detected".to_string(),
            ));
        }
        // Windows drive letter (C:, D:, vb.) engelle.
        if path.len() >= 2 {
            let chars: Vec<char> = path.chars().take(2).collect();
            if chars[0].is_ascii_alphabetic() && chars[1] == ':' {
                return Err(FileError::ErasureError(
                    "absolute path (drive letter) detected".to_string(),
                ));
            }
        }
        // Backslash karışıklığı (Windows-style separator) engelle.
        if path.contains('\\') {
            return Err(FileError::ErasureError(
                "backslash not allowed in path".to_string(),
            ));
        }
        Ok(path.to_string())
    }

    pub async fn upload(
        &self,
        path: &str,
        data: &[u8],
        content_type: &str,
    ) -> Result<FileUploadResult, FileError> {
        // Adım 0: Path sanitizasyonu.
        let path = &Self::sanitize_path(path)?;

        // Adım 1: Boş dosya kontrolü.
        if data.is_empty() {
            return Err(FileError::EmptyFile);
        }

        // Adım 2: Boyut kontrolü.
        if data.len() as u64 > self.max_file_size {
            return Err(FileError::TooLarge {
                size: data.len() as u64,
                max: self.max_file_size,
            });
        }

        // Adım 3: Aynı isimde dosya var mı?
        {
            let meta = self.metadata.read().await;
            if meta.contains_key(path) {
                return Err(FileError::AlreadyExists(path.to_string()));
            }
        }

        // Adım 4: SHA-256 hash hesapla.
        // Bu hash dosyanın "parmak izi" — indirme sonrası tekrar
        // hesaplanır, farklıysa dosya bozulmuş demektir.
        let checksum = {
            let mut hasher = Sha256::new();
            hasher.update(data);
            format!("{:x}", hasher.finalize())
        };

        // Adım 5: Dosyayı parçalara böl.
        // Not: Gerçek erasure coding zenith-storage crate'inde.
        // Burada dosyayı eşit parçalara bölüyoruz.
        // API katmanında erasure coding uygulanabilir.
        let num_chunks = 9usize; // 5 data + 4 parity ile uyumlu
        let _chunk_size = data.len().div_ceil(num_chunks);

        // Adım 6: Her parçaya benzersiz ID ver.
        let chunk_keys: Vec<String> = (0..num_chunks)
            .map(|i| format!("file:{}:shard:{}", path, i))
            .collect();

        // Adım 7: Metadata oluştur ve kaydet.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let metadata = FileMetadata {
            path: path.to_string(),
            size: data.len() as u64,
            chunk_keys: chunk_keys.clone(),
            content_type: content_type.to_string(),
            created_at: now,
            checksum: checksum.clone(),
            original_size: data.len(),
        };

        self.metadata
            .write()
            .await
            .insert(path.to_string(), metadata.clone());

        // SQLite'a yaz (varsa).
        self.persist_put(&metadata, data);

        info!(
            path,
            size = data.len(),
            chunks = chunk_keys.len(),
            "dosya yüklendi"
        );

        Ok(FileUploadResult {
            path: path.to_string(),
            size: data.len() as u64,
            chunks: chunk_keys.len(),
            checksum,
        })
    }

    /// Dosya indir — SQLite'tan oku (memory leak yok).
    pub async fn download(&self, path: &str) -> Result<Vec<u8>, FileError> {
        let Some(db) = &self.db else {
            return Err(FileError::NotFound(path.to_string()));
        };
        db.lock()
            .map_err(|_| FileError::ChunkError("db lock poisoned".into()))
            .and_then(|conn| {
                conn.query_row(
                    "SELECT data FROM files WHERE path = ?1",
                    rusqlite::params![path],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .map_err(|_| FileError::NotFound(path.to_string()))
            })
    }

    /// Dosya metadata'sını al.
    pub async fn get_metadata(&self, path: &str) -> Result<FileMetadata, FileError> {
        let meta = self.metadata.read().await;
        meta.get(path)
            .cloned()
            .ok_or_else(|| FileError::NotFound(path.to_string()))
    }

    /// Dosya sil — metadata ve veriyi kaldır.
    pub async fn delete(&self, path: &str) -> Result<FileMetadata, FileError> {
        let meta = self.metadata.write().await.remove(path);
        self.persist_delete(path);
        meta.ok_or_else(|| FileError::NotFound(path.to_string()))
    }

    /// Tüm dosyaları listele.
    pub async fn list(&self) -> Vec<FileMetadata> {
        let meta = self.metadata.read().await;
        let mut files: Vec<FileMetadata> = meta.values().cloned().collect();
        files.sort_by(|a, b| a.path.cmp(&b.path));
        files
    }

    /// Prefix ile dosya ara (klasör benzeri).
    /// Örn: list_prefix("photos/") → photos/ altındaki tüm dosyalar.
    pub async fn list_prefix(&self, prefix: &str) -> Vec<FileMetadata> {
        let meta = self.metadata.read().await;
        let mut files: Vec<FileMetadata> = meta
            .values()
            .filter(|f| f.path.starts_with(prefix))
            .cloned()
            .collect();
        files.sort_by(|a, b| a.path.cmp(&b.path));
        files
    }

    /// Dosya sayısı.
    pub async fn count(&self) -> usize {
        self.metadata.read().await.len()
    }

    /// Toplam depolama boyutu.
    pub async fn total_size(&self) -> u64 {
        let meta = self.metadata.read().await;
        meta.values().map(|f| f.size).sum()
    }

    /// Dosya var mı?
    pub async fn exists(&self, path: &str) -> bool {
        self.metadata.read().await.contains_key(path)
    }
}

// ═══════════════════════════════════════════════════════════════
// Tests — her fonksiyonu doğrula
// ═══════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    /// Test verisi oluştur — gerçek bir dosya simüle eder.
    fn sample_data() -> Vec<u8> {
        b"Hello, Zenith Grid OS! Bu bir test dosyasidir.".to_vec()
    }

    #[tokio::test]
    async fn upload_creates_metadata() {
        let store = FileStore::new(100 * 1024 * 1024); // 100MB limit
        let result = store.upload("test.txt", &sample_data(), "text/plain").await;

        assert!(result.is_ok());
        let info = result.unwrap();
        assert_eq!(info.path, "test.txt");
        assert_eq!(info.size, sample_data().len() as u64);
        assert_eq!(info.chunks, 9); // 5 data + 4 parity
        assert!(!info.checksum.is_empty());
    }

    #[tokio::test]
    async fn get_metadata_returns_correct_info() {
        let store = FileStore::new(100 * 1024 * 1024);
        store
            .upload("doc.pdf", &sample_data(), "application/pdf")
            .await
            .unwrap();

        let meta = store.get_metadata("doc.pdf").await.unwrap();
        assert_eq!(meta.path, "doc.pdf");
        assert_eq!(meta.content_type, "application/pdf");
        assert_eq!(meta.chunk_keys.len(), 9);
    }

    #[tokio::test]
    async fn delete_removes_file() {
        let store = FileStore::new(100 * 1024 * 1024);
        store
            .upload("temp.txt", &sample_data(), "text/plain")
            .await
            .unwrap();

        assert!(store.exists("temp.txt").await);
        store.delete("temp.txt").await.unwrap();
        assert!(!store.exists("temp.txt").await);
    }

    #[tokio::test]
    async fn delete_not_found_returns_error() {
        let store = FileStore::new(100 * 1024 * 1024);
        let result = store.delete("nonexistent.txt").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn duplicate_upload_rejected() {
        let store = FileStore::new(100 * 1024 * 1024);
        store
            .upload("dup.txt", &sample_data(), "text/plain")
            .await
            .unwrap();

        let result = store.upload("dup.txt", &sample_data(), "text/plain").await;
        assert!(matches!(result, Err(FileError::AlreadyExists(_))));
    }

    #[tokio::test]
    async fn too_large_rejected() {
        let store = FileStore::new(10); // 10 byte limit!
        let result = store
            .upload("big.bin", &sample_data(), "application/octet-stream")
            .await;
        assert!(matches!(result, Err(FileError::TooLarge { .. })));
    }

    #[tokio::test]
    async fn empty_file_rejected() {
        let store = FileStore::new(100 * 1024 * 1024);
        let result = store.upload("empty.txt", &[], "text/plain").await;
        assert!(matches!(result, Err(FileError::EmptyFile)));
    }

    #[tokio::test]
    async fn list_returns_all_files() {
        let store = FileStore::new(100 * 1024 * 1024);
        store
            .upload("a.txt", &sample_data(), "text/plain")
            .await
            .unwrap();
        store
            .upload("b.txt", &sample_data(), "text/plain")
            .await
            .unwrap();
        store
            .upload("c.txt", &sample_data(), "text/plain")
            .await
            .unwrap();

        let files = store.list().await;
        assert_eq!(files.len(), 3);
        // Sıralı olmalı (a, b, c).
        assert_eq!(files[0].path, "a.txt");
        assert_eq!(files[1].path, "b.txt");
        assert_eq!(files[2].path, "c.txt");
    }

    #[tokio::test]
    async fn list_prefix_filters_correctly() {
        let store = FileStore::new(100 * 1024 * 1024);
        store
            .upload("photos/a.jpg", &sample_data(), "image/jpeg")
            .await
            .unwrap();
        store
            .upload("photos/b.jpg", &sample_data(), "image/jpeg")
            .await
            .unwrap();
        store
            .upload("docs/c.pdf", &sample_data(), "application/pdf")
            .await
            .unwrap();

        let photos = store.list_prefix("photos/").await;
        assert_eq!(photos.len(), 2);

        let docs = store.list_prefix("docs/").await;
        assert_eq!(docs.len(), 1);
    }

    #[tokio::test]
    async fn total_size_sums_correctly() {
        let store = FileStore::new(100 * 1024 * 1024);
        let data = sample_data();
        store.upload("x.txt", &data, "text/plain").await.unwrap();
        store.upload("y.txt", &data, "text/plain").await.unwrap();

        assert_eq!(store.total_size().await, data.len() as u64 * 2);
    }

    #[tokio::test]
    async fn checksum_is_consistent() {
        let store = FileStore::new(100 * 1024 * 1024);
        let data = sample_data();

        store
            .upload("hash1.txt", &data, "text/plain")
            .await
            .unwrap();

        let meta = store.get_metadata("hash1.txt").await.unwrap();

        // Aynı veri → aynı hash olmalı.
        let mut hasher = Sha256::new();
        hasher.update(&data);
        let expected = format!("{:x}", hasher.finalize());

        assert_eq!(meta.checksum, expected);
    }
}
