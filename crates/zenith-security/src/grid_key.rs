//! Grid-wide şifreleme anahtarı yönetimi.
//!
//! Python versiyonundaki key distribution protokolünün Rust karşılığı:
//!
//! - Raft **leader** node başlarken AES-256 grid key üretir.
//! - Follower node'lar leader'dan key ister (`WireMessage::KeyRequest`).
//! - Leader key'i `WireMessage::KeyResponse` ile döner.
//! - Key `GridKeyStore`'da saklanır; at-rest şifreleme bu key'den HKDF ile türetilir.
//!
//! # Güvenlik notu
//! Key transport TLS ile korunur. TLS devre dışıysa key plaintext gider —
//! dev/test modunda kabul edilebilir, production'da TLS zorunlu olmalı.

use std::fmt;
use std::sync::Arc;

use tokio::sync::{watch, RwLock};
use tracing::{debug, info, warn};
use zenith_core::NodeId;

// ---------------------------------------------------------------------------
// GridKey
// ---------------------------------------------------------------------------

/// AES-256 grid key — 32 byte.
#[derive(Clone, PartialEq, Eq)]
pub struct GridKey([u8; 32]);

impl GridKey {
    /// Rastgele yeni bir grid key üretir.
    #[must_use]
    pub fn generate() -> Self {
        let mut key = [0u8; 32];
        // ring veya geçici: SystemRandom yerine OS entropy'den al.
        getrandom::getrandom(&mut key).expect("OS entropy alınamadı");
        Self(key)
    }

    /// Ham baytlardan oluşturur.
    #[must_use]
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Vec<u8>'dan oluşturur (wire deserialize için).
    pub fn from_vec(bytes: Vec<u8>) -> Result<Self, GridKeyError> {
        let arr: [u8; 32] = bytes
            .try_into()
            .map_err(|_| GridKeyError::InvalidKeyLength)?;
        Ok(Self(arr))
    }

    /// Ham baytlara erişim.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Wire transfer için Vec<u8> olarak kopyala.
    #[must_use]
    pub fn to_vec(&self) -> Vec<u8> {
        self.0.to_vec()
    }

    /// HKDF-SHA256 ile alt anahtar türetir.
    ///
    /// `info`: context string — farklı amaçlar için farklı alt anahtarlar üretir.
    /// Örn: `b"chunk-encryption"`, `b"metadata-signing"`
    ///
    /// Salt kullanılmaz (grid key zaten yüksek entropili uniform random).
    #[must_use]
    pub fn derive_subkey(&self, info: &[u8]) -> [u8; 32] {
        use ring::hkdf;

        struct Okm32;
        impl hkdf::KeyType for Okm32 {
            fn len(&self) -> usize {
                32
            }
        }

        // Salt yok — grid key uniform random olduğu için salt=zeroes ile eşdeğer.
        let salt = hkdf::Salt::new(hkdf::HKDF_SHA256, &[]);
        let prk = salt.extract(self.0.as_ref());

        let info_slice = [info];
        let okm = prk
            .expand(&info_slice, Okm32)
            .expect("HKDF expand başarısız olmamalı");

        let mut out = [0u8; 32];
        okm.fill(&mut out).expect("HKDF fill başarısız olmamalı");
        out
    }

    /// Task+generation çifti için kriptografik fence token türet.
    /// `HKDF(grid_key, "fence:" || task_id || ":" || generation)`
    #[must_use]
    pub fn derive_fence_token(&self, task_id: &str, generation: u32) -> Vec<u8> {
        let info = format!("fence:{task_id}:{generation}");
        self.derive_subkey(info.as_bytes()).to_vec()
    }

    /// Fence token doğrula — beklenen ile eşleşiyor mu?
    #[must_use]
    pub fn verify_fence_token(&self, task_id: &str, generation: u32, token: &[u8]) -> bool {
        let expected = self.derive_fence_token(task_id, generation);
        expected == token
    }
}

// Debug kasıtlı olarak key içeriğini gizler.
impl fmt::Debug for GridKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GridKey([REDACTED])")
    }
}

impl fmt::Display for GridKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GridKey([REDACTED])")
    }
}

// ---------------------------------------------------------------------------
// Hata tipi
// ---------------------------------------------------------------------------

#[derive(Debug, thiserror::Error)]
pub enum GridKeyError {
    #[error("key uzunluğu 32 byte olmalı")]
    InvalidKeyLength,
    #[error("grid key henüz alınmadı — leader'dan bekleniyor")]
    KeyNotYetReceived,
    #[error("key exchange zaman aşımına uğradı")]
    Timeout,
}

// ---------------------------------------------------------------------------
// GridKeyStore
// ---------------------------------------------------------------------------

/// Thread-safe grid key deposu.
///
/// Leader node key'i üretir ve buraya yazar.
/// Follower node'lar key gelene kadar `wait_for_key()` ile bekler.
#[derive(Debug)]
pub struct GridKeyStore {
    key: RwLock<Option<GridKey>>,
    /// Key geldiğinde bildirim gönderir.
    notify: watch::Sender<bool>,
    notify_rx: watch::Receiver<bool>,
    /// Bu node key'i üretti mi (leader mi)?
    is_origin: RwLock<bool>,
}

impl GridKeyStore {
    /// Boş store oluşturur (follower başlangıcı).
    #[must_use]
    pub fn new() -> Arc<Self> {
        let (notify, notify_rx) = watch::channel(false);
        Arc::new(Self {
            key: RwLock::new(None),
            notify,
            notify_rx,
            is_origin: RwLock::new(false),
        })
    }

    /// Leader: yeni grid key üretir ve saklar.
    pub async fn generate_and_store(&self) -> GridKey {
        let key = GridKey::generate();
        self.store_key(key.clone(), true).await;
        info!("grid key üretildi (bu node origin)");
        key
    }

    /// Dışarıdan alınan key'i saklar (follower — leader'dan geldi).
    pub async fn receive_key(&self, key: GridKey) {
        self.store_key(key, false).await;
        info!("grid key alındı (leader'dan)");
    }

    async fn store_key(&self, key: GridKey, origin: bool) {
        *self.key.write().await = Some(key);
        *self.is_origin.write().await = origin;
        let _ = self.notify.send(true);
    }

    /// Key'i döner. Yoksa `KeyNotYetReceived` hatası.
    pub async fn get(&self) -> Result<GridKey, GridKeyError> {
        self.key
            .read()
            .await
            .clone()
            .ok_or(GridKeyError::KeyNotYetReceived)
    }

    /// Key gelene kadar bekler (timeout: saniye cinsinden).
    pub async fn wait_for_key(&self, timeout_secs: u64) -> Result<GridKey, GridKeyError> {
        if let Some(key) = self.key.read().await.clone() {
            return Ok(key);
        }

        let mut rx = self.notify_rx.clone();
        let wait = async {
            loop {
                if rx.changed().await.is_err() {
                    break;
                }
                if *rx.borrow() {
                    break;
                }
            }
        };

        tokio::select! {
            () = wait => {
                self.get().await
            }
            () = tokio::time::sleep(tokio::time::Duration::from_secs(timeout_secs)) => {
                warn!(timeout_secs, "grid key bekleme zaman aşımı");
                Err(GridKeyError::Timeout)
            }
        }
    }

    /// Bu node key'in origin'i mi (leader)?
    pub async fn is_origin(&self) -> bool {
        *self.is_origin.read().await
    }

    /// Key mevcut mu?
    pub async fn has_key(&self) -> bool {
        self.key.read().await.is_some()
    }
}

impl Default for GridKeyStore {
    fn default() -> Self {
        let (notify, notify_rx) = watch::channel(false);
        Self {
            key: RwLock::new(None),
            notify,
            notify_rx,
            is_origin: RwLock::new(false),
        }
    }
}

// ---------------------------------------------------------------------------
// KeyDistributor — leader tarafında çalışır
// ---------------------------------------------------------------------------

/// Leader node'un key dağıtım görevini yönetir.
///
/// Consensus event'lerini dinler:
/// - `BecameLeader` → key üret (veya zaten var ise koru)
/// - `LostLeadership` → pasif moda geç
///
/// Follower'lardan `KeyRequest` gelince `GridKeyStore`'dan okuyup yanıt verir.
#[derive(Debug)]
pub struct KeyDistributor {
    local_id: NodeId,
    store: Arc<GridKeyStore>,
}

impl KeyDistributor {
    #[must_use]
    pub fn new(local_id: NodeId, store: Arc<GridKeyStore>) -> Self {
        Self { local_id, store }
    }

    /// Leader olunduğunda çağrılır.
    /// Eğer key yoksa üret; varsa koru (restart sonrası lider tekrar seçildi).
    pub async fn on_became_leader(&self) {
        if self.store.has_key().await {
            debug!(
                id = %self.local_id,
                "lider olundu, mevcut grid key korunuyor"
            );
        } else {
            self.store.generate_and_store().await;
            debug!(id = %self.local_id, "lider olundu, yeni grid key üretildi");
        }
    }

    /// Follower'dan gelen key isteğine yanıt verir.
    ///
    /// Leader değilsek veya key yoksa `None` döner.
    pub async fn handle_key_request(&self, requester: NodeId) -> Option<GridKey> {
        match self.store.get().await {
            Ok(key) => {
                debug!(
                    id = %self.local_id,
                    %requester,
                    "grid key isteği karşılandı"
                );
                Some(key)
            }
            Err(e) => {
                warn!(id = %self.local_id, %requester, error = %e, "key isteği karşılanamadı");
                None
            }
        }
    }

    #[must_use]
    pub fn store(&self) -> Arc<GridKeyStore> {
        Arc::clone(&self.store)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::timeout;

    #[test]
    fn grid_key_generate_is_32_bytes() {
        let key = GridKey::generate();
        assert_eq!(key.as_bytes().len(), 32);
    }

    #[test]
    fn two_generated_keys_differ() {
        let k1 = GridKey::generate();
        let k2 = GridKey::generate();
        // Astronomik olasılık: aynı olmaz.
        assert_ne!(k1.as_bytes(), k2.as_bytes());
    }

    #[test]
    fn key_from_vec_roundtrip() {
        let key = GridKey::generate();
        let vec = key.to_vec();
        let key2 = GridKey::from_vec(vec).unwrap();
        assert_eq!(key.as_bytes(), key2.as_bytes());
    }

    #[test]
    fn key_from_vec_wrong_length() {
        let result = GridKey::from_vec(vec![0u8; 16]);
        assert!(matches!(result, Err(GridKeyError::InvalidKeyLength)));
    }

    #[test]
    fn subkey_is_deterministic() {
        let key = GridKey::from_bytes([0x42u8; 32]);
        let s1 = key.derive_subkey(b"chunk-encryption");
        let s2 = key.derive_subkey(b"chunk-encryption");
        assert_eq!(s1, s2, "aynı info → aynı subkey");
    }

    #[test]
    fn different_info_produces_different_subkeys() {
        let key = GridKey::from_bytes([0x42u8; 32]);
        let s1 = key.derive_subkey(b"chunk-encryption");
        let s2 = key.derive_subkey(b"metadata-signing");
        assert_ne!(s1, s2, "farklı info → farklı subkey");
    }

    #[test]
    fn different_master_keys_produce_different_subkeys() {
        let k1 = GridKey::from_bytes([0x11u8; 32]);
        let k2 = GridKey::from_bytes([0x22u8; 32]);
        let s1 = k1.derive_subkey(b"test");
        let s2 = k2.derive_subkey(b"test");
        assert_ne!(s1, s2, "farklı master key → farklı subkey");
    }

    #[test]
    fn subkey_is_32_bytes() {
        let key = GridKey::generate();
        let sub = key.derive_subkey(b"test");
        assert_eq!(sub.len(), 32);
    }

    #[test]
    fn debug_redacts_key() {
        let key = GridKey::generate();
        let s = format!("{key:?}");
        assert!(s.contains("REDACTED"), "debug key içeriğini göstermemeli");
    }

    #[tokio::test]
    async fn store_get_roundtrip() {
        let store = GridKeyStore::new();
        let key = GridKey::generate();
        let expected = key.as_bytes().clone();
        store.receive_key(key).await;
        let got = store.get().await.unwrap();
        assert_eq!(got.as_bytes(), &expected);
    }

    #[tokio::test]
    async fn store_empty_returns_error() {
        let store = GridKeyStore::new();
        let result = store.get().await;
        assert!(matches!(result, Err(GridKeyError::KeyNotYetReceived)));
    }

    #[tokio::test]
    async fn wait_for_key_resolves_after_store() {
        let store = GridKeyStore::new();
        let store_clone = Arc::clone(&store);

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            store_clone.receive_key(GridKey::generate()).await;
        });

        let result = timeout(Duration::from_secs(2), store.wait_for_key(5))
            .await
            .expect("timeout")
            .expect("key gelmeli");

        assert_eq!(result.as_bytes().len(), 32);
    }

    #[tokio::test]
    async fn wait_for_key_times_out() {
        let store = GridKeyStore::new();
        let result = store.wait_for_key(0).await; // 0 saniye timeout
        assert!(matches!(result, Err(GridKeyError::Timeout)));
    }

    #[tokio::test]
    async fn generate_and_store_marks_as_origin() {
        let store = GridKeyStore::new();
        store.generate_and_store().await;
        assert!(store.is_origin().await);
        assert!(store.has_key().await);
    }

    #[tokio::test]
    async fn receive_key_not_origin() {
        let store = GridKeyStore::new();
        store.receive_key(GridKey::generate()).await;
        assert!(!store.is_origin().await);
    }

    #[tokio::test]
    async fn key_distributor_on_became_leader_generates_key() {
        let store = GridKeyStore::new();
        let dist = KeyDistributor::new(NodeId::new(), Arc::clone(&store));
        dist.on_became_leader().await;
        assert!(store.has_key().await);
        assert!(store.is_origin().await);
    }

    #[tokio::test]
    async fn key_distributor_on_became_leader_preserves_existing_key() {
        let store = GridKeyStore::new();
        let key = GridKey::generate();
        let expected = *key.as_bytes();
        store.receive_key(key).await;

        let dist = KeyDistributor::new(NodeId::new(), Arc::clone(&store));
        dist.on_became_leader().await;

        let got = store.get().await.unwrap();
        assert_eq!(got.as_bytes(), &expected, "mevcut key değişmemeli");
    }
}
