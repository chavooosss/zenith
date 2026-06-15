//! Plugin Manager — WASM modüllerini runtime'da yükle ve çalıştır.
//!
//! Kullanıcılar kendi fonksiyonlarını `.wasm` dosyası olarak yükler.
//! Her plugin izole sandbox'ta çalışır (CPU limiti, bellek limiti).
//!
//! API:
//!   POST /v1/plugins          → yeni plugin yükle (base64 wasm)
//!   GET  /v1/plugins          → yüklü plugin listesi
//!   DELETE /v1/plugins/{name} → plugin sil
//!   POST /v1/tasks            → {"command":"myplugin","input":"data"}

use std::collections::HashMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use tracing::info;

/// Plugin metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginInfo {
    /// Plugin adı (fonksiyon olarak çağrılır).
    pub name: String,
    /// Açıklama.
    pub description: String,
    /// WASM module boyutu (bytes).
    pub size_bytes: usize,
    /// Yüklenme zamanı (epoch ms).
    pub loaded_at: u64,
    /// Kaç kez çağrıldı.
    pub call_count: u64,
    /// Ortalama çalışma süresi (ms).
    pub avg_duration_ms: f64,
}

/// Yüklü bir plugin — WASM bytecode + metadata.
#[derive(Debug, Clone)]
struct LoadedPlugin {
    info: PluginInfo,
    /// Ham WASM bytecode.
    wasm_bytes: Vec<u8>,
    /// Toplam çalışma süresi (istatistik için).
    total_duration_ms: f64,
}

/// Plugin Manager — WASM plugin'leri yönetir.
#[derive(Debug)]
pub struct PluginManager {
    plugins: RwLock<HashMap<String, LoadedPlugin>>,
    /// Maksimum plugin sayısı.
    max_plugins: usize,
    /// Maksimum tek plugin boyutu (bytes).
    max_plugin_size: usize,
}

/// Plugin yükleme sonucu.
#[derive(Debug, Clone, Serialize)]
pub struct PluginLoadResult {
    pub name: String,
    pub success: bool,
    pub message: String,
    pub size_bytes: usize,
}

/// Plugin yükleme hatası.
#[derive(Debug, Clone)]
pub enum PluginError {
    /// Plugin adı zaten kullanımda.
    AlreadyExists(String),
    /// Maksimum plugin sayısına ulaşıldı.
    LimitReached(usize),
    /// WASM modülü çok büyük.
    TooLarge { size: usize, max: usize },
    /// Geçersiz WASM bytecode.
    InvalidWasm(String),
    /// Plugin bulunamadı.
    NotFound(String),
    /// Base64 decode hatası.
    DecodeFailed(String),
}

impl std::fmt::Display for PluginError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AlreadyExists(n) => write!(f, "plugin '{}' already exists", n),
            Self::LimitReached(n) => write!(f, "plugin limit reached (max {})", n),
            Self::TooLarge { size, max } => {
                write!(f, "plugin too large ({} bytes, max {})", size, max)
            }
            Self::InvalidWasm(e) => write!(f, "invalid WASM module: {}", e),
            Self::NotFound(n) => write!(f, "plugin '{}' not found", n),
            Self::DecodeFailed(e) => write!(f, "base64 decode failed: {}", e),
        }
    }
}

impl PluginManager {
    /// Yeni plugin manager oluştur.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            plugins: RwLock::new(HashMap::new()),
            max_plugins: 50,
            max_plugin_size: 10 * 1024 * 1024, // 10MB
        })
    }

    /// Plugin yükle (base64 encoded WASM).
    pub async fn load(
        &self,
        name: &str,
        description: &str,
        wasm_base64: &str,
    ) -> Result<PluginLoadResult, PluginError> {
        // Base64 decode.
        use base64::Engine;
        let wasm_bytes = base64::engine::general_purpose::STANDARD
            .decode(wasm_base64.trim())
            .map_err(|e| PluginError::DecodeFailed(e.to_string()))?;

        self.load_bytes(name, description, wasm_bytes).await
    }

    /// Plugin yükle (raw bytes).
    pub async fn load_bytes(
        &self,
        name: &str,
        description: &str,
        wasm_bytes: Vec<u8>,
    ) -> Result<PluginLoadResult, PluginError> {
        // Validasyonlar.
        if wasm_bytes.len() > self.max_plugin_size {
            return Err(PluginError::TooLarge {
                size: wasm_bytes.len(),
                max: self.max_plugin_size,
            });
        }

        // WASM magic number kontrolü (\0asm).
        if wasm_bytes.len() < 4 || &wasm_bytes[..4] != b"\0asm" {
            return Err(PluginError::InvalidWasm(
                "missing WASM magic header (\\0asm)".to_string(),
            ));
        }

        let mut plugins = self.plugins.write().await;

        if plugins.contains_key(name) {
            return Err(PluginError::AlreadyExists(name.to_string()));
        }

        if plugins.len() >= self.max_plugins {
            return Err(PluginError::LimitReached(self.max_plugins));
        }

        let size = wasm_bytes.len();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let plugin = LoadedPlugin {
            info: PluginInfo {
                name: name.to_string(),
                description: description.to_string(),
                size_bytes: size,
                loaded_at: now,
                call_count: 0,
                avg_duration_ms: 0.0,
            },
            wasm_bytes,
            total_duration_ms: 0.0,
        };

        plugins.insert(name.to_string(), plugin);
        info!(name, size, "plugin yüklendi");

        Ok(PluginLoadResult {
            name: name.to_string(),
            success: true,
            message: format!("plugin '{}' loaded ({} bytes)", name, size),
            size_bytes: size,
        })
    }

    /// Plugin sil.
    pub async fn unload(&self, name: &str) -> Result<(), PluginError> {
        let mut plugins = self.plugins.write().await;
        if plugins.remove(name).is_some() {
            info!(name, "plugin kaldırıldı");
            Ok(())
        } else {
            Err(PluginError::NotFound(name.to_string()))
        }
    }

    /// Yüklü plugin listesi.
    pub async fn list(&self) -> Vec<PluginInfo> {
        let plugins = self.plugins.read().await;
        plugins.values().map(|p| p.info.clone()).collect()
    }

    /// Plugin mevcut mu?
    pub async fn has(&self, name: &str) -> bool {
        self.plugins.read().await.contains_key(name)
    }

    /// Plugin sayısı.
    pub async fn count(&self) -> usize {
        self.plugins.read().await.len()
    }

    /// Plugin'in WASM bytecode'unu al (çalıştırma için).
    pub async fn get_wasm(&self, name: &str) -> Option<Vec<u8>> {
        self.plugins
            .read()
            .await
            .get(name)
            .map(|p| p.wasm_bytes.clone())
    }

    /// Plugin çağrı istatistiklerini güncelle.
    pub async fn record_execution(&self, name: &str, duration_ms: f64) {
        let mut plugins = self.plugins.write().await;
        if let Some(plugin) = plugins.get_mut(name) {
            plugin.info.call_count += 1;
            plugin.total_duration_ms += duration_ms;
            plugin.info.avg_duration_ms = plugin.total_duration_ms / plugin.info.call_count as f64;
        }
    }

    /// Plugin'i güncelle (sil + yeniden yükle).
    pub async fn reload(
        &self,
        name: &str,
        description: &str,
        wasm_bytes: Vec<u8>,
    ) -> Result<PluginLoadResult, PluginError> {
        // Varsa sil.
        let _ = self.unload(name).await;
        // Yeniden yükle.
        self.load_bytes(name, description, wasm_bytes).await
    }
}

impl Default for PluginManager {
    fn default() -> Self {
        Self {
            plugins: RwLock::new(HashMap::new()),
            max_plugins: 50,
            max_plugin_size: 10 * 1024 * 1024,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Minimal valid WASM module (boş modül — sadece header).
    fn minimal_wasm() -> Vec<u8> {
        // \0asm + version 1 + boş section
        vec![0x00, 0x61, 0x73, 0x6D, 0x01, 0x00, 0x00, 0x00]
    }

    fn minimal_wasm_base64() -> String {
        use base64::Engine;
        base64::engine::general_purpose::STANDARD.encode(minimal_wasm())
    }

    #[tokio::test]
    async fn load_and_list() {
        let pm = PluginManager::new();
        let result = pm
            .load("test-plugin", "A test plugin", &minimal_wasm_base64())
            .await;
        assert!(result.is_ok());
        let info = result.unwrap();
        assert_eq!(info.name, "test-plugin");
        assert!(info.success);

        let list = pm.list().await;
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].name, "test-plugin");
    }

    #[tokio::test]
    async fn load_bytes_validates_wasm_magic() {
        let pm = PluginManager::new();
        let result = pm.load_bytes("bad", "invalid", vec![1, 2, 3, 4]).await;
        assert!(result.is_err());
        assert!(matches!(result, Err(PluginError::InvalidWasm(_))));
    }

    #[tokio::test]
    async fn duplicate_name_rejected() {
        let pm = PluginManager::new();
        pm.load_bytes("dup", "first", minimal_wasm()).await.unwrap();
        let result = pm.load_bytes("dup", "second", minimal_wasm()).await;
        assert!(matches!(result, Err(PluginError::AlreadyExists(_))));
    }

    #[tokio::test]
    async fn unload_removes_plugin() {
        let pm = PluginManager::new();
        pm.load_bytes("rm-me", "temp", minimal_wasm())
            .await
            .unwrap();
        assert_eq!(pm.count().await, 1);
        pm.unload("rm-me").await.unwrap();
        assert_eq!(pm.count().await, 0);
    }

    #[tokio::test]
    async fn unload_not_found() {
        let pm = PluginManager::new();
        let result = pm.unload("nonexistent").await;
        assert!(matches!(result, Err(PluginError::NotFound(_))));
    }

    #[tokio::test]
    async fn too_large_rejected() {
        let pm = Arc::new(PluginManager {
            plugins: RwLock::new(HashMap::new()),
            max_plugins: 50,
            max_plugin_size: 16, // çok küçük limit
        });
        let mut big = minimal_wasm();
        big.extend_from_slice(&[0u8; 100]);
        let result = pm.load_bytes("big", "too large", big).await;
        assert!(matches!(result, Err(PluginError::TooLarge { .. })));
    }

    #[tokio::test]
    async fn record_execution_updates_stats() {
        let pm = PluginManager::new();
        pm.load_bytes("stat", "stats test", minimal_wasm())
            .await
            .unwrap();
        pm.record_execution("stat", 10.0).await;
        pm.record_execution("stat", 20.0).await;

        let list = pm.list().await;
        let plugin = list.iter().find(|p| p.name == "stat").unwrap();
        assert_eq!(plugin.call_count, 2);
        assert!((plugin.avg_duration_ms - 15.0).abs() < 0.01);
    }

    #[tokio::test]
    async fn reload_replaces_plugin() {
        let pm = PluginManager::new();
        pm.load_bytes("rel", "v1", minimal_wasm()).await.unwrap();
        let mut wasm2 = minimal_wasm();
        wasm2.push(0x00); // farklı boyut
        pm.reload("rel", "v2", wasm2.clone()).await.unwrap();

        let list = pm.list().await;
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].description, "v2");
        assert_eq!(list[0].size_bytes, wasm2.len());
    }

    #[tokio::test]
    async fn get_wasm_returns_bytes() {
        let pm = PluginManager::new();
        let wasm = minimal_wasm();
        pm.load_bytes("bytes", "test", wasm.clone()).await.unwrap();
        let got = pm.get_wasm("bytes").await.unwrap();
        assert_eq!(got, wasm);
    }

    #[tokio::test]
    async fn has_returns_correct_state() {
        let pm = PluginManager::new();
        assert!(!pm.has("x").await);
        pm.load_bytes("x", "test", minimal_wasm()).await.unwrap();
        assert!(pm.has("x").await);
    }
}
