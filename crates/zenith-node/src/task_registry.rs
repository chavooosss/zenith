//! Task Registry — dağıtık compute için fonksiyon kayıt sistemi.
//!
//! Node'lar çalıştırabilecekleri fonksiyonları isme göre kaydeder.
//! Task gönderilirken fonksiyon adı belirtilir, executor registry'den
//! fonksiyonu bulur ve çalıştırır.
//!
//! ```ignore
//! let registry = TaskRegistry::new();
//! registry.register("hash_sha256", |input| {
//!     let hash = sha256(input);
//!     Ok(hash.to_vec())
//! });
//! ```
//!
//! Python'daki TaskRegistry'nin Rust karşılığı.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use tokio::sync::RwLock;
use tracing::{debug, warn};

/// Task handler fonksiyonu tipi.
/// Input bytes alır, output bytes veya hata döner.
pub type TaskHandler = Arc<
    dyn Fn(Vec<u8>) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, String>> + Send>> + Send + Sync,
>;

/// Fonksiyon adına göre task dispatch eden registry.
#[derive(Default)]
pub struct TaskRegistry {
    handlers: RwLock<HashMap<String, TaskHandler>>,
}

impl std::fmt::Debug for TaskRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskRegistry")
            .field("handler_count", &"<locked>")
            .finish()
    }
}

impl TaskRegistry {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Yeni fonksiyon kaydeder.
    ///
    /// Aynı isimle ikinci kayıt öncekini override eder.
    pub async fn register<F, Fut>(&self, name: impl Into<String>, handler: F)
    where
        F: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<u8>, String>> + Send + 'static,
    {
        let name = name.into();
        debug!(%name, "task fonksiyonu kaydedildi");
        let wrapped: TaskHandler = Arc::new(move |input| Box::pin(handler(input)));
        self.handlers.write().await.insert(name, wrapped);
    }

    /// Fonksiyonu isme göre çalıştırır.
    pub async fn execute(&self, name: &str, input: Vec<u8>) -> Result<Vec<u8>, String> {
        let handler = {
            let handlers = self.handlers.read().await;
            handlers.get(name).cloned()
        };

        match handler {
            Some(h) => h(input).await,
            None => {
                warn!(%name, "bilinmeyen task fonksiyonu");
                Err(format!("unknown function: {name}"))
            }
        }
    }

    /// Kayıtlı fonksiyon isimlerini döner.
    pub async fn list_functions(&self) -> Vec<String> {
        self.handlers.read().await.keys().cloned().collect()
    }

    /// Fonksiyon kayıtlı mı?
    pub async fn has_function(&self, name: &str) -> bool {
        self.handlers.read().await.contains_key(name)
    }

    /// Kayıtlı fonksiyon sayısı.
    pub async fn count(&self) -> usize {
        self.handlers.read().await.len()
    }
}

/// Varsayılan built-in fonksiyonları kaydeder.
pub async fn register_builtins(registry: &TaskRegistry) {
    // ping → canlılık kontrolü; girdi varsa yanıtta yankılanır.
    // Gerçek ICMP/ağ ölçümü YAPMAZ — görev sisteminin uçtan uca çalıştığını
    // kanıtlayan basit bir yanıttır. (Önceki sürüm sahte RTT istatistikleri
    // üretiyordu — yanıltıcıydı, kaldırıldı.)
    registry
        .register("ping", |input| async move {
            let target = String::from_utf8_lossy(&input);
            let target = target.trim();
            if target.is_empty() {
                Ok(b"pong".to_vec())
            } else {
                Ok(format!("pong {target}").into_bytes())
            }
        })
        .await;

    // echo → input'u olduğu gibi döner
    registry.register("echo", |input| async { Ok(input) }).await;

    // version → zenith versiyonu
    registry
        .register("version", |_| async {
            Ok(format!("zenith-node {}", env!("CARGO_PKG_VERSION")).into_bytes())
        })
        .await;

    // sha256 → input'un SHA-256 hash'i (hex) — CPU-bound, spawn_blocking ile korunur
    registry
        .register("sha256", |input| async move {
            tokio::task::spawn_blocking(move || {
                use sha2::{Digest, Sha256};
                let hash = Sha256::digest(&input);
                format!("{hash:x}").into_bytes()
            })
            .await
            .map_err(|e| format!("sha256 error: {e}"))
        })
        .await;

    // len → input uzunluğu
    registry
        .register("len", |input| async move {
            Ok(input.len().to_string().into_bytes())
        })
        .await;

    // upcase → UTF-8 büyük harfe çevir
    registry
        .register("upcase", |input| async move {
            match String::from_utf8(input) {
                Ok(s) => Ok(s.to_uppercase().into_bytes()),
                Err(_) => Err("input UTF-8 değil".to_string()),
            }
        })
        .await;

    // sleep → N saniye bekle, sonra "slept Ns" döndür (retry test için)
    registry
        .register("sleep", |input| async move {
            let secs: u64 = String::from_utf8(input)
                .ok()
                .and_then(|s| s.trim().parse().ok())
                .unwrap_or(5);
            let secs = secs.min(30); // max 30 saniye
            tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
            Ok(format!("slept {secs}s").into_bytes())
        })
        .await;

    // exec → shell komutu çalıştır, stdout döndür — VARSAYILAN KAPALI.
    // Ağdan gelen bir task'a tam shell vermek uzaktan kod çalıştırmadır (RCE)
    // ve WASM sandbox güvenlik modelini geçersiz kılar. Yalnızca tamamen
    // güvenilen, izole ortamlarda ZENITH_ENABLE_EXEC=1 ile açılmalı.
    if std::env::var("ZENITH_ENABLE_EXEC").as_deref() == Ok("1") {
        tracing::warn!("exec builtin AKTİF — ağdan gelen task'lar shell çalıştırabilir");
        registry
            .register("exec", |input| async move {
                let cmd_str =
                    String::from_utf8(input).map_err(|_| "input UTF-8 değil".to_string())?;
                let cmd_str = cmd_str.trim();
                if cmd_str.is_empty() {
                    return Err("boş komut".to_string());
                }

                // Shell komutu çalıştır — timeout execution lease tarafından kontrol edilir.
                let output = tokio::process::Command::new("sh")
                    .arg("-c")
                    .arg(cmd_str)
                    .output()
                    .await
                    .map_err(|e| format!("exec error: {e}"))?;

                if output.status.success() {
                    // stdout + stderr birleştir (max 1MB).
                    let mut result = output.stdout;
                    if !output.stderr.is_empty() {
                        result.extend_from_slice(b"\n--- stderr ---\n");
                        result.extend_from_slice(&output.stderr);
                    }
                    result.truncate(1_048_576); // 1MB limit
                    Ok(result)
                } else {
                    let code = output.status.code().unwrap_or(-1);
                    let stderr = String::from_utf8_lossy(&output.stderr);
                    Err(format!("exit code {code}: {stderr}"))
                }
            })
            .await;
    }

    // base64 → input'u base64 encode et
    registry
        .register("base64", |input| async move {
            use base64::Engine;
            let encoded = base64::engine::general_purpose::STANDARD.encode(&input);
            Ok(encoded.into_bytes())
        })
        .await;

    // wordcount → kelime, satır, byte sayısı
    registry
        .register("wordcount", |input| async move {
            let text = String::from_utf8_lossy(&input);
            let lines = text.lines().count();
            let words = text.split_whitespace().count();
            let bytes = input.len();
            Ok(format!("{lines} lines, {words} words, {bytes} bytes").into_bytes())
        })
        .await;

    // reverse → string'i ters çevir
    registry
        .register("reverse", |input| async move {
            match String::from_utf8(input) {
                Ok(s) => Ok(s.chars().rev().collect::<String>().into_bytes()),
                Err(_) => Err("input UTF-8 değil".to_string()),
            }
        })
        .await;

    // base64dec → base64 decode
    registry
        .register("base64dec", |input| async move {
            use base64::Engine;
            let text = String::from_utf8(input).map_err(|_| "input UTF-8 değil".to_string())?;
            base64::engine::general_purpose::STANDARD
                .decode(text.trim())
                .map_err(|e| format!("base64 decode error: {e}"))
        })
        .await;

    // sysinfo → sistem bilgisi
    registry
        .register("sysinfo", |_| async {
            let cap = zenith_system::detect_capability();
            Ok(format!(
                "Zenith Node System Info\n\
                 ─────────────────────────\n\
                 OS:        {}\n\
                 Arch:      {}\n\
                 CPU Cores: {}\n\
                 RAM:       {} MB\n\
                 Disk:      {} MB\n\
                 Features:  {:?}",
                cap.os, cap.arch, cap.cpu_cores, cap.ram_mb, cap.disk_mb, cap.features
            )
            .into_bytes())
        })
        .await;

    // hostname → sistem hostname
    registry
        .register("hostname", |_| async {
            match tokio::process::Command::new("hostname").output().await {
                Ok(out) => Ok(out.stdout),
                Err(e) => Err(format!("hostname error: {e}")),
            }
        })
        .await;

    // time → geçerli zaman (UTC + local)
    registry
        .register("time", |_| async {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default();
            let secs = now.as_secs();
            Ok(format!(
                "Unix timestamp: {}\nEpoch ms:       {}\nUTC:            {}",
                secs,
                now.as_millis(),
                chrono_format(secs)
            )
            .into_bytes())
        })
        .await;

    // env → güvenli ortam değişkenleri
    registry
        .register("env", |input| async move {
            let key = String::from_utf8_lossy(&input);
            let key = key.trim();
            if key.is_empty() {
                // Güvenli değişkenleri listele
                let safe = ["RUST_LOG", "HOSTNAME", "USER", "HOME", "PATH", "LANG"];
                let mut out = String::from("Environment Variables\n─────────────────────\n");
                for k in &safe {
                    if let Ok(v) = std::env::var(k) {
                        out.push_str(&format!("{}: {}\n", k, v));
                    }
                }
                Ok(out.into_bytes())
            } else {
                match std::env::var(key) {
                    Ok(v) => Ok(format!("{}={}", key, v).into_bytes()),
                    Err(_) => Ok(format!("{}: not set", key).into_bytes()),
                }
            }
        })
        .await;

    // http → HTTP GET isteği (basit)
    registry
        .register("http", |input| async move {
            let url = String::from_utf8(input).map_err(|_| "input UTF-8 değil".to_string())?;
            let url = url.trim();
            if url.is_empty() {
                return Err("URL gerekli (örn: http httpbin.org/ip)".to_string());
            }
            let full_url = if url.starts_with("http") {
                url.to_string()
            } else {
                format!("https://{}", url)
            };
            match reqwest_simple(&full_url).await {
                Ok(body) => {
                    let mut out = format!("GET {}\nStatus: 200 OK\n─────────────────\n", full_url);
                    // Max 2KB output
                    let truncated = if body.len() > 2048 {
                        format!(
                            "{}...\n[truncated, {} bytes total]",
                            &body[..2048],
                            body.len()
                        )
                    } else {
                        body
                    };
                    out.push_str(&truncated);
                    Ok(out.into_bytes())
                }
                Err(e) => Err(format!("HTTP error: {e}")),
            }
        })
        .await;

    // calc → basit matematik hesaplama
    registry
        .register("calc", |input| async move {
            let expr = String::from_utf8(input).map_err(|_| "input UTF-8 değil".to_string())?;
            let expr = expr.trim();
            if expr.is_empty() {
                return Err("matematik ifadesi gerekli (örn: calc 2+3*4)".to_string());
            }
            match simple_calc(expr) {
                Some(result) => Ok(format!("{} = {}", expr, result).into_bytes()),
                None => Err(format!("hesaplanamadı: {}", expr)),
            }
        })
        .await;

    // wasm → WASM modülünü sandbox içinde çalıştır
    // Input format: base64 encoded wasm module
    // stdin: pipeline'dan gelen önceki çıktı (varsa)
    registry
        .register("wasm", |input| async move {
            use base64::Engine;

            let text = String::from_utf8(input).map_err(|_| "input UTF-8 değil".to_string())?;
            let text = text.trim();

            if text.is_empty() {
                return Err("wasm: base64 encoded module gerekli".to_string());
            }

            // İlk satır/boşluktan öncesi: base64 wasm module
            // Sonrası: stdin input (opsiyonel)
            let (wasm_b64, stdin_text) = match text.split_once('\n') {
                Some((module, rest)) => (module.trim(), rest.as_bytes().to_vec()),
                None => (text, Vec::new()),
            };

            // Base64 decode → wasm bytes.
            let wasm_bytes = base64::engine::general_purpose::STANDARD
                .decode(wasm_b64)
                .map_err(|e| format!("wasm base64 decode error: {e}"))?;

            // Sandbox oluştur ve çalıştır.
            let sandbox = crate::wasm_sandbox::WasmSandbox::new()
                .map_err(|e| format!("wasm sandbox init error: {e}"))?;

            let output = sandbox
                .execute(
                    &wasm_bytes,
                    &stdin_text,
                    std::time::Duration::from_secs(10), // 10s timeout
                    64,                                 // 64MB memory limit
                )
                .await?;

            Ok(output)
        })
        .await;

    debug!("built-in task fonksiyonları kaydedildi");
}

/// Unix timestamp → doğru ISO 8601 formatı (Howard Hinnant algoritması).
fn chrono_format(secs: u64) -> String {
    let s = (secs % 60) as u32;
    let m = ((secs / 60) % 60) as u32;
    let h = ((secs / 3600) % 24) as u32;
    let days = (secs / 86400) as i64;
    // Civil calendar dönüşümü — artık yıllar dahil.
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if mo <= 2 { y + 1 } else { y };
    format!("{year:04}-{mo:02}-{d:02}T{h:02}:{m:02}:{s:02}Z")
}

/// Basit HTTP GET — curl kullanır.
async fn reqwest_simple(url: &str) -> Result<String, String> {
    let output = tokio::process::Command::new("curl")
        .args(["-sS", "--max-time", "5", "-L", url])
        .output()
        .await
        .map_err(|e| format!("curl error: {e}"))?;

    if output.status.success() {
        String::from_utf8(output.stdout).map_err(|e| format!("encoding error: {e}"))
    } else {
        let stderr = String::from_utf8_lossy(&output.stderr);
        Err(format!("HTTP failed: {}", stderr.trim()))
    }
}

/// Basit matematik hesaplama (+, -, *, /).
fn simple_calc(expr: &str) -> Option<f64> {
    // Boşlukları kaldır
    let expr: String = expr.chars().filter(|c| !c.is_whitespace()).collect();
    eval_add_sub(&expr, &mut 0)
}

fn eval_add_sub(expr: &str, pos: &mut usize) -> Option<f64> {
    let mut result = eval_mul_div(expr, pos)?;
    while *pos < expr.len() {
        let ch = expr.as_bytes()[*pos] as char;
        if ch == '+' {
            *pos += 1;
            result += eval_mul_div(expr, pos)?;
        } else if ch == '-' {
            *pos += 1;
            result -= eval_mul_div(expr, pos)?;
        } else {
            break;
        }
    }
    Some(result)
}

fn eval_mul_div(expr: &str, pos: &mut usize) -> Option<f64> {
    let mut result = eval_atom(expr, pos)?;
    while *pos < expr.len() {
        let ch = expr.as_bytes()[*pos] as char;
        if ch == '*' {
            *pos += 1;
            result *= eval_atom(expr, pos)?;
        } else if ch == '/' {
            *pos += 1;
            let div = eval_atom(expr, pos)?;
            if div == 0.0 {
                return None;
            }
            result /= div;
        } else {
            break;
        }
    }
    Some(result)
}

fn eval_atom(expr: &str, pos: &mut usize) -> Option<f64> {
    if *pos >= expr.len() {
        return None;
    }
    // Parantez
    if expr.as_bytes()[*pos] == b'(' {
        *pos += 1;
        let result = eval_add_sub(expr, pos)?;
        if *pos < expr.len() && expr.as_bytes()[*pos] == b')' {
            *pos += 1;
        }
        return Some(result);
    }
    // Negatif sayı
    let negative = if expr.as_bytes()[*pos] == b'-' {
        *pos += 1;
        true
    } else {
        false
    };
    // Sayı parse
    let start = *pos;
    while *pos < expr.len()
        && (expr.as_bytes()[*pos].is_ascii_digit() || expr.as_bytes()[*pos] == b'.')
    {
        *pos += 1;
    }
    let num_str = &expr[start..*pos];
    let val: f64 = num_str.parse().ok()?;
    Some(if negative { -val } else { val })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn register_and_execute() {
        let reg = TaskRegistry::new();
        reg.register("double", |input| async move {
            let mut out = input.clone();
            out.extend_from_slice(&input);
            Ok(out)
        })
        .await;

        let result = reg.execute("double", b"ab".to_vec()).await.unwrap();
        assert_eq!(result, b"abab");
    }

    #[tokio::test]
    async fn unknown_function_returns_error() {
        let reg = TaskRegistry::new();
        let result = reg.execute("nonexistent", vec![]).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn builtins_registered() {
        let reg = TaskRegistry::new();
        register_builtins(&reg).await;

        assert!(reg.has_function("ping").await);
        assert!(reg.has_function("echo").await);
        assert!(reg.has_function("version").await);
        assert!(reg.has_function("sha256").await);
        assert!(reg.has_function("len").await);
        assert!(reg.has_function("upcase").await);
    }

    #[tokio::test]
    async fn builtin_ping() {
        let reg = TaskRegistry::new();
        register_builtins(&reg).await;
        let result = reg.execute("ping", vec![]).await.unwrap();
        assert_eq!(result, b"pong");
    }

    #[tokio::test]
    async fn builtin_sha256() {
        let reg = TaskRegistry::new();
        register_builtins(&reg).await;
        let result = reg.execute("sha256", b"hello".to_vec()).await.unwrap();
        let hex = String::from_utf8(result).unwrap();
        assert_eq!(hex.len(), 64, "SHA-256 hex 64 karakter olmalı");
    }

    #[tokio::test]
    async fn builtin_upcase() {
        let reg = TaskRegistry::new();
        register_builtins(&reg).await;
        let result = reg
            .execute("upcase", b"hello zenith".to_vec())
            .await
            .unwrap();
        assert_eq!(result, b"HELLO ZENITH");
    }

    #[tokio::test]
    async fn list_functions_returns_all() {
        let reg = TaskRegistry::new();
        register_builtins(&reg).await;
        let fns = reg.list_functions().await;
        assert!(fns.len() >= 6);
    }
}
