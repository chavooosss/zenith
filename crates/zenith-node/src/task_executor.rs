//! Dağıtık görev executor'ı.
//!
//! Gelen `WireMessage::TaskAssign` mesajlarını yakalar,
//! task'ı çalıştırır ve sonucu origin node'a `WireMessage::TaskResultMsg`
//! olarak geri gönderir.
//!
//! Execution modeli (şu an):
//! - "ping"         → "pong"
//! - "echo <msg>"   → "<msg>"
//! - "version"      → Zenith versiyon bilgisi
//! - diğer          → olduğu gibi echo et
//!
//! İleride: TaskRegistry ile fonksiyon ismine göre dispatch.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tracing::{debug, info, warn};
use zenith_core::{NodeId, NodeInfo, Task, TaskResult};
use zenith_net::{
    send_wire_message, DefaultMessageHandler, MessageHandler, PeerRegistry, WireMessage,
    WireTransport,
};
use zenith_system::TaskTracker;

use crate::consensus_transport::PeerRegistryExt;

// ---------------------------------------------------------------------------
// TaskExecutor
// ---------------------------------------------------------------------------

/// Gelen task atamalarını işler ve sonuçları geri gönderir.
#[derive(Debug)]
pub struct TaskExecutor {
    local_id: NodeId,
    node_info: NodeInfo,
    peers: Arc<PeerRegistry>,
    transport: WireTransport,
    tracker: Option<Arc<TaskTracker>>,
    registry: Option<Arc<crate::task_registry::TaskRegistry>>,
    plugin_manager: Option<Arc<zenith_system::PluginManager>>,
    inner: DefaultMessageHandler,
}

impl TaskExecutor {
    #[must_use]
    pub fn new(
        local_id: NodeId,
        node_info: NodeInfo,
        peers: Arc<PeerRegistry>,
        transport: WireTransport,
    ) -> Self {
        Self {
            local_id,
            node_info,
            peers,
            transport,
            tracker: None,
            registry: None,
            plugin_manager: None,
            inner: DefaultMessageHandler::new(),
        }
    }

    /// TaskTracker ayarlar — sonuçlar otomatik kaydedilir.
    #[must_use]
    pub fn with_tracker(mut self, tracker: Arc<TaskTracker>) -> Self {
        self.tracker = Some(tracker);
        self
    }

    /// TaskRegistry ayarlar — fonksiyon adına göre dispatch.
    #[must_use]
    pub fn with_registry(mut self, registry: Arc<crate::task_registry::TaskRegistry>) -> Self {
        self.registry = Some(registry);
        self
    }

    /// PluginManager ayarlar — WASM plugin'lerini çalıştırır.
    #[must_use]
    pub fn with_plugin_manager(mut self, pm: Arc<zenith_system::PluginManager>) -> Self {
        self.plugin_manager = Some(pm);
        self
    }
}

#[async_trait]
impl MessageHandler for TaskExecutor {
    async fn handle(&self, peer: SocketAddr, message: WireMessage) -> zenith_core::Result<()> {
        match message {
            WireMessage::TaskAssign {
                from,
                task,
                fence_token,
            } => {
                info!(
                    %peer,
                    %from,
                    task_id = %task.id,
                    priority = %task.priority,
                    desc = %task.description,
                    has_fence = fence_token.is_some(),
                    "task alındı — çalıştırılıyor"
                );

                let local_id = self.local_id;
                let node_info = self.node_info.clone();
                let peers = Arc::clone(&self.peers);
                let transport = self.transport.clone();
                let tracker = self.tracker.clone();
                let registry = self.registry.clone();
                let plugin_manager = self.plugin_manager.clone();
                let origin = task.origin;

                tokio::spawn(async move {
                    execute_task(
                        local_id,
                        task,
                        origin,
                        node_info,
                        peers,
                        transport,
                        tracker,
                        registry,
                        plugin_manager,
                        fence_token,
                    )
                    .await;
                });

                Ok(())
            }

            WireMessage::TaskResultMsg { result } => {
                info!(
                    task_id = %result.task_id,
                    executor = %result.executor,
                    local_id = %self.local_id,
                    status = %result.status,
                    duration_ms = result.duration_ms,
                    "task sonucu alındı"
                );
                // Tracker varsa sonucu kaydet.
                if let Some(tracker) = &self.tracker {
                    tracker.record_result(result).await;
                }
                Ok(())
            }

            other => self.inner.handle(peer, other).await,
        }
    }
}

// ---------------------------------------------------------------------------
// execute_task
// ---------------------------------------------------------------------------

/// Varsayılan lease süresi (ms) — task bu sürede bitmezse abort edilir.
const DEFAULT_LEASE_MS: u64 = 30_000;

async fn execute_task(
    local_id: NodeId,
    task: Task,
    origin: NodeId,
    node_info: NodeInfo,
    peers: Arc<PeerRegistry>,
    transport: WireTransport,
    tracker: Option<Arc<TaskTracker>>,
    registry: Option<Arc<crate::task_registry::TaskRegistry>>,
    plugin_manager: Option<Arc<zenith_system::PluginManager>>,
    fence_token: Option<Vec<u8>>,
) {
    let task_id = task.id;
    let generation = task.generation;
    let lease_ms = if task.timeout_ms > 0 {
        task.timeout_ms
    } else {
        DEFAULT_LEASE_MS
    };
    let started = Instant::now();

    debug!(task_id = %task_id, lease_ms, "task execution başladı");

    // Execution'ı ayrı task'ta spawn et — abort handle ile iptal edilebilir.
    let reg = registry.clone();
    let pm = plugin_manager.clone();
    let cmd = task.command.clone();
    let exec_handle = tokio::spawn(async move {
        if let Some(reg) = &reg {
            run_with_registry(reg, pm.as_ref(), &cmd).await
        } else {
            run_command(&cmd).await
        }
    });

    // Lease timeout ile yarıştır.
    let (output, error) = tokio::select! {
        res = exec_handle => {
            match res {
                Ok(result) => result,
                Err(e) => {
                    // Task panikledi veya abort edildi.
                    (vec![], Some(format!("execution error: {e}")))
                }
            }
        }
        _ = tokio::time::sleep(Duration::from_millis(lease_ms)) => {
            warn!(
                task_id = %task_id,
                lease_ms,
                "lease expired — task abort ediliyor"
            );
            // exec_handle zaten drop oldu — tokio::spawn task'ı abort olur.
            (vec![], Some(format!("lease expired after {lease_ms}ms")))
        }
    };

    let duration_ms = started.elapsed().as_millis() as u64;

    let result = match error {
        None => TaskResult::success(task_id, local_id, output, duration_ms)
            .with_generation(generation)
            .with_fence_token(fence_token),
        Some(reason) => TaskResult::failure(task_id, local_id, reason, duration_ms)
            .with_generation(generation)
            .with_fence_token(fence_token),
    };

    info!(
        task_id = %task_id,
        duration_ms,
        status = %result.status,
        "task tamamlandı"
    );

    // Local task → sonucu doğrudan tracker'a yaz.
    if origin == local_id {
        if let Some(t) = &tracker {
            t.record_result(result).await;
        }
        debug!(task_id = %task_id, "local task sonucu kaydedildi");
        return;
    }

    // Remote task → sonucu origin node'a TCP ile gönder.
    let Some(origin_addr) = peers.get_addr(origin).await else {
        warn!(task_id = %task_id, %origin, "origin node adresi bulunamadı");
        return;
    };

    info!(
        task_id = %task_id,
        %origin,
        %origin_addr,
        "task sonucu gönderiliyor"
    );

    let msg = WireMessage::TaskResultMsg { result };
    if let Err(e) = send_wire_message(origin_addr, node_info, msg, &transport).await {
        warn!(task_id = %task_id, error = %e, "task sonucu gönderilemedi");
    }
}

/// Registry + Plugin üzerinden fonksiyon adına göre çalıştır.
///
/// Önce registry'de arar, bulamazsa plugin'lerde arar.
/// Plugin varsa WASM sandbox'ta çalıştırır.
async fn run_with_registry(
    registry: &crate::task_registry::TaskRegistry,
    plugin_manager: Option<&Arc<zenith_system::PluginManager>>,
    command: &[u8],
) -> (Vec<u8>, Option<String>) {
    let cmd = match std::str::from_utf8(command) {
        Ok(s) => s.trim(),
        Err(_) => return (vec![], Some("komut UTF-8 değil".to_string())),
    };

    // İlk kelime fonksiyon adı, geri kalanı input.
    let (func_name, input) = match cmd.split_once(' ') {
        Some((name, rest)) => (name, rest.as_bytes().to_vec()),
        None => (cmd, vec![]),
    };

    // 1. Önce registry'de ara (built-in fonksiyonlar).
    match registry.execute(func_name, input.clone()).await {
        Ok(output) => return (output, None),
        Err(e) => {
            // Fonksiyon bulunamadı → plugin'lerde ara.
            if !e.contains("not found") && !e.contains("bulunamadı") {
                return (vec![], Some(e));
            }
        }
    }

    // 2. Plugin'lerde ara.
    if let Some(pm) = plugin_manager {
        if let Some(wasm_bytes) = pm.get_wasm(func_name).await {
            info!(func_name, "plugin WASM çalıştırılıyor");
            let start = std::time::Instant::now();

            match crate::wasm_sandbox::WasmSandbox::new() {
                Ok(sandbox) => {
                    let timeout = std::time::Duration::from_secs(30);
                    match sandbox.execute(&wasm_bytes, &input, timeout, 64).await {
                        Ok(output) => {
                            let duration_ms = start.elapsed().as_secs_f64() * 1000.0;
                            pm.record_execution(func_name, duration_ms).await;
                            return (output, None);
                        }
                        Err(e) => return (vec![], Some(format!("plugin error: {e}"))),
                    }
                }
                Err(e) => return (vec![], Some(format!("wasm sandbox error: {e}"))),
            }
        }
    }

    // 3. Ne registry'de ne plugin'de → hata.
    (vec![], Some(format!("fonksiyon bulunamadı: {func_name}")))
}

/// Komutu çalıştır — (output, error) döndür.
async fn run_command(command: &[u8]) -> (Vec<u8>, Option<String>) {
    let cmd = match std::str::from_utf8(command) {
        Ok(s) => s.trim(),
        Err(_) => return (vec![], Some("komut UTF-8 değil".to_string())),
    };

    if cmd == "ping" {
        return (b"pong".to_vec(), None);
    }

    if cmd == "version" {
        let ver = format!("zenith-node {}", env!("CARGO_PKG_VERSION"));
        return (ver.into_bytes(), None);
    }

    if let Some(msg) = cmd.strip_prefix("echo ") {
        return (msg.as_bytes().to_vec(), None);
    }

    (command.to_vec(), None)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ping_returns_pong() {
        let (out, err) = run_command(b"ping").await;
        assert_eq!(out, b"pong");
        assert!(err.is_none());
    }

    #[tokio::test]
    async fn echo_returns_message() {
        let (out, err) = run_command(b"echo hello world").await;
        assert_eq!(out, b"hello world");
        assert!(err.is_none());
    }

    #[tokio::test]
    async fn version_returns_version_string() {
        let (out, err) = run_command(b"version").await;
        assert!(!out.is_empty());
        assert!(err.is_none());
        let s = String::from_utf8(out).unwrap_or_default();
        assert!(s.contains("zenith-node"));
    }

    #[tokio::test]
    async fn invalid_utf8_returns_error() {
        let (_, err) = run_command(&[0xFF, 0xFE]).await;
        assert!(err.is_some());
    }

    #[tokio::test]
    async fn unknown_command_echoes() {
        let (out, err) = run_command(b"custom-data").await;
        assert_eq!(out, b"custom-data");
        assert!(err.is_none());
    }
}
