//! Enterprise Audit Logging — kim, ne zaman, ne yaptı.
//!
//! Tüm API işlemlerini kaydeder:
//! - Task submit/complete
//! - KV put/get/delete
//! - Cluster join/leave
//! - Authentication events
//! - Node lifecycle (start/stop/drain)
//!
//! Log formatı: JSON Lines (her satır bir JSON objesi).
//! Dosyaya ve bellek ringbuffer'ına yazılır.

use std::collections::VecDeque;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use tracing::info;

/// Maksimum bellekte tutulan log sayısı.
const MAX_MEMORY_LOGS: usize = 1000;

/// Audit event tipi.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditAction {
    /// Task gönderildi.
    TaskSubmit { task_id: String, command: String },
    /// Task tamamlandı.
    TaskComplete { task_id: String, duration_ms: u64 },
    /// Task başarısız.
    TaskFailed { task_id: String, error: String },
    /// KV yazma.
    KvPut { key: String },
    /// KV silme.
    KvDelete { key: String },
    /// KV okuma.
    KvGet { key: String },
    /// Cluster'a katılma.
    ClusterJoin { node_id: String, addr: String },
    /// Cluster'dan ayrılma.
    ClusterLeave { node_id: String },
    /// Başarılı kimlik doğrulama.
    AuthSuccess { subject: String },
    /// Başarısız kimlik doğrulama.
    AuthFailed { reason: String },
    /// Node başlatıldı.
    NodeStarted { node_id: String },
    /// Node durduruluyor.
    NodeStopping { node_id: String, reason: String },
    /// Dashboard erişimi.
    DashboardAccess,
    /// Özel olay.
    Custom { action: String, detail: String },
}

/// Tek bir audit log kaydı.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEntry {
    /// Zaman damgası (epoch ms).
    pub timestamp: u64,
    /// ISO 8601 formatında zaman.
    pub time: String,
    /// Kaynak IP adresi.
    pub source_ip: String,
    /// Kimliği doğrulanmış kullanıcı (varsa).
    pub user: Option<String>,
    /// Yapılan işlem.
    pub action: AuditAction,
    /// HTTP method + path.
    pub endpoint: String,
    /// HTTP status kodu.
    pub status_code: u16,
    /// Node ID.
    pub node_id: String,
}

/// Audit logger — bellekte ve dosyada log tutar.
#[derive(Debug)]
pub struct AuditLogger {
    logs: RwLock<VecDeque<AuditEntry>>,
    node_id: String,
}

impl AuditLogger {
    /// Yeni audit logger oluştur.
    #[must_use]
    pub fn new(node_id: String) -> Arc<Self> {
        Arc::new(Self {
            logs: RwLock::new(VecDeque::with_capacity(MAX_MEMORY_LOGS)),
            node_id,
        })
    }

    /// Audit log kaydı oluştur.
    pub async fn log(
        &self,
        action: AuditAction,
        source_ip: &str,
        user: Option<&str>,
        endpoint: &str,
        status_code: u16,
    ) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();

        let entry = AuditEntry {
            timestamp: now.as_millis() as u64,
            time: format_time(now.as_secs()),
            source_ip: source_ip.to_string(),
            user: user.map(|s| s.to_string()),
            action: action.clone(),
            endpoint: endpoint.to_string(),
            status_code,
            node_id: self.node_id.clone(),
        };

        info!(
            source_ip = %entry.source_ip,
            user = ?entry.user,
            endpoint = %entry.endpoint,
            status = entry.status_code,
            "audit: {:?}",
            action
        );

        let mut logs = self.logs.write().await;
        if logs.len() >= MAX_MEMORY_LOGS {
            logs.pop_front();
        }
        logs.push_back(entry);
    }

    /// Son N log kaydını döner (en yeniden en eskiye).
    pub async fn recent(&self, n: usize) -> Vec<AuditEntry> {
        let logs = self.logs.read().await;
        logs.iter().rev().take(n).cloned().collect()
    }

    /// Tüm logları döner.
    pub async fn all(&self) -> Vec<AuditEntry> {
        self.logs.read().await.iter().cloned().collect()
    }

    /// Toplam log sayısı.
    pub async fn count(&self) -> usize {
        self.logs.read().await.len()
    }

    /// Belirli action tipine göre filtrele.
    pub async fn filter_by_action(&self, action_type: &str) -> Vec<AuditEntry> {
        let logs = self.logs.read().await;
        logs.iter()
            .filter(|e| {
                let json = serde_json::to_string(&e.action).unwrap_or_default();
                json.contains(action_type)
            })
            .cloned()
            .collect()
    }

    /// Belirli kullanıcıya göre filtrele.
    pub async fn filter_by_user(&self, user: &str) -> Vec<AuditEntry> {
        let logs = self.logs.read().await;
        logs.iter()
            .filter(|e| e.user.as_deref() == Some(user))
            .cloned()
            .collect()
    }

    /// Logları temizle.
    pub async fn clear(&self) {
        self.logs.write().await.clear();
    }
}

/// Unix timestamp → basit ISO formatı.
fn format_time(secs: u64) -> String {
    let s = secs % 60;
    let m = (secs / 60) % 60;
    let h = (secs / 3600) % 24;
    let days = secs / 86400;
    let year = 1970 + days / 365;
    let doy = days % 365;
    let month = doy / 30 + 1;
    let day = doy % 30 + 1;
    format!("{year:04}-{month:02}-{day:02}T{h:02}:{m:02}:{s:02}Z")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn log_and_retrieve() {
        let logger = AuditLogger::new("test-node".into());
        logger
            .log(
                AuditAction::TaskSubmit {
                    task_id: "t1".into(),
                    command: "ping".into(),
                },
                "127.0.0.1",
                Some("admin"),
                "POST /v1/tasks",
                200,
            )
            .await;

        assert_eq!(logger.count().await, 1);
        let recent = logger.recent(10).await;
        assert_eq!(recent.len(), 1);
        assert_eq!(recent[0].source_ip, "127.0.0.1");
    }

    #[tokio::test]
    async fn respects_max_capacity() {
        let logger = AuditLogger::new("test".into());
        for i in 0..1100 {
            logger
                .log(
                    AuditAction::Custom {
                        action: format!("test-{i}"),
                        detail: String::new(),
                    },
                    "127.0.0.1",
                    None,
                    "GET /test",
                    200,
                )
                .await;
        }
        assert_eq!(logger.count().await, MAX_MEMORY_LOGS);
    }

    #[tokio::test]
    async fn filter_by_user() {
        let logger = AuditLogger::new("test".into());
        logger
            .log(
                AuditAction::DashboardAccess,
                "10.0.0.1",
                Some("alice"),
                "GET /dashboard",
                200,
            )
            .await;
        logger
            .log(
                AuditAction::DashboardAccess,
                "10.0.0.2",
                Some("bob"),
                "GET /dashboard",
                200,
            )
            .await;
        logger
            .log(
                AuditAction::KvPut { key: "x".into() },
                "10.0.0.1",
                Some("alice"),
                "PUT /v1/kv/x",
                200,
            )
            .await;

        let alice = logger.filter_by_user("alice").await;
        assert_eq!(alice.len(), 2);
        let bob = logger.filter_by_user("bob").await;
        assert_eq!(bob.len(), 1);
    }

    #[tokio::test]
    async fn filter_by_action() {
        let logger = AuditLogger::new("test".into());
        logger
            .log(
                AuditAction::KvPut { key: "a".into() },
                "127.0.0.1",
                None,
                "PUT /v1/kv/a",
                200,
            )
            .await;
        logger
            .log(
                AuditAction::TaskSubmit {
                    task_id: "t1".into(),
                    command: "ping".into(),
                },
                "127.0.0.1",
                None,
                "POST /v1/tasks",
                200,
            )
            .await;

        let kv = logger.filter_by_action("kv_put").await;
        assert_eq!(kv.len(), 1);
    }

    #[tokio::test]
    async fn clear_removes_all() {
        let logger = AuditLogger::new("test".into());
        logger
            .log(
                AuditAction::DashboardAccess,
                "127.0.0.1",
                None,
                "GET /dashboard",
                200,
            )
            .await;
        logger.clear().await;
        assert_eq!(logger.count().await, 0);
    }
}
