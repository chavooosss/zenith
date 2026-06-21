//! Enterprise Audit Logging — kim, ne zaman, ne yaptı.
//!
//! Tüm API işlemlerini kaydeder:
//! - Task submit/complete
//! - KV put/get/delete
//! - File upload/delete
//! - Plugin load/unload
//! - Auth login/failure
//!
//! Ring buffer yapısı: son N olayı tutar (varsayılan: 1000).
//! REST API: GET /v1/audit?limit=&user=&action=

use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::info;

/// Audit olayının türü.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type")]
pub enum AuditAction {
    TaskSubmit {
        task_id: String,
        command: String,
    },
    TaskComplete {
        task_id: String,
    },
    TaskFailed {
        task_id: String,
        error: String,
    },
    KvPut {
        key: String,
    },
    KvGet {
        key: String,
    },
    KvDelete {
        key: String,
    },
    FileUpload {
        path: String,
    },
    FileDelete {
        path: String,
    },
    PluginLoad {
        name: String,
    },
    PluginUnload {
        name: String,
    },
    AuthLogin {
        user: String,
    },
    AuthFailure {
        reason: String,
    },
    TokenGenerated {
        subject: String,
        scopes: Vec<String>,
    },
}

impl AuditAction {
    pub fn action_name(&self) -> &str {
        match self {
            Self::TaskSubmit { .. } => "task_submit",
            Self::TaskComplete { .. } => "task_complete",
            Self::TaskFailed { .. } => "task_failed",
            Self::KvPut { .. } => "kv_put",
            Self::KvGet { .. } => "kv_get",
            Self::KvDelete { .. } => "kv_delete",
            Self::FileUpload { .. } => "file_upload",
            Self::FileDelete { .. } => "file_delete",
            Self::PluginLoad { .. } => "plugin_load",
            Self::PluginUnload { .. } => "plugin_unload",
            Self::AuthLogin { .. } => "auth_login",
            Self::AuthFailure { .. } => "auth_failure",
            Self::TokenGenerated { .. } => "token_generated",
        }
    }
}

/// Tek bir audit kaydı.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEntry {
    pub timestamp: String,
    pub action: AuditAction,
    pub source: String,
    pub user: Option<String>,
    pub endpoint: String,
    pub status_code: u16,
}

/// Audit Logger — olayları ring buffer'da saklar (opsiyonel SQLite ile kalıcı).
#[derive(Debug)]
pub struct AuditLogger {
    entries: RwLock<VecDeque<AuditEntry>>,
    max_capacity: usize,
    db: Option<std::sync::Mutex<rusqlite::Connection>>,
}

impl AuditLogger {
    pub fn new(max_capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            entries: RwLock::new(VecDeque::with_capacity(max_capacity)),
            max_capacity,
            db: None,
        })
    }

    /// Persistent AuditLogger aç — SQLite ile diske yazar.
    pub fn open(path: &std::path::Path, max_capacity: usize) -> Result<Arc<Self>, String> {
        let conn = rusqlite::Connection::open(path)
            .map_err(|e| format!("audit sqlite open error: {e}"))?;

        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(|e| format!("audit pragma error: {e}"))?;

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS audit (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp   TEXT NOT NULL,
                action_json TEXT NOT NULL,
                source      TEXT NOT NULL,
                user        TEXT,
                endpoint    TEXT NOT NULL,
                status_code INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_audit_action
                ON audit(json_extract(action_json, '$.type'));
            CREATE INDEX IF NOT EXISTS idx_audit_user ON audit(user);",
        )
        .map_err(|e| format!("audit table create error: {e}"))?;

        // Son N kaydı belleğe yükle.
        let mut entries = VecDeque::with_capacity(max_capacity);
        {
            let mut stmt = conn
                .prepare(
                    "SELECT timestamp, action_json, source, user, endpoint, status_code
                     FROM audit ORDER BY id DESC LIMIT ?1",
                )
                .map_err(|e| format!("audit prepare error: {e}"))?;
            let rows = stmt
                .query_map(rusqlite::params![max_capacity as i64], |row| {
                    let action_json: String = row.get(1)?;
                    let action: AuditAction = serde_json::from_str(&action_json).map_err(|e| {
                        rusqlite::Error::FromSqlConversionFailure(
                            1,
                            rusqlite::types::Type::Text,
                            Box::new(e),
                        )
                    })?;
                    Ok(AuditEntry {
                        timestamp: row.get(0)?,
                        action,
                        source: row.get(2)?,
                        user: row.get(3)?,
                        endpoint: row.get(4)?,
                        status_code: row.get::<_, i64>(5)? as u16,
                    })
                })
                .map_err(|e| format!("audit query error: {e}"))?;

            let mut loaded: Vec<AuditEntry> = rows.flatten().collect();
            loaded.reverse(); // En eskiden en yeniye sırala.
            entries.extend(loaded);
        }

        let count = entries.len();
        tracing::info!(path = %path.display(), count, "audit logger açıldı (persistent)");

        Ok(Arc::new(Self {
            entries: RwLock::new(entries),
            max_capacity,
            db: Some(std::sync::Mutex::new(conn)),
        }))
    }

    /// SQLite'a yaz (varsa).
    fn persist(&self, entry: &AuditEntry) {
        if let Some(db) = &self.db {
            if let Ok(conn) = db.lock() {
                let action_json = serde_json::to_string(&entry.action).unwrap_or_default();
                let _ = conn.execute(
                    "INSERT INTO audit (timestamp, action_json, source, user, endpoint, status_code)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    rusqlite::params![
                        entry.timestamp,
                        action_json,
                        entry.source,
                        entry.user,
                        entry.endpoint,
                        entry.status_code as i64,
                    ],
                );
            }
        }
    }

    pub async fn log(
        &self,
        action: AuditAction,
        source: &str,
        user: Option<&str>,
        endpoint: &str,
        status_code: u16,
    ) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let entry = AuditEntry {
            timestamp: format_time(now),
            action,
            source: source.to_string(),
            user: user.map(String::from),
            endpoint: endpoint.to_string(),
            status_code,
        };

        info!(
            action = entry.action.action_name(),
            source, endpoint, status_code, "audit log"
        );

        // SQLite'a yaz (varsa).
        self.persist(&entry);

        let mut entries = self.entries.write().await;
        if entries.len() >= self.max_capacity {
            entries.pop_front();
        }
        entries.push_back(entry);
    }

    pub async fn get_entries(
        &self,
        limit: Option<usize>,
        user_filter: Option<&str>,
        action_filter: Option<&str>,
    ) -> Vec<AuditEntry> {
        let entries = self.entries.read().await;
        let filtered: Vec<AuditEntry> = entries
            .iter()
            .filter(|e| {
                if let Some(u) = user_filter {
                    if e.user.as_deref() != Some(u) {
                        return false;
                    }
                }
                if let Some(a) = action_filter {
                    if e.action.action_name() != a {
                        return false;
                    }
                }
                true
            })
            .cloned()
            .collect();

        match limit {
            Some(n) => filtered.into_iter().rev().take(n).collect(),
            None => filtered,
        }
    }

    pub async fn clear(&self) {
        self.entries.write().await.clear();
    }
}

/// Unix timestamp → doğru ISO 8601 formatı (Howard Hinnant algoritması).
fn format_time(secs: u64) -> String {
    let s = (secs % 60) as u32;
    let m = ((secs / 60) % 60) as u32;
    let h = ((secs / 3600) % 24) as u32;
    let days = (secs / 86400) as i64;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn log_and_retrieve() {
        let logger = AuditLogger::new(100);
        logger
            .log(
                AuditAction::TaskSubmit {
                    task_id: "t1".into(),
                    command: "ping".into(),
                },
                "api",
                Some("admin"),
                "POST /v1/tasks",
                202,
            )
            .await;

        let entries = logger.get_entries(None, None, None).await;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].action.action_name(), "task_submit");
    }

    #[tokio::test]
    async fn filter_by_user() {
        let logger = AuditLogger::new(100);
        logger
            .log(
                AuditAction::KvPut { key: "a".into() },
                "api",
                Some("alice"),
                "PUT /v1/kv/a",
                200,
            )
            .await;
        logger
            .log(
                AuditAction::KvPut { key: "b".into() },
                "api",
                Some("bob"),
                "PUT /v1/kv/b",
                200,
            )
            .await;

        let alice = logger.get_entries(None, Some("alice"), None).await;
        assert_eq!(alice.len(), 1);
    }

    #[tokio::test]
    async fn filter_by_action() {
        let logger = AuditLogger::new(100);
        logger
            .log(
                AuditAction::KvPut { key: "x".into() },
                "api",
                None,
                "PUT /v1/kv/x",
                200,
            )
            .await;
        logger
            .log(
                AuditAction::TaskSubmit {
                    task_id: "t".into(),
                    command: "echo".into(),
                },
                "api",
                None,
                "POST /v1/tasks",
                202,
            )
            .await;

        let kv_only = logger.get_entries(None, None, Some("kv_put")).await;
        assert_eq!(kv_only.len(), 1);
    }

    #[tokio::test]
    async fn respects_max_capacity() {
        let logger = AuditLogger::new(3);
        for i in 0..5 {
            logger
                .log(
                    AuditAction::KvPut {
                        key: format!("k{i}"),
                    },
                    "api",
                    None,
                    "PUT /v1/kv",
                    200,
                )
                .await;
        }

        let entries = logger.get_entries(None, None, None).await;
        assert_eq!(entries.len(), 3);
    }

    #[tokio::test]
    async fn clear_removes_all() {
        let logger = AuditLogger::new(100);
        logger
            .log(
                AuditAction::KvPut { key: "x".into() },
                "api",
                None,
                "PUT",
                200,
            )
            .await;
        assert_eq!(logger.get_entries(None, None, None).await.len(), 1);

        logger.clear().await;
        assert_eq!(logger.get_entries(None, None, None).await.len(), 0);
    }
}
