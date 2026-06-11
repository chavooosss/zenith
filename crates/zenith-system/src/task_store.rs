//! SQLite-backed persistent task storage.
//!
//! Task state değişimlerini diske yazar, restart'tan sonra yükler.
//! Async runtime'ı bloklamamak için tüm SQLite operasyonları
//! `spawn_blocking` ile ayrı thread'de çalışır.

use std::path::Path;
use std::sync::Mutex;

use rusqlite::{params, Connection};
use tracing::{debug, info, warn};
use zenith_core::TaskStatus;

use crate::task_tracker::TrackedTask;

/// Persistent task store — SQLite ile disk'e yazar.
pub struct TaskStore {
    conn: Mutex<Connection>,
}

impl std::fmt::Debug for TaskStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskStore").finish_non_exhaustive()
    }
}

impl TaskStore {
    /// Yeni store oluştur veya mevcut veritabanını aç.
    pub fn open(path: &Path) -> Result<Self, rusqlite::Error> {
        let conn = Connection::open(path)?;

        // WAL mode — concurrent read + write performansı.
        conn.pragma_update(None, "journal_mode", "WAL")?;

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS tasks (
                id              TEXT PRIMARY KEY,
                description     TEXT NOT NULL DEFAULT '',
                priority        TEXT NOT NULL DEFAULT 'normal',
                status          TEXT NOT NULL DEFAULT 'pending',
                origin          TEXT NOT NULL,
                assigned_to     TEXT,
                output_text     TEXT,
                command         BLOB NOT NULL DEFAULT x'',
                generation      INTEGER NOT NULL DEFAULT 0,
                created_at      INTEGER NOT NULL,
                updated_at      INTEGER NOT NULL DEFAULT 0,
                result_json     TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);
            CREATE INDEX IF NOT EXISTS idx_tasks_created ON tasks(created_at);",
        )?;

        info!(path = %path.display(), "task store açıldı");
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// In-memory store (test için).
    pub fn in_memory() -> Result<Self, rusqlite::Error> {
        let store = Self {
            conn: Mutex::new(Connection::open_in_memory()?),
        };
        let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute_batch(
            "CREATE TABLE tasks (
                id              TEXT PRIMARY KEY,
                description     TEXT NOT NULL DEFAULT '',
                priority        TEXT NOT NULL DEFAULT 'normal',
                status          TEXT NOT NULL DEFAULT 'pending',
                origin          TEXT NOT NULL,
                assigned_to     TEXT,
                output_text     TEXT,
                command         BLOB NOT NULL DEFAULT x'',
                generation      INTEGER NOT NULL DEFAULT 0,
                created_at      INTEGER NOT NULL,
                updated_at      INTEGER NOT NULL DEFAULT 0,
                result_json     TEXT
            );",
        )?;
        drop(conn);
        Ok(store)
    }

    /// Task kaydet veya güncelle (upsert).
    pub fn upsert(&self, task: &TrackedTask) {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let status_str = status_to_string(&task.status);
        let assigned = task.assigned_to.map(|n| n.to_string());
        let result_json = task
            .result
            .as_ref()
            .map(|r| serde_json::to_string(r).unwrap_or_default());

        if let Err(e) = conn.execute(
            "INSERT INTO tasks (id, description, priority, status, origin, assigned_to,
                output_text, command, generation, created_at, updated_at, result_json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
             ON CONFLICT(id) DO UPDATE SET
                status = excluded.status,
                assigned_to = excluded.assigned_to,
                output_text = excluded.output_text,
                generation = excluded.generation,
                updated_at = excluded.updated_at,
                result_json = excluded.result_json",
            params![
                task.id.to_string(),
                task.description,
                format!("{:?}", task.priority),
                status_str,
                task.origin.to_string(),
                assigned,
                task.output_text,
                task.command,
                task.current_generation,
                task.created_at,
                zenith_core::now_epoch_millis(),
                result_json,
            ],
        ) {
            warn!(error = %e, "task SQLite upsert başarısız");
        } else {
            debug!(task_id = %task.id, "task SQLite'a yazıldı");
        }
    }

    /// Tüm task'ları yükle.
    pub fn load_all(&self) -> Vec<StoredTask> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = match conn.prepare(
            "SELECT id, description, status, origin, assigned_to, output_text,
                    generation, created_at, result_json
             FROM tasks ORDER BY created_at DESC",
        ) {
            Ok(s) => s,
            Err(e) => {
                warn!(error = %e, "task yükleme hatası");
                return vec![];
            }
        };

        let result: Vec<StoredTask> = match stmt.query_map([], |row| {
            Ok(StoredTask {
                id: row.get(0)?,
                description: row.get(1)?,
                status: row.get(2)?,
                origin: row.get(3)?,
                assigned_to: row.get(4)?,
                output_text: row.get(5)?,
                generation: row.get(6)?,
                created_at: row.get(7)?,
                result_json: row.get(8)?,
            })
        }) {
            Ok(rows) => rows.filter_map(|r| r.ok()).collect(),
            Err(e) => {
                warn!(error = %e, "task query hatası");
                vec![]
            }
        };
        result
    }

    /// Task sayısı.
    pub fn count(&self) -> usize {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row("SELECT COUNT(*) FROM tasks", [], |row| {
            row.get::<_, usize>(0)
        })
        .unwrap_or(0)
    }
}

/// SQLite'dan okunan task (string alanlar).
#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct StoredTask {
    pub id: String,
    pub description: String,
    pub status: String,
    pub origin: String,
    pub assigned_to: Option<String>,
    pub output_text: Option<String>,
    pub generation: u32,
    pub created_at: u64,
    pub result_json: Option<String>,
}

fn status_to_string(status: &TaskStatus) -> String {
    match status {
        TaskStatus::Pending => "pending".to_string(),
        TaskStatus::Assigned { node_id } => format!("assigned:{node_id}"),
        TaskStatus::Running { node_id } => format!("running:{node_id}"),
        TaskStatus::Completed { node_id } => format!("completed:{node_id}"),
        TaskStatus::Failed { reason } => format!("failed:{reason}"),
        TaskStatus::TimedOut => "timed_out".to_string(),
        TaskStatus::Cancelled => "cancelled".to_string(),
    }
}

fn string_to_status(s: &str) -> TaskStatus {
    if s == "pending" {
        return TaskStatus::Pending;
    }
    if s == "timed_out" {
        return TaskStatus::TimedOut;
    }
    if s == "cancelled" {
        return TaskStatus::Cancelled;
    }
    if let Some(rest) = s.strip_prefix("assigned:") {
        if let Ok(id) = rest.parse() {
            return TaskStatus::Assigned { node_id: id };
        }
    }
    if let Some(rest) = s.strip_prefix("running:") {
        if let Ok(id) = rest.parse() {
            return TaskStatus::Running { node_id: id };
        }
    }
    if let Some(rest) = s.strip_prefix("completed:") {
        if let Ok(id) = rest.parse() {
            return TaskStatus::Completed { node_id: id };
        }
    }
    if let Some(rest) = s.strip_prefix("failed:") {
        return TaskStatus::Failed {
            reason: rest.to_string(),
        };
    }
    TaskStatus::Pending
}

impl StoredTask {
    /// SQLite'dan okunan task'ı TrackedTask'a dönüştür.
    pub fn to_tracked(&self) -> Option<TrackedTask> {
        let id: zenith_core::TaskId = self.id.parse().ok()?;
        let origin: zenith_core::NodeId = self.origin.parse().ok()?;
        let assigned_to = self.assigned_to.as_ref().and_then(|s| s.parse().ok());
        let status = string_to_status(&self.status);
        let priority = zenith_core::TaskPriority::Normal;
        let result = self
            .result_json
            .as_ref()
            .and_then(|j| serde_json::from_str(j).ok());

        Some(TrackedTask {
            id,
            description: self.description.clone(),
            priority,
            status,
            origin,
            assigned_to,
            result,
            output_text: self.output_text.clone(),
            command: vec![], // SQLite'dan command yüklenebilir ama retry için gerekli değilse boş
            current_generation: self.generation,
            created_at: self.created_at,
        })
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use zenith_core::{NodeId, TaskId, TaskPriority, TaskStatus};

    fn make_tracked(id: TaskId, status: TaskStatus) -> TrackedTask {
        TrackedTask {
            id,
            description: "test task".to_string(),
            priority: TaskPriority::Normal,
            status,
            origin: NodeId::default(),
            assigned_to: None,
            result: None,
            output_text: None,
            command: b"echo hello".to_vec(),
            current_generation: 0,
            created_at: 1000,
        }
    }

    #[test]
    fn upsert_and_load() {
        let store = TaskStore::in_memory().unwrap();
        let id = TaskId::default();
        let task = make_tracked(id, TaskStatus::Pending);
        store.upsert(&task);

        let loaded = store.load_all();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].status, "pending");
    }

    #[test]
    fn upsert_updates_status() {
        let store = TaskStore::in_memory().unwrap();
        let id = TaskId::default();

        let mut task = make_tracked(id, TaskStatus::Pending);
        store.upsert(&task);

        task.status = TaskStatus::Completed {
            node_id: NodeId::default(),
        };
        task.output_text = Some("done".to_string());
        store.upsert(&task);

        let loaded = store.load_all();
        assert_eq!(loaded.len(), 1);
        assert!(loaded[0].status.starts_with("completed"));
        assert_eq!(loaded[0].output_text, Some("done".to_string()));
    }

    #[test]
    fn count_returns_correct() {
        let store = TaskStore::in_memory().unwrap();
        assert_eq!(store.count(), 0);

        store.upsert(&make_tracked(TaskId::default(), TaskStatus::Pending));
        store.upsert(&make_tracked(TaskId::default(), TaskStatus::Pending));
        assert_eq!(store.count(), 2);
    }
}
