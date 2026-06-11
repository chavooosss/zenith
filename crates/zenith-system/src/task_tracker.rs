//! Task yaşam döngüsü takipçisi.
//!
//! Gönderilen her task'ın durumunu ve sonucunu saklar.
//! API endpoint'leri bu tracker üzerinden task durumu sorgular.
//! State değişimlerinde reactive gossip için notification yayar.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::{broadcast, RwLock};
use tracing::{debug, info};
use zenith_core::{NodeId, Task, TaskId, TaskResult, TaskStatus};

/// Task state değişim bildirimi — reactive gossip için.
#[derive(Debug, Clone)]
pub struct TaskStateChange {
    pub task_id: TaskId,
    pub status: TaskStatus,
    pub generation: u32,
    pub assigned_to: Option<NodeId>,
    pub at: u64,
}

// ---------------------------------------------------------------------------
// TrackedTask
// ---------------------------------------------------------------------------

/// Takip edilen task'ın anlık durumu.
#[derive(Debug, Clone, serde::Serialize)]
pub struct TrackedTask {
    pub id: TaskId,
    pub description: String,
    pub priority: zenith_core::TaskPriority,
    pub status: TaskStatus,
    pub origin: NodeId,
    pub assigned_to: Option<NodeId>,
    pub result: Option<TaskResult>,
    /// Sonuç çıktısı — UTF-8 string olarak (varsa).
    pub output_text: Option<String>,
    /// Orijinal komut — retry için saklanır.
    #[serde(skip)]
    pub command: Vec<u8>,
    /// Task generation — retry sayacı. Her retry'da artar.
    pub current_generation: u32,
    pub created_at: u64,
}

// ---------------------------------------------------------------------------
// TaskTracker
// ---------------------------------------------------------------------------

/// Thread-safe task durumu deposu.
#[derive(Debug)]
pub struct TaskTracker {
    tasks: RwLock<HashMap<TaskId, TrackedTask>>,
    /// State değişim bildirimi kanalı — reactive gossip dinler.
    state_tx: broadcast::Sender<TaskStateChange>,
    /// Persistent storage — SQLite.
    store: Option<Arc<crate::task_store::TaskStore>>,
}

impl TaskTracker {
    #[must_use]
    pub fn new() -> Arc<Self> {
        let (state_tx, _) = broadcast::channel(256);
        Arc::new(Self {
            tasks: RwLock::default(),
            state_tx,
            store: None,
        })
    }

    /// SQLite store ile oluştur — disk persistence aktif.
    /// Mevcut task'ları SQLite'dan memory'ye yükler.
    #[must_use]
    pub fn with_store(store: Arc<crate::task_store::TaskStore>) -> Arc<Self> {
        let (state_tx, _) = broadcast::channel(256);

        // SQLite'dan mevcut task'ları yükle.
        let stored = store.load_all();
        let mut tasks = HashMap::new();
        let mut loaded = 0;
        for st in &stored {
            if let Some(tracked) = st.to_tracked() {
                tasks.insert(tracked.id, tracked);
                loaded += 1;
            }
        }
        if loaded > 0 {
            info!(loaded, "SQLite'dan task'lar memory'ye yüklendi");
        }

        Arc::new(Self {
            tasks: RwLock::new(tasks),
            state_tx,
            store: Some(store),
        })
    }

    /// Disk'e yaz (varsa).
    fn persist(&self, task: &TrackedTask) {
        if let Some(store) = &self.store {
            store.upsert(task);
        }
    }

    /// State değişim kanalına abone ol.
    pub fn subscribe_changes(&self) -> broadcast::Receiver<TaskStateChange> {
        self.state_tx.subscribe()
    }

    /// State değişimi bildir.
    fn notify_change(
        &self,
        task_id: TaskId,
        status: TaskStatus,
        generation: u32,
        assigned_to: Option<NodeId>,
    ) {
        let _ = self.state_tx.send(TaskStateChange {
            task_id,
            status,
            generation,
            assigned_to,
            at: zenith_core::now_epoch_millis(),
        });
    }

    /// Yeni task kaydı oluştur (Pending durumunda).
    pub async fn track(&self, task: &Task) {
        let tracked = TrackedTask {
            id: task.id,
            description: task.description.clone(),
            priority: task.priority,
            status: TaskStatus::Pending,
            origin: task.origin,
            assigned_to: None,
            result: None,
            output_text: None,
            command: task.command.clone(),
            current_generation: task.generation,
            created_at: task.created_at,
        };
        self.tasks.write().await.insert(task.id, tracked.clone());
        self.persist(&tracked);
        self.notify_change(task.id, TaskStatus::Pending, task.generation, None);
        debug!(task_id = %task.id, "task tracked");
    }

    /// Task bir node'a atandı.
    pub async fn mark_assigned(&self, task_id: TaskId, node_id: NodeId) {
        if let Some(t) = self.tasks.write().await.get_mut(&task_id) {
            t.status = TaskStatus::Assigned { node_id };
            t.assigned_to = Some(node_id);
            self.persist(t);
            self.notify_change(
                task_id,
                t.status.clone(),
                t.current_generation,
                Some(node_id),
            );
        }
    }

    /// Task çalışıyor.
    pub async fn mark_running(&self, task_id: TaskId, node_id: NodeId) {
        if let Some(t) = self.tasks.write().await.get_mut(&task_id) {
            t.status = TaskStatus::Running { node_id };
            self.persist(t);
            self.notify_change(
                task_id,
                t.status.clone(),
                t.current_generation,
                t.assigned_to,
            );
        }
    }

    /// Task tamamlandı — sonuç kaydedildi.
    pub async fn record_result(&self, result: TaskResult) {
        let task_id = result.task_id;
        if let Some(t) = self.tasks.write().await.get_mut(&task_id) {
            // Eski generation sonuçlarını reddet — zombi execution koruması.
            if result.generation < t.current_generation {
                info!(
                    %task_id,
                    result_gen = result.generation,
                    current_gen = t.current_generation,
                    "zombi execution sonucu reddedildi — eski generation"
                );
                return;
            }
            t.status = result.status.clone();
            t.output_text = String::from_utf8(result.output.clone()).ok();
            let status = t.status.clone();
            let gen = t.current_generation;
            let assigned = t.assigned_to;
            t.result = Some(result);
            self.persist(t);
            self.notify_change(task_id, status, gen, assigned);
            debug!(%task_id, "task result recorded");
        }
    }

    /// Ölü node'a atanmış tamamlanmamış task'ları kuyruğa geri döndürür.
    ///
    /// `Assigned` durumundaki task'ları `Pending`'e çevirir ve
    /// yeniden schedule edilmek üzere `Task` olarak döner.
    pub async fn reassign_from_dead_node(&self, dead_node: NodeId) -> Vec<zenith_core::Task> {
        let mut tasks = self.tasks.write().await;
        let mut retryable = Vec::new();

        for tracked in tasks.values_mut() {
            // Sadece tamamlanmamış, ölü node'a atanmış task'ları al.
            let is_assigned_to_dead = tracked.assigned_to.is_some_and(|n| n == dead_node);

            let is_pending_or_assigned = matches!(
                tracked.status,
                TaskStatus::Pending | TaskStatus::Assigned { .. }
            );

            if is_assigned_to_dead && is_pending_or_assigned {
                // Generation artır — eski zombi sonuçları reddedilecek.
                tracked.current_generation += 1;
                let new_gen = tracked.current_generation;

                info!(
                    task_id = %tracked.id,
                    %dead_node,
                    generation = new_gen,
                    "task yeniden kuyruğa alınıyor — node öldü"
                );

                // Durumu sıfırla.
                tracked.status = TaskStatus::Pending;
                tracked.assigned_to = None;

                // Task'ı yeni generation ile oluştur.
                retryable.push(zenith_core::Task {
                    id: tracked.id,
                    priority: tracked.priority,
                    requirements: Default::default(),
                    command: tracked.command.clone(),
                    description: tracked.description.clone(),
                    created_at: tracked.created_at,
                    timeout_ms: 0,
                    origin: tracked.origin,
                    generation: new_gen,
                });
            }
        }

        retryable
    }

    /// Belirli bir task'ın durumunu döner.
    pub async fn get(&self, task_id: TaskId) -> Option<TrackedTask> {
        self.tasks.read().await.get(&task_id).cloned()
    }

    /// Tüm task'ların listesini döner.
    pub async fn list(&self) -> Vec<TrackedTask> {
        self.tasks.read().await.values().cloned().collect()
    }

    /// Sadece aktif (Pending/Assigned/Running) task'ları döner.
    pub async fn active(&self) -> Vec<TrackedTask> {
        self.tasks
            .read()
            .await
            .values()
            .filter(|t| !t.status.is_terminal())
            .cloned()
            .collect()
    }

    /// Pending durumundaki task'ları döner — restart sonrası kuyruğa geri eklenmek için.
    pub async fn pending_for_requeue(&self) -> Vec<zenith_core::Task> {
        self.tasks
            .read()
            .await
            .values()
            .filter(|t| matches!(t.status, TaskStatus::Pending))
            .map(|t| {
                let mut task = zenith_core::Task::new(
                    t.origin,
                    t.command.clone(),
                    t.description.clone(),
                    t.priority,
                );
                task.id = t.id;
                task.generation = t.current_generation;
                task
            })
            .collect()
    }

    /// Toplam task sayısı.
    pub async fn count(&self) -> usize {
        self.tasks.read().await.len()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use zenith_core::{Task, TaskPriority};

    fn make_task() -> Task {
        Task::new(
            NodeId::new(),
            b"test".to_vec(),
            "test task",
            TaskPriority::Normal,
        )
    }

    #[tokio::test]
    async fn track_and_get() {
        let tracker = TaskTracker::new();
        let task = make_task();
        let id = task.id;
        tracker.track(&task).await;

        let tracked = tracker.get(id).await.unwrap();
        assert_eq!(tracked.id, id);
        assert_eq!(tracked.status, TaskStatus::Pending);
    }

    #[tokio::test]
    async fn mark_assigned_updates_status() {
        let tracker = TaskTracker::new();
        let task = make_task();
        let id = task.id;
        let node = NodeId::new();

        tracker.track(&task).await;
        tracker.mark_assigned(id, node).await;

        let tracked = tracker.get(id).await.unwrap();
        assert_eq!(tracked.status, TaskStatus::Assigned { node_id: node });
        assert_eq!(tracked.assigned_to, Some(node));
    }

    #[tokio::test]
    async fn record_result_stores_output() {
        let tracker = TaskTracker::new();
        let task = make_task();
        let id = task.id;
        let node = NodeId::new();

        tracker.track(&task).await;
        let result = TaskResult::success(id, node, b"output".to_vec(), 42);
        tracker.record_result(result).await;

        let tracked = tracker.get(id).await.unwrap();
        assert!(tracked.status.is_terminal());
        assert!(tracked.result.is_some());
    }

    #[tokio::test]
    async fn active_excludes_completed() {
        let tracker = TaskTracker::new();
        let t1 = make_task();
        let t2 = make_task();

        tracker.track(&t1).await;
        tracker.track(&t2).await;

        let result = TaskResult::success(t1.id, NodeId::new(), vec![], 0);
        tracker.record_result(result).await;

        let active = tracker.active().await;
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].id, t2.id);
    }
}
