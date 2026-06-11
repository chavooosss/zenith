//! Distributed task queue ve scheduler.
//!
//! `TaskQueue`: öncelik sıralı görev kuyruğu (CRITICAL önce işlenir).
//! `TaskScheduler`: `ClusterRegistry` kullanarak en uygun node'u seçer.
//!
//! Scheduler algoritması:
//! 1. Task'ın `CapabilityRequirement`'ını karşılayan node'ları bul
//! 2. DEGRADED/SUSPENDED node'ları çıkar (ReputationStore'dan)
//! 3. En az yüklü node'u seç (CPU% bazlı)
//! 4. Task'ı o node'a ata

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::Arc;

use tokio::sync::{Mutex, RwLock};
use tracing::{debug, info, warn};
use zenith_core::{NodeId, Task, TaskId};

use crate::cluster_registry::ClusterRegistry;
use crate::reputation::ReputationStore;

// ---------------------------------------------------------------------------
// PrioritizedTask — BinaryHeap için wrapper
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct PrioritizedTask {
    task: Task,
}

impl PartialEq for PrioritizedTask {
    fn eq(&self, other: &Self) -> bool {
        self.task.id == other.task.id
    }
}

impl Eq for PrioritizedTask {}

impl PartialOrd for PrioritizedTask {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PrioritizedTask {
    fn cmp(&self, other: &Self) -> Ordering {
        // Yüksek öncelik önce gelir; eşitlikte eski task önce.
        self.task
            .priority
            .cmp(&other.task.priority)
            .then_with(|| other.task.created_at.cmp(&self.task.created_at))
    }
}

// ---------------------------------------------------------------------------
// TaskQueue
// ---------------------------------------------------------------------------

/// Öncelik sıralı görev kuyruğu.
///
/// CRITICAL task'lar LOW task'lardan önce işlenir.
/// Aynı öncelikte eski task önce işlenir (FIFO).
#[derive(Debug, Default)]
pub struct TaskQueue {
    heap: Mutex<BinaryHeap<PrioritizedTask>>,
    /// İptal edilen task id'leri — pop sırasında atlanır.
    cancelled: RwLock<std::collections::HashSet<TaskId>>,
}

impl TaskQueue {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Task'ı kuyruğa ekle.
    pub async fn push(&self, task: Task) {
        let priority = task.priority;
        let id = task.id;
        self.heap.lock().await.push(PrioritizedTask { task });
        debug!(%id, %priority, "task kuyruğa eklendi");
    }

    /// En yüksek öncelikli bekleyen task'ı al.
    pub async fn pop(&self) -> Option<Task> {
        let cancelled = self.cancelled.read().await;
        let mut heap = self.heap.lock().await;
        loop {
            match heap.pop() {
                None => return None,
                Some(pt) if cancelled.contains(&pt.task.id) => {
                    // İptal edilmiş — atla.
                    debug!(id = %pt.task.id, "iptal edilmiş task atlandı");
                    continue;
                }
                Some(pt) => return Some(pt.task),
            }
        }
    }

    /// Task'ı iptal et.
    pub async fn cancel(&self, id: TaskId) {
        self.cancelled.write().await.insert(id);
        debug!(%id, "task iptal edildi");
    }

    /// Kuyruk uzunluğu (iptal edilenler dahil).
    pub async fn len(&self) -> usize {
        self.heap.lock().await.len()
    }

    /// Kuyruk boş mu?
    pub async fn is_empty(&self) -> bool {
        self.heap.lock().await.is_empty()
    }
}

// ---------------------------------------------------------------------------
// SchedulerDecision
// ---------------------------------------------------------------------------

/// Scheduler'ın verdiği karar.
#[derive(Debug, Clone)]
pub struct SchedulerDecision {
    pub task_id: TaskId,
    pub assigned_node: NodeId,
    pub reason: AssignmentReason,
}

/// Neden bu node seçildi?
#[derive(Debug, Clone)]
pub enum AssignmentReason {
    LeastLoaded,
    OnlyEligible,
    LocalFallback,
}

// ---------------------------------------------------------------------------
// TaskScheduler
// ---------------------------------------------------------------------------

/// Capability-aware, reputation-filtered task scheduler.
///
/// `ClusterRegistry`'deki anlık duruma göre en uygun node'u seçer.
/// `ReputationStore`'u kullanarak düşük skorlu node'ları filtreler.
#[derive(Debug)]
pub struct TaskScheduler {
    cluster: Arc<ClusterRegistry>,
    reputation: Arc<ReputationStore>,
    /// Bu node'un id'si — ileride local execution fallback için.
    #[allow(dead_code)]
    local_id: NodeId,
}

impl TaskScheduler {
    #[must_use]
    pub fn new(
        cluster: Arc<ClusterRegistry>,
        reputation: Arc<ReputationStore>,
        local_id: NodeId,
    ) -> Self {
        Self {
            cluster,
            reputation,
            local_id,
        }
    }

    /// Task için en uygun node'u seç.
    ///
    /// Adımlar:
    /// 1. Gereksinimi karşılayan alive node'ları bul
    /// 2. Reputation filtresi uygula (DEGRADED/BANNED çıkar)
    /// 3. En az yüklü node'u seç
    /// 4. Hiç uygun node yoksa local fallback
    pub async fn schedule(&self, task: &Task) -> Option<SchedulerDecision> {
        let req = &task.requirements;

        // 1. Capable ve alive node'ları al.
        let mut candidates = self.cluster.find_capable(req).await;

        if candidates.is_empty() {
            warn!(task_id = %task.id, "capable node bulunamadı");
            return None;
        }

        // 2. Reputation filtresi.
        let mut eligible = Vec::new();
        for node in candidates.drain(..) {
            if self.reputation.can_accept_tasks(node.node_id).await {
                eligible.push(node);
            } else {
                debug!(
                    task_id = %task.id,
                    node_id = %node.node_id,
                    "düşük reputation — task scheduling'den çıkarıldı"
                );
            }
        }

        if eligible.is_empty() {
            warn!(task_id = %task.id, "reputation filtresi sonrası uygun node kalmadı");
            return None;
        }

        // 3. En az yüklü node'u seç.
        let (reason, assigned) = if eligible.len() == 1 {
            (AssignmentReason::OnlyEligible, eligible.remove(0).node_id)
        } else {
            let best = eligible
                .into_iter()
                .min_by(|a, b| {
                    a.load
                        .cpu_percent
                        .partial_cmp(&b.load.cpu_percent)
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
                .map(|n| n.node_id)
                .expect("eligible is non-empty (checked above)");
            (AssignmentReason::LeastLoaded, best)
        };

        info!(
            task_id = %task.id,
            %assigned,
            priority = %task.priority,
            "task scheduled"
        );

        Some(SchedulerDecision {
            task_id: task.id,
            assigned_node: assigned,
            reason,
        })
    }

    /// Task kuyruğunu işle — her task için schedule karar ver.
    pub async fn process_queue(&self, queue: &TaskQueue) -> Vec<SchedulerDecision> {
        let mut decisions = Vec::new();
        while let Some(task) = queue.pop().await {
            match self.schedule(&task).await {
                Some(decision) => decisions.push(decision),
                None => {
                    warn!(task_id = %task.id, "task schedule edilemedi — kuyruğa geri alınamıyor (drop)");
                }
            }
        }
        decisions
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reputation::ReputationStore;
    use zenith_core::{NodeCapability, Task, TaskPriority};

    fn make_task(priority: TaskPriority) -> Task {
        Task::new(NodeId::new(), b"test".to_vec(), "test", priority)
    }

    #[tokio::test]
    async fn queue_respects_priority() {
        let queue = TaskQueue::new();

        queue.push(make_task(TaskPriority::Low)).await;
        queue.push(make_task(TaskPriority::Critical)).await;
        queue.push(make_task(TaskPriority::Normal)).await;
        queue.push(make_task(TaskPriority::High)).await;

        let t1 = queue.pop().await.unwrap();
        let t2 = queue.pop().await.unwrap();
        let t3 = queue.pop().await.unwrap();
        let t4 = queue.pop().await.unwrap();

        assert_eq!(t1.priority, TaskPriority::Critical);
        assert_eq!(t2.priority, TaskPriority::High);
        assert_eq!(t3.priority, TaskPriority::Normal);
        assert_eq!(t4.priority, TaskPriority::Low);
    }

    #[tokio::test]
    async fn queue_cancel_skips_task() {
        let queue = TaskQueue::new();
        let task = make_task(TaskPriority::Normal);
        let id = task.id;

        queue.push(task).await;
        queue.cancel(id).await;

        let result = queue.pop().await;
        assert!(result.is_none(), "iptal edilmiş task döndürülmemeli");
    }

    #[tokio::test]
    async fn scheduler_picks_least_loaded() {
        let cluster = ClusterRegistry::new();
        let reputation = ReputationStore::new();
        let local_id = NodeId::new();

        let n1 = NodeId::new();
        let n2 = NodeId::new();

        let cap = NodeCapability {
            cpu_cores: 4,
            ram_mb: 4096,
            ..NodeCapability::minimal()
        };
        cluster.node_discovered(n1, Some(cap.clone())).await;
        cluster.node_discovered(n2, Some(cap)).await;

        cluster
            .update_load(
                n1,
                zenith_core::NodeLoad {
                    cpu_percent: 80.0,
                    ..zenith_core::NodeLoad::zero()
                },
            )
            .await;
        cluster
            .update_load(
                n2,
                zenith_core::NodeLoad {
                    cpu_percent: 20.0,
                    ..zenith_core::NodeLoad::zero()
                },
            )
            .await;

        let scheduler = TaskScheduler::new(Arc::clone(&cluster), Arc::clone(&reputation), local_id);

        let task = make_task(TaskPriority::Normal);
        let decision = scheduler.schedule(&task).await.expect("karar verilmeli");
        assert_eq!(decision.assigned_node, n2, "en az yüklü node seçilmeli");
    }

    #[tokio::test]
    async fn scheduler_filters_degraded_nodes() {
        let cluster = ClusterRegistry::new();
        let reputation = ReputationStore::new();
        let local_id = NodeId::new();

        let n1 = NodeId::new();
        let n2 = NodeId::new();

        let cap = NodeCapability::minimal();
        cluster.node_discovered(n1, Some(cap.clone())).await;
        cluster.node_discovered(n2, Some(cap)).await;

        // n1'i DEGRADED yap — çok sayıda transfer başarısızlığı.
        for _ in 0..4 {
            reputation.record_shard_lost(n1).await;
        }

        let scheduler = TaskScheduler::new(cluster, reputation, local_id);
        let task = make_task(TaskPriority::Normal);
        let decision = scheduler.schedule(&task).await.expect("karar verilmeli");

        assert_eq!(decision.assigned_node, n2, "DEGRADED node seçilmemeli");
    }

    #[tokio::test]
    async fn scheduler_returns_none_when_no_capable_nodes() {
        let cluster = ClusterRegistry::new();
        let reputation = ReputationStore::new();
        let local_id = NodeId::new();

        // Cluster boş — hiç node yok.
        let scheduler = TaskScheduler::new(cluster, reputation, local_id);
        let task = make_task(TaskPriority::Normal);
        let decision = scheduler.schedule(&task).await;

        assert!(decision.is_none(), "node yoksa None dönmeli");
    }
}
