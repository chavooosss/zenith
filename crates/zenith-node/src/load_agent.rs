//! Load Agent — sistem yükünü izleyip task'ları otomatik migrate eder.

use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tracing::{debug, info, warn};
use zenith_core::{CapabilityRequirement, NodeId, TaskStatus};
use zenith_system::{
    measure_cpu_percent, measure_ram_used_mb, ClusterRegistry, TaskQueue, TaskTracker,
};

const CPU_THRESHOLD: f32 = 80.0;
const RAM_THRESHOLD_PERCENT: f32 = 85.0;
const CHECK_INTERVAL: Duration = Duration::from_secs(5);
const MAX_MIGRATE_PER_CYCLE: usize = 3;

pub fn spawn_load_agent(
    local_id: NodeId,
    tracker: Arc<TaskTracker>,
    queue: Arc<TaskQueue>,
    cluster: Arc<ClusterRegistry>,
    shutdown: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        run_load_agent(local_id, tracker, queue, cluster, shutdown).await;
    });
}

async fn run_load_agent(
    local_id: NodeId,
    tracker: Arc<TaskTracker>,
    queue: Arc<TaskQueue>,
    cluster: Arc<ClusterRegistry>,
    mut shutdown: watch::Receiver<bool>,
) {
    info!(%local_id, "load agent baslatildi");
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    debug!("load agent kapaniyor");
                    break;
                }
            }
            _ = tokio::time::sleep(CHECK_INTERVAL) => {
                check_and_migrate(local_id, &tracker, &queue, &cluster).await;
            }
        }
    }
}

async fn check_and_migrate(
    local_id: NodeId,
    tracker: &Arc<TaskTracker>,
    queue: &Arc<TaskQueue>,
    cluster: &Arc<ClusterRegistry>,
) {
    let cpu = measure_cpu_percent();
    let ram_used_mb = measure_ram_used_mb();

    let total_ram_mb = cluster
        .snapshot()
        .await
        .into_iter()
        .find(|n| n.node_id == local_id)
        .and_then(|n| n.capability)
        .map(|c| c.ram_mb as f32)
        .unwrap_or(4096.0);

    let ram_percent = (ram_used_mb as f32 / total_ram_mb) * 100.0;
    let cpu_overload = cpu > CPU_THRESHOLD;
    let ram_overload = ram_percent > RAM_THRESHOLD_PERCENT;

    if !cpu_overload && !ram_overload {
        debug!(
            cpu_percent = cpu,
            ram_percent = ram_percent,
            "load agent: yuk normal"
        );
        return;
    }

    warn!(
        cpu_percent = cpu,
        ram_percent = ram_percent,
        cpu_overload,
        ram_overload,
        "load agent: yuk esigi asildi — migration basliyor"
    );

    let Some(target_node) = cluster.least_loaded(&CapabilityRequirement::any()).await else {
        warn!("load agent: uygun node bulunamadi");
        return;
    };

    if target_node == local_id {
        debug!("load agent: en bos node kendimiz, migration iptal");
        return;
    }

    info!(%target_node, "load agent: tasklar bu nodea tasınacak");

    let active = tracker.active().await;
    let local_active_count = active
        .iter()
        .filter(|t| match &t.status {
            TaskStatus::Pending => true,
            TaskStatus::Assigned { node_id } => *node_id == local_id,
            _ => false,
        })
        .count();

    if local_active_count == 0 {
        debug!("load agent: migrate edilecek task yok");
        return;
    }

    let tasks_to_migrate = tracker.reassign_from_dead_node(local_id).await;
    let actual = tasks_to_migrate.len().min(MAX_MIGRATE_PER_CYCLE);

    for task in tasks_to_migrate.into_iter().take(MAX_MIGRATE_PER_CYCLE) {
        info!(task_id = %task.id, %target_node, generation = task.generation, "load agent: task migrate edildi");
        queue.push(task).await;
    }

    info!(migrated = actual, %target_node, "load agent: migration tamamlandi");
}
