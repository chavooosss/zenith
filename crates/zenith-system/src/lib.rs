//! Resource metrics and health monitoring for Zenith nodes.

#![deny(missing_debug_implementations)]

pub mod capability_detect;
pub mod cluster_registry;
mod config;
pub mod file_system;
pub mod hash_ring;
mod health;
pub mod kv_store;
mod metrics;
mod monitor;
pub mod phi_detector;
pub mod plugin_manager;
pub mod predictive_scheduler;
pub mod reputation;
pub mod task_scheduler;
pub mod task_state_view;
pub mod task_store;
pub mod task_tracker;

pub use capability_detect::{
    detect as detect_capability, measure_cpu_percent, measure_ram_used_mb,
};
pub use cluster_registry::{ClusterNodeState, ClusterRegistry};
pub use config::MonitorConfig;
pub use file_system::{FileError, FileMetadata, FileStore, FileUploadResult};
pub use hash_ring::HashRing;
pub use health::{HealthEvaluator, HealthReport};
pub use kv_store::{KvCommand, KvEntry, KvRestore, KvStore};
pub use metrics::{MetricsSnapshot, SystemMetrics};
pub use monitor::SystemMonitor;
pub use phi_detector::{PhiDetector, SuspicionLevel};
pub use plugin_manager::{PluginError, PluginInfo, PluginLoadResult, PluginManager};
pub use predictive_scheduler::{
    LoadForecast, LoadPredictor, MetricSample, MetricsRingBuffer, PlacementDecision,
    PredictiveScheduler,
};
pub use reputation::{
    NodeReputation, ReputationMonitor, ReputationStatus, ReputationStore, PENALTY_SHARD_LOST,
    PENALTY_TIMEOUT, PENALTY_TRANSFER_FAILED, THRESHOLD_BANNED, THRESHOLD_DEGRADED,
    THRESHOLD_SUSPENDED,
};
pub use task_scheduler::{AssignmentReason, SchedulerDecision, TaskQueue, TaskScheduler};
pub use task_state_view::{CrdtTaskState, TaskStateView};
pub use task_store::TaskStore;
pub use task_tracker::{TaskStateChange, TaskTracker, TrackedTask};

use std::sync::Arc;
use std::time::Instant;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use zenith_core::NodeId;

/// Shared runtime bundle: metrics + monitor.
#[derive(Debug, Clone)]
pub struct SystemRuntime {
    pub metrics: Arc<SystemMetrics>,
    monitor: SystemMonitor,
}

impl SystemRuntime {
    #[must_use]
    pub fn new(
        config: MonitorConfig,
        node_id: NodeId,
        state_rx: watch::Receiver<zenith_core::NodeState>,
        started_at: Instant,
    ) -> Self {
        let metrics = Arc::new(SystemMetrics::new());
        let monitor =
            SystemMonitor::new(config, Arc::clone(&metrics), node_id, state_rx, started_at);
        Self { metrics, monitor }
    }

    #[must_use]
    pub fn report(&self) -> HealthReport {
        self.monitor.report_now()
    }

    pub fn spawn(self, shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        self.monitor.spawn(shutdown)
    }
}
