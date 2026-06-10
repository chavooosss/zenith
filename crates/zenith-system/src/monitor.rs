//! Background sampler that logs health and metrics.

use std::sync::Arc;
use std::time::Instant;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};
use zenith_core::NodeId;

use crate::config::MonitorConfig;
use crate::health::{HealthEvaluator, HealthReport};
use crate::metrics::SystemMetrics;

/// Periodic health and metrics monitor.
#[derive(Debug, Clone)]
pub struct SystemMonitor {
    config: MonitorConfig,
    metrics: Arc<SystemMetrics>,
    evaluator: HealthEvaluator,
    state_rx: watch::Receiver<zenith_core::NodeState>,
    started_at: Instant,
}

impl SystemMonitor {
    #[must_use]
    pub fn new(
        config: MonitorConfig,
        metrics: Arc<SystemMetrics>,
        node_id: NodeId,
        state_rx: watch::Receiver<zenith_core::NodeState>,
        started_at: Instant,
    ) -> Self {
        let evaluator = HealthEvaluator::new(node_id, config.limits.clone());
        Self {
            config,
            metrics,
            evaluator,
            state_rx,
            started_at,
        }
    }

    #[must_use]
    pub fn metrics(&self) -> Arc<SystemMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Returns an immediate health report.
    #[must_use]
    pub fn report_now(&self) -> HealthReport {
        let state = *self.state_rx.borrow();
        let uptime = self.started_at.elapsed().as_secs();
        let metrics = self.metrics.snapshot();
        self.evaluator.evaluate(state, uptime, metrics)
    }

    /// Spawns the sampling loop; stops when `shutdown` becomes `true`.
    pub fn spawn(self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(self.config.sample_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    biased;
                    changed = shutdown.changed() => {
                        if changed.is_ok() && *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = interval.tick() => {
                        let report = self.report_now();
                        if report.warnings.is_empty() {
                            info!(
                                node_id = %report.status.node_id,
                                state = ?report.status.state,
                                ready = report.status.ready,
                                uptime_secs = report.status.uptime_secs,
                                connections = report.metrics.active_connections,
                                tasks = report.metrics.open_tasks,
                                chunks = report.metrics.chunks_stored,
                                peers = report.metrics.discovery_peers,
                                "system health ok"
                            );
                        } else {
                            warn!(
                                node_id = %report.status.node_id,
                                ready = report.status.ready,
                                ?report.warnings,
                                "system health degraded"
                            );
                        }
                    }
                }
            }
        })
    }
}
