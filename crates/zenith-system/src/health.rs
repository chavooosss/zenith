//! Health evaluation from node state and metrics.

use serde::{Deserialize, Serialize};
use zenith_core::{HealthStatus, NodeId, NodeState, ResourceLimits};

use crate::metrics::MetricsSnapshot;

/// Full health report including metrics.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HealthReport {
    pub status: HealthStatus,
    pub metrics: MetricsSnapshot,
    pub within_limits: bool,
    pub warnings: Vec<String>,
}

/// Builds [`HealthStatus`] and [`HealthReport`] from runtime inputs.
#[derive(Debug, Clone)]
pub struct HealthEvaluator {
    node_id: NodeId,
    limits: ResourceLimits,
}

impl HealthEvaluator {
    #[must_use]
    pub fn new(node_id: NodeId, limits: ResourceLimits) -> Self {
        Self { node_id, limits }
    }

    #[must_use]
    pub fn evaluate(
        &self,
        state: NodeState,
        uptime_secs: u64,
        metrics: MetricsSnapshot,
    ) -> HealthReport {
        let ready = state == NodeState::Running;
        let mut warnings = Vec::new();

        if !metrics.connections_within_limit(self.limits.max_open_connections) {
            warnings.push(format!(
                "connections {} exceed limit {}",
                metrics.active_connections, self.limits.max_open_connections
            ));
        }
        if !metrics.tasks_within_limit(self.limits.max_concurrent_tasks) {
            warnings.push(format!(
                "tasks {} exceed limit {}",
                metrics.open_tasks, self.limits.max_concurrent_tasks
            ));
        }
        if metrics.bytes_stored > self.limits.max_chunk_bytes.saturating_mul(1000) {
            warnings.push("stored bytes unusually high".into());
        }

        let within_limits = warnings.is_empty();
        let status = HealthStatus {
            node_id: self.node_id,
            state,
            uptime_secs,
            ready: ready && within_limits,
        };

        HealthReport {
            status,
            metrics,
            within_limits,
            warnings,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zenith_core::NodeId;

    fn evaluator() -> HealthEvaluator {
        HealthEvaluator::new(NodeId::new(), ResourceLimits::default())
    }

    fn zeroed_metrics() -> MetricsSnapshot {
        MetricsSnapshot {
            active_connections: 0,
            open_tasks: 0,
            chunks_stored: 0,
            bytes_stored: 0,
            discovery_peers: 0,
            transfer_in_flight: 0,
        }
    }

    #[test]
    fn running_state_is_ready() {
        let report = evaluator().evaluate(NodeState::Running, 10, zeroed_metrics());
        assert!(report.status.ready);
        assert!(report.within_limits);
        assert!(report.warnings.is_empty());
    }

    #[test]
    fn non_running_state_is_not_ready() {
        for state in [
            NodeState::Initializing,
            NodeState::Draining,
            NodeState::Stopped,
        ] {
            let report = evaluator().evaluate(state, 0, zeroed_metrics());
            assert!(!report.status.ready, "{state:?} hazır olmamalı");
        }
    }

    #[test]
    fn exceeded_connections_produces_warning() {
        let mut snap = zeroed_metrics();
        snap.active_connections = 9999;
        let report = evaluator().evaluate(NodeState::Running, 0, snap);
        assert!(!report.within_limits);
        assert!(!report.warnings.is_empty());
        assert!(!report.status.ready);
    }

    #[test]
    fn exceeded_tasks_produces_warning() {
        let mut snap = zeroed_metrics();
        snap.open_tasks = 9999;
        let report = evaluator().evaluate(NodeState::Running, 0, snap);
        assert!(!report.within_limits);
        assert!(!report.warnings.is_empty());
    }

    #[test]
    fn uptime_is_forwarded_to_status() {
        let report = evaluator().evaluate(NodeState::Running, 42, zeroed_metrics());
        assert_eq!(report.status.uptime_secs, 42);
    }
}
