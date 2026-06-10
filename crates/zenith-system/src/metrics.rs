//! Process-wide counters and gauges (lock-free atomics).

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

/// Live counters updated by subsystems.
#[derive(Debug, Default)]
pub struct SystemMetrics {
    active_connections: AtomicU32,
    open_tasks: AtomicU32,
    chunks_stored: AtomicU64,
    bytes_stored: AtomicU64,
    discovery_peers: AtomicU32,
    transfer_in_flight: AtomicU32,
}

impl SystemMetrics {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_active_connections(&self, n: u32) {
        self.active_connections.store(n, Ordering::Relaxed);
    }

    pub fn inc_active_connections(&self) {
        self.active_connections.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_active_connections(&self) {
        self.active_connections.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn set_open_tasks(&self, n: u32) {
        self.open_tasks.store(n, Ordering::Relaxed);
    }

    pub fn inc_open_tasks(&self) {
        self.open_tasks.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_open_tasks(&self) {
        self.open_tasks.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn set_chunks_stored(&self, n: u64) {
        self.chunks_stored.store(n, Ordering::Relaxed);
    }

    pub fn set_bytes_stored(&self, n: u64) {
        self.bytes_stored.store(n, Ordering::Relaxed);
    }

    pub fn add_bytes_stored(&self, n: u64) {
        self.bytes_stored.fetch_add(n, Ordering::Relaxed);
    }

    pub fn sub_bytes_stored(&self, n: u64) {
        self.bytes_stored.fetch_sub(n, Ordering::Relaxed);
    }

    pub fn set_discovery_peers(&self, n: u32) {
        self.discovery_peers.store(n, Ordering::Relaxed);
    }

    pub fn inc_transfer_in_flight(&self) {
        self.transfer_in_flight.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_transfer_in_flight(&self) {
        self.transfer_in_flight.fetch_sub(1, Ordering::Relaxed);
    }

    /// Returns a point-in-time snapshot suitable for serialization.
    #[must_use]
    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            active_connections: self.active_connections.load(Ordering::Relaxed),
            open_tasks: self.open_tasks.load(Ordering::Relaxed),
            chunks_stored: self.chunks_stored.load(Ordering::Relaxed),
            bytes_stored: self.bytes_stored.load(Ordering::Relaxed),
            discovery_peers: self.discovery_peers.load(Ordering::Relaxed),
            transfer_in_flight: self.transfer_in_flight.load(Ordering::Relaxed),
        }
    }
}

/// Serializable metrics view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetricsSnapshot {
    pub active_connections: u32,
    pub open_tasks: u32,
    pub chunks_stored: u64,
    pub bytes_stored: u64,
    pub discovery_peers: u32,
    pub transfer_in_flight: u32,
}

impl MetricsSnapshot {
    #[must_use]
    pub fn connections_within_limit(&self, limit: u32) -> bool {
        self.active_connections <= limit
    }

    #[must_use]
    pub fn tasks_within_limit(&self, limit: u32) -> bool {
        self.open_tasks <= limit
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_snapshot_is_zeroed() {
        let m = SystemMetrics::new();
        let snap = m.snapshot();
        assert_eq!(snap.active_connections, 0);
        assert_eq!(snap.chunks_stored, 0);
        assert_eq!(snap.bytes_stored, 0);
        assert_eq!(snap.discovery_peers, 0);
    }

    #[test]
    fn inc_dec_active_connections() {
        let m = SystemMetrics::new();
        m.inc_active_connections();
        m.inc_active_connections();
        assert_eq!(m.snapshot().active_connections, 2);
        m.dec_active_connections();
        assert_eq!(m.snapshot().active_connections, 1);
    }

    #[test]
    fn set_overrides_previous_value() {
        let m = SystemMetrics::new();
        m.inc_active_connections();
        m.inc_active_connections();
        m.set_active_connections(0);
        assert_eq!(m.snapshot().active_connections, 0);
    }

    #[test]
    fn bytes_stored_add_and_sub() {
        let m = SystemMetrics::new();
        m.add_bytes_stored(1024);
        m.add_bytes_stored(512);
        assert_eq!(m.snapshot().bytes_stored, 1536);
        m.sub_bytes_stored(512);
        assert_eq!(m.snapshot().bytes_stored, 1024);
    }

    #[test]
    fn connections_within_limit() {
        let snap = MetricsSnapshot {
            active_connections: 5,
            open_tasks: 0,
            chunks_stored: 0,
            bytes_stored: 0,
            discovery_peers: 0,
            transfer_in_flight: 0,
        };
        assert!(snap.connections_within_limit(5));
        assert!(snap.connections_within_limit(10));
        assert!(!snap.connections_within_limit(4));
    }
}
