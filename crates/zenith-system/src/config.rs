//! System monitor configuration.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use zenith_core::ResourceLimits;

/// Settings for periodic health and metrics sampling.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MonitorConfig {
    /// Interval between metric snapshots.
    pub sample_interval: Duration,
    /// Advertised resource limits for threshold checks.
    pub limits: ResourceLimits,
}

impl Default for MonitorConfig {
    fn default() -> Self {
        Self {
            sample_interval: Duration::from_secs(10),
            limits: ResourceLimits::default(),
        }
    }
}
