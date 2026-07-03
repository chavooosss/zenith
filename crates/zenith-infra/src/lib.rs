//! Infrastructure utilities: configuration loading and tracing setup.

#![deny(missing_debug_implementations)]

mod config;
mod logging;

pub use config::{
    default_config_path, load_config, load_config_blocking, parse_config_str, NodeConfig,
    NodeConfigFile, TransportKind,
};
pub use logging::{init_default_logging, init_logging, LogConfig};

use std::path::Path;

use zenith_core::Result;

/// Initializes tracing and loads node configuration from the given path.
pub async fn bootstrap(config_path: impl AsRef<Path>) -> Result<NodeConfig> {
    init_default_logging()?;
    let config = load_config(config_path).await?;
    tracing::info!(
        node_id = %config.node_id,
        name = %config.node_name,
        listen = %config.listen_addr(),
        "zenith node configuration loaded"
    );
    Ok(config)
}

/// Blocking variant of [`bootstrap`].
pub fn bootstrap_blocking(config_path: impl AsRef<Path>) -> Result<NodeConfig> {
    init_default_logging()?;
    let config = load_config_blocking(config_path)?;
    tracing::info!(
        node_id = %config.node_id,
        name = %config.node_name,
        listen = %config.listen_addr(),
        "zenith node configuration loaded"
    );
    Ok(config)
}
