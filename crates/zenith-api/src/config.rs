//! HTTP API server configuration.

use std::net::SocketAddr;

use serde::{Deserialize, Serialize};

/// Control-plane HTTP listener settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiConfig {
    pub listen_addr: SocketAddr,
}

impl ApiConfig {
    #[must_use]
    pub const fn new(listen_addr: SocketAddr) -> Self {
        Self { listen_addr }
    }
}
