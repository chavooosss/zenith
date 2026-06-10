//! Composed TLS runtime: shared connector + acceptor pair.

use std::sync::Arc;

use tokio_rustls::{TlsAcceptor, TlsConnector};
use zenith_core::Result;

use crate::config::TlsConfig;
use crate::tls::{build_client_config, build_server_config, server_name};
use crate::traits::{RustlsAcceptor, RustlsConnector, SecureAcceptor, SecureConnector};

/// TLS-enabled security runtime for a node.
#[derive(Debug, Clone)]
pub struct SecurityContext {
    config: TlsConfig,
    connector: Arc<RustlsConnector>,
    acceptor: Arc<RustlsAcceptor>,
}

impl SecurityContext {
    /// Builds a new security context from TLS configuration.
    pub fn new(config: TlsConfig) -> Result<Self> {
        let client = build_client_config(&config)?;
        let server = build_server_config(&config)?;
        let sni = server_name(&config)?;

        let connector = TlsConnector::from(client);
        let acceptor = TlsAcceptor::from(server);

        Ok(Self {
            config,
            connector: Arc::new(RustlsConnector::new(connector, sni)),
            acceptor: Arc::new(RustlsAcceptor::new(acceptor)),
        })
    }

    #[must_use]
    pub fn config(&self) -> &TlsConfig {
        &self.config
    }

    #[must_use]
    pub fn connector(&self) -> Arc<dyn SecureConnector> {
        Arc::clone(&self.connector) as Arc<dyn SecureConnector>
    }

    #[must_use]
    pub fn acceptor(&self) -> Arc<dyn SecureAcceptor> {
        Arc::clone(&self.acceptor) as Arc<dyn SecureAcceptor>
    }

    #[must_use]
    pub fn rustls_connector(&self) -> Arc<RustlsConnector> {
        Arc::clone(&self.connector)
    }

    #[must_use]
    pub fn rustls_acceptor(&self) -> Arc<RustlsAcceptor> {
        Arc::clone(&self.acceptor)
    }
}

/// Returns `None` when TLS is disabled.
pub fn try_build(config: TlsConfig) -> Result<Option<SecurityContext>> {
    if !config.is_enabled() {
        return Ok(None);
    }
    SecurityContext::new(config).map(Some)
}
