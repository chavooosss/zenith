//! Trait-based secure transport abstractions.

use std::net::SocketAddr;

use async_trait::async_trait;
use rustls::pki_types::ServerName;
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::server::TlsStream as ServerTlsStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use zenith_core::Result;

/// Establishes TLS client connections.
#[async_trait]
pub trait SecureConnector: Send + Sync {
    /// Performs a TLS handshake over an established TCP connection.
    async fn connect(&self, tcp: TcpStream) -> Result<TlsStream<TcpStream>>;

    /// Connects to a remote endpoint and completes the TLS handshake.
    async fn connect_to(&self, addr: SocketAddr) -> Result<TlsStream<TcpStream>>;
}

/// Accepts TLS server connections.
#[async_trait]
pub trait SecureAcceptor: Send + Sync {
    /// Completes a TLS handshake for an inbound TCP connection.
    async fn accept(&self, tcp: TcpStream) -> Result<ServerTlsStream<TcpStream>>;
}

/// `rustls`-backed connector.
#[derive(Clone)]
pub struct RustlsConnector {
    inner: TlsConnector,
    server_name: ServerName<'static>,
}

impl std::fmt::Debug for RustlsConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RustlsConnector")
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

impl RustlsConnector {
    #[must_use]
    pub fn new(inner: TlsConnector, server_name: ServerName<'static>) -> Self {
        Self { inner, server_name }
    }
}

#[async_trait]
impl SecureConnector for RustlsConnector {
    async fn connect(&self, tcp: TcpStream) -> Result<TlsStream<TcpStream>> {
        self.inner
            .connect(self.server_name.clone(), tcp)
            .await
            .map_err(|e| map_handshake_err("connect", e))
    }

    async fn connect_to(&self, addr: SocketAddr) -> Result<TlsStream<TcpStream>> {
        let tcp = TcpStream::connect(addr).await.map_err(|e| {
            zenith_core::ZenithError::Network(zenith_core::NetworkError::ConnectionFailed {
                endpoint: addr.to_string(),
                source: e,
            })
        })?;
        self.connect(tcp).await
    }
}

/// `rustls`-backed acceptor.
#[derive(Clone)]
pub struct RustlsAcceptor {
    inner: TlsAcceptor,
}

impl std::fmt::Debug for RustlsAcceptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RustlsAcceptor").finish_non_exhaustive()
    }
}

impl RustlsAcceptor {
    #[must_use]
    pub fn new(inner: TlsAcceptor) -> Self {
        Self { inner }
    }
}

#[async_trait]
impl SecureAcceptor for RustlsAcceptor {
    async fn accept(&self, tcp: TcpStream) -> Result<ServerTlsStream<TcpStream>> {
        self.inner
            .accept(tcp)
            .await
            .map_err(|e| map_handshake_err("accept", e))
    }
}

fn map_handshake_err(peer: &str, e: std::io::Error) -> zenith_core::ZenithError {
    zenith_core::ZenithError::Security(zenith_core::SecurityError::TlsHandshakeFailed {
        peer: peer.into(),
        reason: e.to_string(),
    })
}
