//! HTTP server lifecycle.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::serve::ListenerExt;
use axum::Router;
use rustls::ServerConfig;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::info;
use zenith_core::{NetworkError, Result, ZenithError};

use crate::config::ApiConfig;
use crate::handlers;
use crate::state::ApiState;
use crate::tls_listener::TlsListener;

/// Control-plane HTTP server.
#[derive(Debug, Clone)]
pub struct ApiServer {
    config: ApiConfig,
    state: ApiState,
    tls: Option<Arc<ServerConfig>>,
}

impl ApiServer {
    #[must_use]
    pub fn new(config: ApiConfig, state: ApiState) -> Self {
        Self {
            config,
            state,
            tls: None,
        }
    }

    /// Sunucuyu TLS ile çalıştırır (https).
    ///
    /// Verilmezse düz HTTP dinlenir. Hangisinin ne zaman kullanılacağı
    /// çağıran tarafın kararı: node yalnızca loopback'e bağlıyken düz
    /// HTTP kalır, dış arayüze açılırken TLS zorunludur.
    #[must_use]
    pub fn with_tls(mut self, config: Arc<ServerConfig>) -> Self {
        self.tls = Some(config);
        self
    }

    #[must_use]
    pub fn listen_addr(&self) -> SocketAddr {
        self.config.listen_addr
    }

    pub fn router(&self) -> Router {
        handlers::router(self.state.clone())
    }

    /// Spawns the HTTP server; stops when `shutdown` is `true` or the task is aborted.
    pub fn spawn(self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<Result<()>> {
        tokio::spawn(async move {
            let addr = self.config.listen_addr;
            let listener = TcpListener::bind(addr).await.map_err(|e| {
                ZenithError::Network(NetworkError::ConnectionFailed {
                    endpoint: addr.to_string(),
                    source: e,
                })
            })?;
            let scheme = if self.tls.is_some() { "https" } else { "http" };
            info!(%addr, scheme, "control-plane api listening");

            let app = self.router();
            let shutdown_signal = async move {
                loop {
                    if *shutdown.borrow() {
                        break;
                    }
                    if shutdown.changed().await.is_err() {
                        break;
                    }
                }
                info!(%addr, "control-plane api shutting down");
            };

            // ConnectInfo: dashboard oturum token'ı yalnızca loopback'ten
            // gelen isteğe verilir, bunun için istemci adresi gerekiyor.
            let make_service = app.into_make_service_with_connect_info::<SocketAddr>();

            match self.tls {
                Some(tls) => {
                    let tls_listener = TlsListener::new(listener, tls).map_err(|e| {
                        ZenithError::Network(NetworkError::ConnectionFailed {
                            endpoint: addr.to_string(),
                            source: e,
                        })
                    })?;
                    // `tap_io` yalnızca ConnectInfo için: axum'un `Connected`
                    // uyarlaması TcpListener ve TapIo için tanımlı, kendi
                    // dinleyicimize orphan kuralı yüzünden yazılamıyor.
                    // Bu sarmalayıcı istemci adresini yerine ulaştırıyor.
                    axum::serve(tls_listener.tap_io(|_| {}), make_service)
                        .with_graceful_shutdown(shutdown_signal)
                        .await
                }
                None => {
                    axum::serve(listener, make_service)
                        .with_graceful_shutdown(shutdown_signal)
                        .await
                }
            }
            .map_err(|e| ZenithError::Internal(format!("api server error: {e}")))?;
            Ok(())
        })
    }

    /// Runs until `shutdown` becomes true.
    pub async fn run(self, shutdown: watch::Receiver<bool>) -> Result<()> {
        match self.spawn(shutdown).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(e),
            Err(e) => Err(ZenithError::Internal(format!("api task panicked: {e}"))),
        }
    }
}
