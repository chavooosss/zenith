//! Composed network runtime: TCP transport + UDP discovery.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::info;
use zenith_core::{EventBus, NodeInfo, Result};
use zenith_security::SecurityContext;
use zenith_system::SystemMetrics;

use crate::discovery::{run_discovery, DiscoveryConfig};
use crate::message::DiscoveryAnnounce;
use crate::peer_registry::{PeerEntry, PeerRegistry};
use crate::transport::{serve, DefaultMessageHandler, WireTransport};

/// Default interval between UDP discovery announces.
pub const DEFAULT_ANNOUNCE_INTERVAL: Duration = Duration::from_secs(3);

/// Network layer configuration.
#[derive(Debug, Clone)]
pub struct NetworkConfig {
    pub listen_addr: SocketAddr,
    pub discovery_bind: SocketAddr,
    pub discovery_broadcast: SocketAddr,
    pub node_info: NodeInfo,
    pub events: EventBus,
    pub metrics: Option<Arc<SystemMetrics>>,
    pub security: Option<Arc<SecurityContext>>,
    pub announce_interval: Duration,
    /// Raft veya başka protokoller için özel mesaj handler.
    pub message_handler: Option<Arc<dyn crate::transport::MessageHandler>>,
    /// Node capability — discovery announce'a dahil edilir.
    pub capability: Option<zenith_core::NodeCapability>,
    /// Taşıma override'ı (örn. QUIC). `None` ise `security`'den türetilir
    /// (Plain/Tls — eski davranış).
    pub wire_transport: Option<WireTransport>,
    /// Önceden kurulmuş QUIC server endpoint'i (STUN keşfi orchestrator'da
    /// yapıldığında). Varsa serve_quic doğrudan bunu kullanır.
    pub prebuilt_quic_server: Option<quinn::Endpoint>,
    /// Grid secret — discovery anonslarının HMAC kimlik doğrulaması için.
    pub grid_secret: Option<String>,
}

impl NetworkConfig {
    /// Builds network config from node listen/discovery endpoints.
    #[must_use]
    pub fn new(
        listen_addr: SocketAddr,
        discovery_port: u16,
        node_info: NodeInfo,
        events: EventBus,
        metrics: Option<Arc<SystemMetrics>>,
        security: Option<Arc<SecurityContext>>,
    ) -> Self {
        let discovery_bind = SocketAddr::from((Ipv4Addr::UNSPECIFIED, discovery_port));
        // Broadcast hedefi node'un kendi discovery portudur: LAN'daki tüm
        // node'lar aynı portu dinler varsayımı. Sabit :5005 kullanmak, farklı
        // port kullanan kurulumlarda discovery'yi sessizce köreltiyordu.
        let discovery_broadcast = SocketAddr::from((Ipv4Addr::BROADCAST, discovery_port));

        Self {
            listen_addr,
            discovery_bind,
            discovery_broadcast,
            node_info,
            events,
            metrics,
            security,
            announce_interval: DEFAULT_ANNOUNCE_INTERVAL,
            message_handler: None,
            capability: None,
            wire_transport: None,
            prebuilt_quic_server: None,
            grid_secret: None,
        }
    }
}

/// Runs TCP and UDP subsystems until [`NetworkService::stop`] is called.
#[derive(Debug)]
pub struct NetworkService {
    config: NetworkConfig,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
    peers: Arc<PeerRegistry>,
}

impl NetworkService {
    #[must_use]
    pub fn new(config: NetworkConfig) -> Self {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        Self {
            config,
            shutdown_tx,
            shutdown_rx,
            peers: Arc::new(PeerRegistry::new()),
        }
    }

    /// Harici PeerRegistry kullan — ComposedKeyHandler ile paylaşım için.
    #[must_use]
    pub fn with_peers(mut self, peers: Arc<PeerRegistry>) -> Self {
        self.peers = peers;
        self
    }

    /// Signals all network tasks to exit.
    pub fn stop(&self) {
        let _ = self.shutdown_tx.send(true);
    }

    #[must_use]
    pub fn peers(&self) -> Arc<PeerRegistry> {
        Arc::clone(&self.peers)
    }

    pub async fn known_peers(&self) -> Vec<PeerEntry> {
        self.peers.list().await
    }

    /// Spawns network tasks and returns join handles.
    pub fn spawn(self) -> NetworkHandle {
        let shutdown_tcp = self.shutdown_rx.clone();
        let shutdown_udp = self.shutdown_rx.clone();

        let config = self.config.clone();
        let local_id = config.node_info.id;
        let metrics = config.metrics.clone();

        let handler: Arc<dyn crate::transport::MessageHandler> = config
            .message_handler
            .clone()
            .unwrap_or_else(|| Arc::new(DefaultMessageHandler::new()));

        let transport = config
            .wire_transport
            .clone()
            .unwrap_or_else(|| WireTransport::from_security(config.security.clone()));

        let use_tls = transport.is_encrypted();
        let listen_addr = config.listen_addr;

        // QUIC seçildiyse UDP tabanlı accept döngüsü; yoksa TCP serve.
        let tcp = if let WireTransport::Quic(q) = &transport {
            let tls = q.tls.clone();
            let grid_secret = q.grid_secret.clone();
            let info = config.node_info.clone();
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let endpoint =
                    crate::quic::make_server_endpoint(listen_addr, &tls, grid_secret.as_deref())?;
                crate::quic::serve_quic(endpoint, info, h, shutdown_tcp).await
            })
        } else {
            tokio::spawn(serve(
                listen_addr,
                config.node_info.clone(),
                transport,
                handler,
                metrics.clone(),
                shutdown_tcp,
            ))
        };

        let announce = if let Some(cap) = config.capability.clone() {
            DiscoveryAnnounce::from_node_with_capability(&config.node_info, use_tls, cap)
        } else {
            DiscoveryAnnounce::from_node(&config.node_info, use_tls)
        };

        let discovery_config = DiscoveryConfig {
            bind_addr: config.discovery_bind,
            broadcast_addr: config.discovery_broadcast,
            announce,
            announce_interval: config.announce_interval,
            grid_secret: config.grid_secret.clone(),
        };

        let events = config.events.clone();
        let registry = Arc::clone(&self.peers);

        let udp = tokio::spawn(async move {
            match run_discovery(
                discovery_config,
                events,
                local_id,
                metrics,
                Some(registry),
                shutdown_udp,
            )
            .await
            {
                Ok(()) => Ok(()),

                Err(e) => {
                    tracing::error!(error = %e, "discovery task crashed");
                    Err(e)
                }
            }
        });

        // PeerRegistry için periyodik stale temizliği başlat.
        let cleanup_registry = Arc::clone(&self.peers);
        let cleanup_shutdown = self.shutdown_rx.clone();
        cleanup_registry.spawn_cleanup(Duration::from_secs(30), cleanup_shutdown);

        info!(%listen_addr, "network service spawned");

        NetworkHandle {
            tcp,
            udp,
            service: self,
        }
    }

    /// Runs until stopped. Prefer [`spawn`](Self::spawn) inside the node runtime.
    pub async fn run(self) -> Result<()> {
        let handle = self.spawn();
        handle.wait().await
    }
}

/// Join handles for spawned network tasks.
#[derive(Debug)]
pub struct NetworkHandle {
    tcp: JoinHandle<Result<()>>,
    udp: JoinHandle<Result<()>>,
    service: NetworkService,
}

impl NetworkHandle {
    pub fn stop(&self) {
        self.service.stop();
    }

    /// Underlying service'e erişim — peer registry gibi kaynaklar için.
    #[must_use]
    pub fn service(&self) -> &NetworkService {
        &self.service
    }

    pub async fn wait(self) -> Result<()> {
        let (tcp, udp) = tokio::join!(self.tcp, self.udp);

        match tcp {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(e),
            Err(e) => {
                return Err(zenith_core::ZenithError::Internal(format!(
                    "tcp task panicked: {e}"
                )));
            }
        }

        match udp {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(e),
            Err(e) => {
                return Err(zenith_core::ZenithError::Internal(format!(
                    "udp task panicked: {e}"
                )));
            }
        }

        Ok(())
    }
}
