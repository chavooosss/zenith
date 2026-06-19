//! Per-node runtime context shared across tasks (no global mutable state).
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::watch;
use zenith_core::{EventBus, HealthStatus, NodeId, NodeInfo, NodeState, Result};
use zenith_infra::NodeConfig;
use zenith_net::{PeerConnManager, WireTransport};
use zenith_security::SecurityContext;

/// Reason the node is shutting down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShutdownReason {
    CtrlC,
    Requested,
}

/// Immutable handles and coordinated runtime state for one node process.
#[derive(Debug, Clone)]
pub struct NodeContext {
    config: NodeConfig,
    events: EventBus,
    state_tx: watch::Sender<NodeState>,
    state_rx: watch::Receiver<NodeState>,
    shutdown_tx: watch::Sender<Option<ShutdownReason>>,
    shutdown_rx: watch::Receiver<Option<ShutdownReason>>,
    started_at: Instant,
    /// Persistent outbound peer bağlantıları — handshake flood'ını önler.
    /// Tüm outbound mesaj gönderen modüller bu manager'ı paylaşır.
    peer_conns: Arc<PeerConnManager>,
}

impl NodeContext {
    /// Builds a new context from loaded configuration.
    #[must_use]
    pub fn new(config: NodeConfig) -> Arc<Self> {
        let (state_tx, state_rx) = watch::channel(NodeState::Initializing);
        let (shutdown_tx, shutdown_rx) = watch::channel(None);

        let node_info = config.to_node_info();
        let transport = WireTransport::Plain; // Orchestrator TLS varsa günceller.
        let peer_conns = PeerConnManager::new(node_info, transport, None);

        Arc::new(Self {
            config,
            events: EventBus::with_default_capacity(),
            state_tx,
            state_rx,
            shutdown_tx,
            shutdown_rx,
            started_at: Instant::now(),
            peer_conns,
        })
    }

    /// TLS destekli context oluştur.
    #[must_use]
    pub fn new_with_security(
        config: NodeConfig,
        security: Option<Arc<SecurityContext>>,
    ) -> Arc<Self> {
        let (state_tx, state_rx) = watch::channel(NodeState::Initializing);
        let (shutdown_tx, shutdown_rx) = watch::channel(None);

        let node_info = config.to_node_info();
        let transport = WireTransport::from_security(security.clone());
        let peer_conns = PeerConnManager::new(node_info, transport, security);

        Arc::new(Self {
            config,
            events: EventBus::with_default_capacity(),
            state_tx,
            state_rx,
            shutdown_tx,
            shutdown_rx,
            started_at: Instant::now(),
            peer_conns,
        })
    }

    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.config.node_id
    }

    #[must_use]
    pub fn started_at(&self) -> Instant {
        self.started_at
    }

    #[must_use]
    pub fn config(&self) -> &NodeConfig {
        &self.config
    }

    #[must_use]
    pub fn node_info(&self) -> NodeInfo {
        self.config.to_node_info()
    }

    #[must_use]
    pub fn events(&self) -> &EventBus {
        &self.events
    }

    #[must_use]
    pub fn state(&self) -> NodeState {
        *self.state_rx.borrow()
    }

    pub fn set_state(&self, state: NodeState) {
        let _ = self.state_tx.send(state);
    }

    pub fn subscribe_state(&self) -> watch::Receiver<NodeState> {
        self.state_rx.clone()
    }

    /// Requests an orderly shutdown.
    pub fn request_shutdown(&self, reason: ShutdownReason) {
        let _ = self.shutdown_tx.send(Some(reason));
    }

    pub fn subscribe_shutdown(&self) -> watch::Receiver<Option<ShutdownReason>> {
        self.shutdown_rx.clone()
    }

    #[must_use]
    pub fn health(&self) -> HealthStatus {
        let state = self.state();
        HealthStatus {
            node_id: self.node_id(),
            state,
            uptime_secs: self.started_at.elapsed().as_secs(),
            ready: state == NodeState::Running,
        }
    }

    pub fn publish_node_event(&self, event: zenith_core::NodeEvent) -> Result<()> {
        self.events.publish_typed(event).map(|_| ())
    }

    /// Persistent peer connection manager'a erişim.
    /// Outbound mesaj gönderen tüm modüller bunu kullanmalı.
    #[must_use]
    pub fn peer_conns(&self) -> &Arc<PeerConnManager> {
        &self.peer_conns
    }
}
