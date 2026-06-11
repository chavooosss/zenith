//! Raft consensus ↔ TCP transport köprüsü.
//!
//! İki yönlü çalışır:
//!
//! **Outbound** (RaftNode → TCP):
//!   `run_raft_sender` — RaftNode'un `msg_tx`'inden mesaj okur,
//!   `WireMessage::RaftConsensus` olarak hedef peer'a gönderir.
//!
//! **Inbound** (TCP → RaftNode):
//!   `RaftMessageHandler` — gelen `WireMessage::RaftConsensus`'u yakalar,
//!   deserialize eder, `RaftHandle::handle_message()`'a iletir.

use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::{mpsc, watch};
use tracing::{debug, warn};
use zenith_consensus::{RaftHandle, RaftMessage};
use zenith_core::{NodeId, NodeInfo, Result};
use zenith_net::{
    send_wire_message, DefaultMessageHandler, MessageHandler, PeerRegistry, WireMessage,
    WireTransport,
};

// ---------------------------------------------------------------------------
// Inbound handler
// ---------------------------------------------------------------------------

/// TCP'den gelen `RaftConsensus` mesajlarını `RaftHandle`'a iletir.
///
/// Diğer mesaj tiplerini `DefaultMessageHandler`'a devreder.
#[derive(Debug)]
pub struct RaftMessageHandler {
    raft: RaftHandle,
    inner: DefaultMessageHandler,
}

impl RaftMessageHandler {
    #[must_use]
    pub fn new(raft: RaftHandle) -> Self {
        Self {
            raft,
            inner: DefaultMessageHandler::new(),
        }
    }

    /// Arc'a sar — `NetworkConfig::message_handler` için.
    #[must_use]
    pub fn into_arc(self) -> Arc<Self> {
        Arc::new(self)
    }
}

#[async_trait]
impl MessageHandler for RaftMessageHandler {
    async fn handle(&self, peer: SocketAddr, message: WireMessage) -> Result<()> {
        match message {
            WireMessage::RaftConsensus { from, payload } => {
                match serde_json::from_slice::<RaftMessage>(&payload) {
                    Ok(msg) => {
                        debug!(%peer, %from, "raft message received");
                        if let Err(e) = self.raft.handle_message(from, msg).await {
                            warn!(%peer, %from, error = %e, "raft handle_message failed");
                        }
                    }
                    Err(e) => {
                        warn!(%peer, error = %e, "raft payload deserialize failed");
                    }
                }
                Ok(())
            }
            other => self.inner.handle(peer, other).await,
        }
    }
}

// ---------------------------------------------------------------------------
// Outbound sender task
// ---------------------------------------------------------------------------

/// RaftNode'dan gelen mesajları TCP üzerinden peer'lara gönderir.
///
/// `msg_rx`: RaftNode'un `msg_tx` kanalından üretilen mesajlar.
/// `peers`: hedef node_id → SocketAddr çözümü için.
/// `node_info`: TCP handshake için local node bilgisi.
/// `transport`: Plain veya TLS.
pub async fn run_raft_sender(
    local_id: NodeId,
    mut msg_rx: mpsc::Receiver<(NodeId, RaftMessage)>,
    peers: Arc<PeerRegistry>,
    node_info: NodeInfo,
    transport: WireTransport,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            biased;

            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    debug!(id = %local_id, "raft sender shutting down");
                    break;
                }
            }

            msg = msg_rx.recv() => {
                let Some((target_id, raft_msg)) = msg else { break };

                // PeerRegistry'den hedef adresini bul.
                let target_addr = peers.get_addr(target_id).await;
                let Some(addr) = target_addr else {
                    debug!(id = %local_id, target = %target_id, "raft target peer not in registry (startup)");
                    continue;
                };

                // Serialize.
                let payload = match serde_json::to_vec(&raft_msg) {
                    Ok(p) => p,
                    Err(e) => {
                        warn!(error = %e, "raft message serialize failed");
                        continue;
                    }
                };

                let wire_msg = WireMessage::RaftConsensus { from: local_id, payload };
                let ni = node_info.clone();
                let transport = transport.clone();

                // Fire-and-forget — Raft kendi retry'ını yönetir.
                tokio::spawn(async move {
                    if let Err(e) = send_wire_message(addr, ni, wire_msg, &transport).await {
                        debug!(target = %target_id, error = %e, "raft send failed (will retry via heartbeat)");
                    }
                });
            }
        }
    }
}

// ---------------------------------------------------------------------------
// PeerRegistry yardımcısı
// ---------------------------------------------------------------------------

/// `PeerRegistry`'ye `NodeId → SocketAddr` lookup ekler.
/// Mevcut `PeerRegistry` API'ı üzerine extension metodu gibi çalışır.
#[async_trait]
pub trait PeerRegistryExt {
    async fn get_addr(&self, id: NodeId) -> Option<SocketAddr>;
}

#[async_trait]
impl PeerRegistryExt for PeerRegistry {
    async fn get_addr(&self, id: NodeId) -> Option<SocketAddr> {
        self.list()
            .await
            .into_iter()
            .find(|e| e.info.id == id)
            .map(|e| e.addr)
    }
}
