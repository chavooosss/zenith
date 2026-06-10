//! Chunk replication service — storage event'lerini dinler,
//! yeni chunk'ları peer node'lara push eder.

use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::watch;
use tracing::{debug, info, warn};
use zenith_core::{
    now_epoch_millis, ChunkKey, EventBus, EventSubscriber, NodeId, StorageEvent, ZenithEvent,
};
use zenith_net::{push_chunk, PeerRegistry, WireTransport};
use zenith_storage::ChunkManager;
use zenith_system::ReputationStore;

/// Kaç peer'a kopyalanacağını belirler.
#[derive(Debug, Clone)]
pub struct ReplicationPolicy {
    /// Toplam kopya sayısı (lokal dahil). Minimum 1.
    pub replication_factor: usize,
}

impl Default for ReplicationPolicy {
    fn default() -> Self {
        Self {
            replication_factor: 2,
        }
    }
}

/// Yeni chunk'ları peer'lara push eden servis.
#[derive(Debug)]
pub struct Replicator {
    local_id: NodeId,
    policy: ReplicationPolicy,
    storage: Arc<ChunkManager>,
    registry: Arc<PeerRegistry>,
    events: EventBus,
    transport: WireTransport,
    local_info: zenith_core::NodeInfo,
    /// Peer reputation — DEGRADED node'lara replikasyon yapılmaz.
    reputation: Arc<ReputationStore>,
}

impl Replicator {
    #[must_use]
    pub fn new(
        local_id: NodeId,
        policy: ReplicationPolicy,
        storage: Arc<ChunkManager>,
        registry: Arc<PeerRegistry>,
        events: EventBus,
        transport: WireTransport,
        local_info: zenith_core::NodeInfo,
    ) -> Self {
        Self {
            local_id,
            policy,
            storage,
            registry,
            events,
            transport,
            local_info,
            reputation: ReputationStore::new(),
        }
    }

    /// Harici reputation store ile oluşturur.
    #[must_use]
    pub fn with_reputation(mut self, reputation: Arc<ReputationStore>) -> Self {
        self.reputation = reputation;
        self
    }

    /// Replication döngüsünü başlatır; `shutdown` true olunca durur.
    pub async fn run(self, mut shutdown: watch::Receiver<bool>) {
        let mut sub = EventSubscriber::new(self.events.subscribe());
        info!(node_id = %self.local_id, factor = self.policy.replication_factor, "replicator started");

        loop {
            tokio::select! {
                biased;

                changed = shutdown.changed() => {
                    if changed.is_ok() && *shutdown.borrow() {
                        info!("replicator shutting down");
                        break;
                    }
                }

                event = sub.recv() => {
                    match event {
                        Ok(ZenithEvent::Storage(StorageEvent::ChunkStored { key, node_id, .. })) => {
                            if node_id == self.local_id {
                                self.replicate(key).await;
                            }
                        }
                        Ok(_) => {}
                        Err(e) => {
                            warn!(error = %e, "replicator event error");
                        }
                    }
                }
            }
        }
    }

    async fn replicate(&self, key: ChunkKey) {
        let all_peers = self.registry.list().await;
        let needed = self.policy.replication_factor.saturating_sub(1);
        if needed == 0 || all_peers.is_empty() {
            debug!(%key, "no replication needed");
            return;
        }

        // Reputation filtresi: sadece görev kabul edebilen peer'ları seç.
        let mut eligible = Vec::new();
        for peer in all_peers {
            if self.reputation.can_accept_tasks(peer.info.id).await {
                eligible.push(peer);
            } else {
                debug!(
                    %key,
                    peer_id = %peer.info.id,
                    "skipping degraded/suspended peer for replication"
                );
            }
        }

        if eligible.is_empty() {
            warn!(%key, "no eligible peers for replication (all degraded/banned)");
            return;
        }

        let data = match self.storage.get(key).await {
            Ok(d) => d,
            Err(e) => {
                warn!(%key, error = %e, "replicator: could not read chunk");
                return;
            }
        };

        let targets: Vec<_> = eligible.into_iter().take(needed).collect();

        for peer in targets {
            let peer_addr = peer.addr;
            let peer_id = peer.info.id;
            let data_clone = Bytes::clone(&data);
            let transport = self.transport.clone();
            let local_info = self.local_info.clone();
            let events = self.events.clone();
            let local_id = self.local_id;
            let started_at = now_epoch_millis();
            let reputation = Arc::clone(&self.reputation);

            tokio::spawn(async move {
                debug!(%key, %peer_id, "pushing chunk to peer");

                events
                    .publish_typed(StorageEvent::TransferStarted {
                        key,
                        from: local_id,
                        to: peer_id,
                        bytes: data_clone.len() as u64,
                        at: started_at,
                    })
                    .ok();

                match push_chunk(peer_addr, key, data_clone, local_info, &transport).await {
                    Ok(()) => {
                        let duration_ms = now_epoch_millis().saturating_sub(started_at);
                        info!(%key, %peer_id, duration_ms, "chunk replicated");
                        events
                            .publish_typed(StorageEvent::ChunkReplicated {
                                key,
                                source: local_id,
                                target: peer_id,
                                at: now_epoch_millis(),
                            })
                            .ok();
                        events
                            .publish_typed(StorageEvent::TransferCompleted {
                                key,
                                from: local_id,
                                to: peer_id,
                                duration_ms,
                                at: now_epoch_millis(),
                            })
                            .ok();
                    }
                    Err(e) => {
                        warn!(%key, %peer_id, error = %e, "chunk replication failed");
                        // Transfer başarısız → reputation cezası.
                        reputation.record_transfer_failed(peer_id).await;
                        events
                            .publish_typed(StorageEvent::TransferFailed {
                                key,
                                from: local_id,
                                to: peer_id,
                                reason: e.to_string(),
                                at: now_epoch_millis(),
                            })
                            .ok();
                    }
                }
            });
        }
    }
}
