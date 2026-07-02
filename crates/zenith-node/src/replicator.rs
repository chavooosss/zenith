//! Chunk replication service — storage event'lerini dinler,
//! yeni chunk'ları peer node'lara push eder.

use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::watch;
use tracing::{debug, info, warn};
use zenith_core::{
    now_epoch_millis, ChunkKey, EventBus, EventSubscriber, NodeId, StorageEvent, ZenithEvent,
};
use zenith_net::{push_chunk, PeerEntry, PeerRegistry, WireTransport};
use zenith_storage::ChunkManager;
use zenith_system::ReputationStore;

/// Bir chunk için hedef peer'ları seçer — shard'ları peer'lara **yayar**.
///
/// Naif "ilk N peer'ı al" yaklaşımı tüm shard'ları aynı peer'a yığıyordu
/// (bir node'a hiç shard düşmüyordu). Bunun yerine: eligible peer'lar
/// `NodeId`'ye göre sıralanır (deterministik taban), sonra chunk key'in
/// hash'ine göre döndürülür. Böylece farklı shard'lar farklı başlangıç
/// peer'larına dağılır, aynı chunk her zaman aynı hedefe gider (idempotent —
/// retry çift kopya oluşturmaz).
fn select_targets(key: ChunkKey, mut eligible: Vec<PeerEntry>, needed: usize) -> Vec<PeerEntry> {
    if eligible.is_empty() || needed == 0 {
        return Vec::new();
    }
    eligible.sort_by_key(|p| p.info.id.0);
    let offset = (key.0.as_u128() % eligible.len() as u128) as usize;
    eligible.rotate_left(offset);
    eligible.truncate(needed);
    eligible
}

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

        let targets = select_targets(key, eligible, needed);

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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use zenith_core::{NodeId, NodeInfo};

    fn peer(n: u8) -> PeerEntry {
        let addr: SocketAddr = format!("127.0.0.1:{}", 7000 + n as u16).parse().unwrap();
        PeerEntry {
            info: NodeInfo {
                id: NodeId::new(),
                name: format!("node-{n}").parse().unwrap(),
                listen_addr: addr,
                api_port: 8080,
                protocol_version: 1,
            },
            addr,
            connected: true,
            last_seen: 0,
            capability: None,
        }
    }

    #[test]
    fn empty_or_zero_needed_yields_nothing() {
        assert!(select_targets(ChunkKey::new(), vec![], 2).is_empty());
        assert!(select_targets(ChunkKey::new(), vec![peer(1)], 0).is_empty());
    }

    #[test]
    fn same_key_is_deterministic() {
        let peers = vec![peer(1), peer(2), peer(3)];
        let key = ChunkKey::new();
        let a = select_targets(key, peers.clone(), 1);
        let b = select_targets(key, peers, 1);
        assert_eq!(a.len(), 1);
        assert_eq!(a[0].info.id, b[0].info.id);
    }

    #[test]
    fn selection_is_order_independent() {
        // Registry farklı sırada verse bile aynı chunk aynı hedefe gitmeli.
        let key = ChunkKey::new();
        let mut peers = vec![peer(1), peer(2), peer(3)];
        let a = select_targets(key, peers.clone(), 1);
        peers.reverse();
        let b = select_targets(key, peers, 1);
        assert_eq!(a[0].info.id, b[0].info.id);
    }

    #[test]
    fn shards_spread_across_peers() {
        // Çok sayıda farklı chunk key, 3 peer'a makul biçimde dağılmalı —
        // hepsi tek peer'a yığılmamalı (eski naif davranışın regresyon testi).
        let peers = vec![peer(1), peer(2), peer(3)];
        let mut hits: HashMap<NodeId, usize> = HashMap::new();
        for _ in 0..300 {
            let t = select_targets(ChunkKey::new(), peers.clone(), 1);
            *hits.entry(t[0].info.id).or_default() += 1;
        }
        // Üç peer da en az bir shard almalı.
        assert_eq!(hits.len(), 3, "shard'lar 3 peer'a yayılmadı: {hits:?}");
        // Hiçbir peer toplamın %70'inden fazlasını almamalı (kabaca dengeli).
        assert!(
            hits.values().all(|&c| c < 210),
            "dağılım çok dengesiz: {hits:?}"
        );
    }

    #[test]
    fn needed_greater_than_peers_returns_all() {
        let peers = vec![peer(1), peer(2)];
        let t = select_targets(ChunkKey::new(), peers, 5);
        assert_eq!(t.len(), 2);
    }
}
