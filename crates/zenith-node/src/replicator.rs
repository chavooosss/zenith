//! Chunk replication service — storage event'lerini dinler,
//! yeni chunk'ları peer node'lara push eder.

use std::sync::Arc;

use tokio::sync::watch;
use tracing::{debug, info, warn};
use zenith_core::{
    now_epoch_millis, ChunkKey, EventBus, EventSubscriber, NodeId, StorageEvent, ZenithEvent,
};
use zenith_net::{push_chunk, PeerEntry, PeerRegistry, WireTransport};
use zenith_storage::ChunkManager;
use zenith_system::{HashRing, ReputationStore};

/// Bir chunk'ın **tek sahibini** seçer — origin dahil node havuzundan,
/// consistent hashing (`HashRing`) ile.
///
/// Tek-kopya erasure modeli: her shard cluster'da tek bir node'da tutulur.
/// Sahip, origin + eligible peer'lardan kurulan hash ring'de chunk key'in
/// düştüğü noktadan bulunur. Ring deterministiktir: aynı üyelik + aynı key
/// her node'da aynı sahibi verir. Eski `key mod N` seçiminden farkı: node
/// ekleme/çıkarmada yerleşimlerin tamamı değil sadece ~1/N'i taşınır
/// (minimal disruption). Sahip origin ise shard lokalde kalır; başka node
/// ise oraya taşınır (push + origin'den sil). Erasure'ın kendi 3-parity
/// fazlalığı dayanıklılığı sağlar — üstüne tam kopya replikasyonu gereksizdir.
fn select_owner(key: ChunkKey, local_id: NodeId, eligible: &[PeerEntry]) -> NodeId {
    let mut ring = HashRing::new();
    ring.add_node(local_id);
    for p in eligible {
        ring.add_node(p.info.id);
    }
    ring.lookup(&key.0.to_string()).unwrap_or(local_id)
}

/// Replikasyon politikası.
///
/// Tek-kopya erasure modelinde her shard tek node'da tutulur; dayanıklılık
/// erasure'ın 3-parity fazlalığından gelir. Bu tip geriye uyumluluk için
/// korunuyor (gelecekte konfigüre edilebilir tolerans için yer tutucu).
#[derive(Debug, Clone, Default)]
pub struct ReplicationPolicy;

/// Yeni chunk'ları peer'lara push eden servis.
#[derive(Debug)]
pub struct Replicator {
    local_id: NodeId,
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
        _policy: ReplicationPolicy,
        storage: Arc<ChunkManager>,
        registry: Arc<PeerRegistry>,
        events: EventBus,
        transport: WireTransport,
        local_info: zenith_core::NodeInfo,
    ) -> Self {
        Self {
            local_id,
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
        info!(node_id = %self.local_id, "replicator started (tek-kopya erasure modeli)");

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
                        Err(zenith_core::ZenithError::System(
                            zenith_core::SystemError::EventChannelLagged { count },
                        )) => {
                            warn!(skipped = count, "replicator event bus'ta geride kaldı");
                        }
                        // Kanal kapandı — çık (yoksa recv anında dönüp sıcak döngü olur).
                        Err(_) => break,
                    }
                }
            }
        }
    }

    async fn replicate(&self, key: ChunkKey) {
        let all_peers = self.registry.list().await;
        if all_peers.is_empty() {
            debug!(%key, "tek node — shard lokalde tutuluyor");
            return;
        }

        // Reputation filtresi: sadece görev kabul edebilen peer'ları havuza al.
        let mut eligible = Vec::new();
        for peer in all_peers {
            if self.reputation.can_accept_tasks(peer.info.id).await {
                eligible.push(peer);
            } else {
                debug!(%key, peer_id = %peer.info.id, "degraded/suspended peer havuzdan çıkarıldı");
            }
        }
        if eligible.is_empty() {
            warn!(%key, "eligible peer yok — shard lokalde tutuluyor");
            return;
        }

        // Tek-kopya modeli: bu shard'ın tek sahibini seç (origin + peer havuzu).
        let owner = select_owner(key, self.local_id, &eligible);
        if owner == self.local_id {
            debug!(%key, "bu shard'ın sahibi bu node — lokalde tutuluyor");
            return;
        }

        let Some(target) = eligible.into_iter().find(|p| p.info.id == owner) else {
            return; // owner her zaman havuzdan gelir — buraya düşülmez.
        };

        let data = match self.storage.get(key).await {
            Ok(d) => d,
            Err(e) => {
                warn!(%key, error = %e, "replicator: chunk okunamadı");
                return;
            }
        };

        let peer_addr = target.addr;
        let peer_id = target.info.id;
        let transport = self.transport.clone();
        let local_info = self.local_info.clone();
        let events = self.events.clone();
        let local_id = self.local_id;
        let started_at = now_epoch_millis();
        let reputation = Arc::clone(&self.reputation);
        let storage = Arc::clone(&self.storage);

        tokio::spawn(async move {
            debug!(%key, %peer_id, "shard sahibine taşınıyor");

            events
                .publish_typed(StorageEvent::TransferStarted {
                    key,
                    from: local_id,
                    to: peer_id,
                    bytes: data.len() as u64,
                    at: started_at,
                })
                .ok();

            match push_chunk(peer_addr, key, data, local_info, &transport).await {
                Ok(()) => {
                    let duration_ms = now_epoch_millis().saturating_sub(started_at);
                    info!(%key, %peer_id, duration_ms, "shard sahibine taşındı");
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
                    // Bu node shard'ın sahibi değil ve transfer başarılı —
                    // veri artık sahipte var, lokalden sil (tek-kopya, disk tasarrufu).
                    // Push başarısız olsaydı silinmezdi (veri kaybı önlenir).
                    match storage.delete(key).await {
                        Ok(()) => debug!(%key, "shard origin'den silindi (tek-kopya)"),
                        Err(e) => {
                            warn!(%key, error = %e, "shard taşındı ama origin'den silinemedi")
                        }
                    }
                }
                Err(e) => {
                    warn!(%key, %peer_id, error = %e, "shard taşıma başarısız — lokalde tutuluyor");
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
    fn single_node_owns_itself() {
        // Peer yoksa havuz sadece origin — sahip her zaman origin.
        let local = NodeId::new();
        assert_eq!(select_owner(ChunkKey::new(), local, &[]), local);
    }

    #[test]
    fn same_key_is_deterministic() {
        let local = NodeId::new();
        let peers = vec![peer(1), peer(2), peer(3)];
        let key = ChunkKey::new();
        assert_eq!(
            select_owner(key, local, &peers),
            select_owner(key, local, &peers)
        );
    }

    #[test]
    fn selection_is_order_independent() {
        // Registry farklı sırada verse bile aynı chunk aynı sahibe gitmeli.
        let local = NodeId::new();
        let key = ChunkKey::new();
        let mut peers = vec![peer(1), peer(2), peer(3)];
        let a = select_owner(key, local, &peers);
        peers.reverse();
        let b = select_owner(key, local, &peers);
        assert_eq!(a, b);
    }

    #[test]
    fn owner_is_always_in_pool() {
        // Seçilen sahip her zaman origin ya da bir peer olmalı.
        let local = NodeId::new();
        let peers = vec![peer(1), peer(2)];
        let valid: Vec<NodeId> = peers
            .iter()
            .map(|p| p.info.id)
            .chain(std::iter::once(local))
            .collect();
        for _ in 0..100 {
            let owner = select_owner(ChunkKey::new(), local, &peers);
            assert!(valid.contains(&owner));
        }
    }

    #[test]
    fn shards_spread_across_all_nodes_including_origin() {
        // Tek-kopya modeli: 9 shard origin dahil 3 node'a dengeli dağılmalı;
        // hiçbiri boş kalmamalı, hiçbiri hepsini almamalı (regresyon testi).
        let local = NodeId::new();
        let peers = vec![peer(1), peer(2)]; // origin + 2 peer = 3 node havuz
        let mut hits: HashMap<NodeId, usize> = HashMap::new();
        for _ in 0..300 {
            let owner = select_owner(ChunkKey::new(), local, &peers);
            *hits.entry(owner).or_default() += 1;
        }
        assert_eq!(hits.len(), 3, "shard'lar 3 node'a yayılmadı: {hits:?}");
        assert!(hits.contains_key(&local), "origin hiç shard almadı");
        assert!(
            hits.values().all(|&c| c < 210),
            "dağılım çok dengesiz: {hits:?}"
        );
    }

    #[test]
    fn node_removal_moves_only_fraction_of_keys() {
        // Consistent hashing'in varlık sebebi: 4 node'luk havuzdan 1 node
        // çıkınca yerleşimlerin tamamı değil, kabaca 1/4'ü taşınmalı.
        // (Eski `key mod N` seçiminde N değişince neredeyse hepsi taşınırdı.)
        let local = NodeId::new();
        let leaving = peer(9);
        let peers_before = vec![peer(1), peer(2), leaving.clone()];
        let peers_after: Vec<PeerEntry> = peers_before
            .iter()
            .filter(|p| p.info.id != leaving.info.id)
            .cloned()
            .collect();

        let keys: Vec<ChunkKey> = (0..400).map(|_| ChunkKey::new()).collect();
        let moved = keys
            .iter()
            .filter(|&&k| {
                let before = select_owner(k, local, &peers_before);
                let after = select_owner(k, local, &peers_after);
                // Ayrılan node'un shard'ları zorunlu taşınır — onları sayma.
                before != leaving.info.id && before != after
            })
            .count();

        // 400 key'in ayrılan node'da olmayanları (~300) yer değiştirmemeli.
        // Payına %10 tolerans bırakıyoruz (vnode dengesizliği).
        assert!(
            moved < 40,
            "node çıkışında {moved}/400 key taşındı — consistent hashing çalışmıyor"
        );
    }
}
