use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{watch, RwLock};
use tracing::warn;

use zenith_core::{now_epoch_millis, NodeCapability, NodeId, NodeInfo};

/// Bu süreden uzun sessiz kalan peer ölü sayılır (ms).
// WiFi ve yüksek gecikmeli ağlar için 120 saniye — 30s çok kısa.
const PEER_TIMEOUT_MS: u64 = 120_000;

#[derive(Debug, Clone)]
pub struct PeerRegistry {
    peers: Arc<RwLock<HashMap<NodeId, PeerEntry>>>,
}

#[derive(Debug, Clone)]
pub struct PeerEntry {
    pub info: NodeInfo,
    pub addr: SocketAddr,
    pub connected: bool,
    pub last_seen: u64,
    /// Node'un yetenekleri — discovery announce'dan gelir.
    /// `None` = henüz bilinmiyor veya eski node.
    pub capability: Option<NodeCapability>,
}

impl Default for PeerRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl PeerRegistry {
    pub fn new() -> Self {
        Self {
            peers: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn upsert(&self, info: NodeInfo, addr: SocketAddr) {
        let mut peers = self.peers.write().await;
        let existing_cap = peers.get(&info.id).and_then(|e| e.capability.clone());

        // 0.0.0.0 adresi geçersiz — zaten kayıtlı doğru adres varsa ezme.
        let effective_addr = if addr.ip().is_unspecified() {
            if let Some(existing) = peers.get(&info.id) {
                if !existing.addr.ip().is_unspecified() {
                    existing.addr
                } else {
                    addr
                }
            } else {
                addr
            }
        } else {
            addr
        };

        peers.insert(
            info.id,
            PeerEntry {
                info,
                addr: effective_addr,
                connected: true,
                last_seen: now_epoch_millis(),
                capability: existing_cap,
            },
        );
    }

    pub async fn remove(&self, node_id: NodeId) {
        self.peers.write().await.remove(&node_id);
    }

    pub async fn get(&self, node_id: NodeId) -> Option<PeerEntry> {
        self.peers.read().await.get(&node_id).cloned()
    }

    pub async fn list(&self) -> Vec<PeerEntry> {
        self.peers.read().await.values().cloned().collect()
    }

    pub async fn count(&self) -> usize {
        self.peers.read().await.len()
    }

    /// Capability ile birlikte peer kaydeder/günceller.
    pub async fn upsert_with_capability(
        &self,
        info: NodeInfo,
        addr: SocketAddr,
        capability: NodeCapability,
    ) {
        let mut peers = self.peers.write().await;

        // 0.0.0.0 adresi geçersiz — zaten kayıtlı doğru adres varsa ezme.
        let effective_addr = if addr.ip().is_unspecified() {
            peers
                .get(&info.id)
                .filter(|e| !e.addr.ip().is_unspecified())
                .map_or(addr, |e| e.addr)
        } else {
            addr
        };

        peers.insert(
            info.id,
            PeerEntry {
                info,
                addr: effective_addr,
                connected: true,
                last_seen: now_epoch_millis(),
                capability: Some(capability),
            },
        );
    }

    /// Verilen gereksinimi karşılayan peer'ları döner.
    pub async fn list_capable(&self, req: &zenith_core::CapabilityRequirement) -> Vec<PeerEntry> {
        self.peers
            .read()
            .await
            .values()
            .filter(|e| e.capability.as_ref().is_some_and(|cap| cap.satisfies(req)))
            .cloned()
            .collect()
    }

    /// Belirli bir node'un capability'sini döner.
    pub async fn get_capability(&self, node_id: NodeId) -> Option<NodeCapability> {
        self.peers
            .read()
            .await
            .get(&node_id)
            .and_then(|e| e.capability.clone())
    }

    /// Peer'ın `last_seen` zamanını günceller — heartbeat timeout'u sıfırlar.
    /// TCP üzerinden mesaj alındığında çağrılır.
    pub async fn touch(&self, node_id: NodeId) {
        if let Some(entry) = self.peers.write().await.get_mut(&node_id) {
            entry.last_seen = now_epoch_millis();
        }
    }

    /// `PEER_TIMEOUT_MS` süredir güncellenmemiş peer'ları siler.
    /// Silinen peer'ların NodeId listesini döner.
    pub async fn remove_stale(&self) -> Vec<NodeId> {
        let now = now_epoch_millis();
        let mut peers = self.peers.write().await;
        let stale: Vec<NodeId> = peers
            .iter()
            .filter(|(_, e)| now.saturating_sub(e.last_seen) > PEER_TIMEOUT_MS)
            .map(|(id, _)| *id)
            .collect();
        for id in &stale {
            warn!(node_id = %id, "peer registry: removing stale peer");
            peers.remove(id);
        }
        stale
    }

    /// Periyodik temizlik döngüsü başlatır; `shutdown` true olunca durur.
    pub fn spawn_cleanup(self: Arc<Self>, interval: Duration, mut shutdown: watch::Receiver<bool>) {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    biased;
                    changed = shutdown.changed() => {
                        if changed.is_ok() && *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        self.remove_stale().await;
                    }
                }
            }
        });
    }
}
