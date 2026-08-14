//! Cluster state registry — tüm cluster'ın anlık görünümü.
//!
//! Her node için şunları tutar:
//! - `NodeCapability` (statik — discovery'den gelir)
//! - `NodeLoad` (dinamik — periyodik broadcast'tan gelir)
//! - Alive/dead durumu
//! - Son görülme zamanı
//!
//! Task scheduler bu registry'yi kullanarak
//! "hangi node bu görevi çalıştırabilir?" sorusunu yanıtlar.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::RwLock;
use tracing::{debug, info};
use zenith_core::{CapabilityRequirement, NodeCapability, NodeId, NodeLoad};

// ---------------------------------------------------------------------------
// ClusterNodeState
// ---------------------------------------------------------------------------

/// Cluster'daki bir node'un tam durumu.
#[derive(Debug, Clone)]
pub struct ClusterNodeState {
    pub node_id: NodeId,
    /// Statik yetenek bilgisi (discovery'den gelir).
    pub capability: Option<NodeCapability>,
    /// Anlık yük bilgisi (broadcast'tan gelir).
    pub load: NodeLoad,
    /// Node alive mı?
    pub alive: bool,
    /// Son güncelleme zamanı (epoch ms).
    pub last_updated: u64,
}

impl ClusterNodeState {
    fn new(node_id: NodeId) -> Self {
        Self {
            node_id,
            capability: None,
            load: NodeLoad::zero(),
            alive: true,
            last_updated: zenith_core::now_epoch_millis(),
        }
    }

    /// Node hem alive hem task kabul edebilecek durumda mı?
    #[must_use]
    pub fn is_available(&self) -> bool {
        self.alive && self.load.can_accept_task()
    }

    /// Verilen gereksinimi karşılıyor mu?
    #[must_use]
    pub fn satisfies(&self, req: &CapabilityRequirement) -> bool {
        self.is_available()
            && self
                .capability
                .as_ref()
                .is_none_or(|cap| cap.satisfies(req))
    }
}

// ---------------------------------------------------------------------------
// ClusterRegistry
// ---------------------------------------------------------------------------

/// Thread-safe cluster state deposu.
///
/// Tüm cluster'ın anlık görünümünü tutar.
/// Node'lar keşfedildiğinde eklenir, kaybolduğunda dead olarak işaretlenir.
/// Load broadcast'ları geldiğinde güncellenir.
#[derive(Debug, Default)]
pub struct ClusterRegistry {
    nodes: RwLock<HashMap<NodeId, ClusterNodeState>>,
}

impl ClusterRegistry {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Node keşfedildi — registry'ye ekle veya alive olarak işaretle.
    pub async fn node_discovered(&self, node_id: NodeId, capability: Option<NodeCapability>) {
        let mut nodes = self.nodes.write().await;
        let entry = nodes
            .entry(node_id)
            .or_insert_with(|| ClusterNodeState::new(node_id));
        entry.alive = true;
        entry.last_updated = zenith_core::now_epoch_millis();
        if let Some(cap) = capability {
            entry.capability = Some(cap);
        }
        info!(%node_id, "cluster: node keşfedildi");
    }

    /// Node kayboldu — dead olarak işaretle.
    pub async fn node_lost(&self, node_id: NodeId) {
        let mut nodes = self.nodes.write().await;
        if let Some(entry) = nodes.get_mut(&node_id) {
            entry.alive = false;
            entry.last_updated = zenith_core::now_epoch_millis();
            info!(%node_id, "cluster: node kayboldu");
        }
    }

    /// Node'un yük bilgisini güncelle.
    pub async fn update_load(&self, node_id: NodeId, load: NodeLoad) {
        let mut nodes = self.nodes.write().await;
        let entry = nodes
            .entry(node_id)
            .or_insert_with(|| ClusterNodeState::new(node_id));
        debug!(%node_id, cpu = load.cpu_percent, ram_mb = load.ram_used_mb, "cluster: load güncellendi");
        entry.load = load;
        entry.last_updated = zenith_core::now_epoch_millis();
    }

    /// Tüm node'ların snapshot'ını döner.
    pub async fn snapshot(&self) -> Vec<ClusterNodeState> {
        self.nodes.read().await.values().cloned().collect()
    }

    /// Sadece alive node'ları döner.
    pub async fn alive_nodes(&self) -> Vec<ClusterNodeState> {
        self.nodes
            .read()
            .await
            .values()
            .filter(|n| n.alive)
            .cloned()
            .collect()
    }

    /// Verilen gereksinimi karşılayan, müsait node'ları döner.
    /// Task scheduler için temel sorgu.
    pub async fn find_capable(&self, req: &CapabilityRequirement) -> Vec<ClusterNodeState> {
        self.nodes
            .read()
            .await
            .values()
            .filter(|n| n.satisfies(req))
            .cloned()
            .collect()
    }

    /// En az yüklü müsait node'u döner.
    pub async fn least_loaded(&self, req: &CapabilityRequirement) -> Option<NodeId> {
        let capable = self.find_capable(req).await;
        capable
            .into_iter()
            .min_by(|a, b| {
                a.load
                    .cpu_percent
                    .partial_cmp(&b.load.cpu_percent)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .map(|n| n.node_id)
    }

    /// Alive node sayısı.
    pub async fn alive_count(&self) -> usize {
        self.nodes.read().await.values().filter(|n| n.alive).count()
    }

    /// Toplam kayıtlı node sayısı (dead dahil).
    pub async fn total_count(&self) -> usize {
        self.nodes.read().await.len()
    }

    /// Alive ve total node sayısını döner — metrics için.
    pub async fn node_counts(&self) -> (usize, usize) {
        let nodes = self.nodes.read().await;
        let alive = nodes.values().filter(|n| n.alive).count();
        (alive, nodes.len())
    }

    /// Belirli süreden fazla dead olan node'ları registry'den tamamen sil.
    ///
    /// Öğrenme notu: Chaos testinde her rejoin yeni kayıt oluşturuyordu,
    /// eskiler dead olarak kalıyordu. Bu metod stale kayıtları temizler.
    /// `stale_after_ms`: bu kadar ms'den fazla dead olan node'lar silinir.
    pub async fn cleanup_stale(&self, stale_after_ms: u64) {
        let now = zenith_core::now_epoch_millis();
        let mut nodes = self.nodes.write().await;

        // 1. Sessizleşen "alive" node'ları dead işaretle — event kaybına karşı
        //    sigorta. Canlı node'lar her 5 sn'de load raporuyla last_updated'ı
        //    tazeler; stale_after_ms boyunca ses yoksa node ölmüştür.
        //    (PeerLost event'i bus taşmasında kaçabilir — buradaki süpürme
        //    registry'yi event akışından bağımsız olarak kendine getirir.)
        for (node_id, state) in nodes.iter_mut() {
            if state.alive && now.saturating_sub(state.last_updated) > stale_after_ms {
                state.alive = false;
                state.last_updated = now;
                info!(%node_id, "cluster: sessiz node dead işaretlendi (load raporu kesildi)");
            }
        }

        // 2. Uzun süredir dead olan node'ları tamamen sil.
        let before = nodes.len();
        nodes.retain(|_, state| {
            // Alive node'ları koru.
            if state.alive {
                return true;
            }
            // Dead node'u ne kadar süredir görmedik?
            let dead_for_ms = now.saturating_sub(state.last_updated);
            dead_for_ms < stale_after_ms
        });
        let removed = before - nodes.len();
        if removed > 0 {
            info!(removed, "cluster: stale dead node'lar temizlendi");
        }
    }

    /// Periyodik cleanup task'ı başlat.
    /// Her `interval` saniyede bir `cleanup_stale` çağırır.
    pub fn spawn_cleanup(
        self: &Arc<Self>,
        interval: std::time::Duration,
        stale_after_ms: u64,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) {
        let registry = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    changed = shutdown.changed() => {
                        if changed.is_ok() && *shutdown.borrow() { break; }
                    }
                    _ = tokio::time::sleep(interval) => {
                        registry.cleanup_stale(stale_after_ms).await;
                    }
                }
            }
        });
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use zenith_core::{CapabilityRequirement, NodeCapability};

    fn new_id() -> NodeId {
        NodeId::new()
    }

    #[tokio::test]
    async fn node_discovered_makes_alive() {
        let reg = ClusterRegistry::new();
        let id = new_id();
        reg.node_discovered(id, None).await;
        assert_eq!(reg.alive_count().await, 1);
    }

    #[tokio::test]
    async fn node_lost_marks_dead() {
        let reg = ClusterRegistry::new();
        let id = new_id();
        reg.node_discovered(id, None).await;
        reg.node_lost(id).await;
        assert_eq!(reg.alive_count().await, 0);
        assert_eq!(reg.total_count().await, 1);
    }

    #[tokio::test]
    async fn cleanup_marks_silent_alive_node_dead() {
        let reg = ClusterRegistry::new();
        let id = new_id();
        reg.node_discovered(id, None).await;
        assert_eq!(reg.alive_count().await, 1);

        // last_updated'ı geçmişe çek — node sessizleşti (load raporu yok).
        {
            let mut nodes = reg.nodes.write().await;
            nodes.get_mut(&id).unwrap().last_updated = zenith_core::now_epoch_millis() - 10_000;
        }

        // Eşik 5sn: sessiz node dead işaretlenmeli ama henüz silinmemeli
        // (mark anında last_updated tazelenir, silme bir sonraki periyot).
        reg.cleanup_stale(5_000).await;
        assert_eq!(reg.alive_count().await, 0);
        assert_eq!(reg.total_count().await, 1);

        // İkinci süpürmede (dead süresi eşiği aşınca) tamamen silinmeli.
        {
            let mut nodes = reg.nodes.write().await;
            nodes.get_mut(&id).unwrap().last_updated = zenith_core::now_epoch_millis() - 10_000;
        }
        reg.cleanup_stale(5_000).await;
        assert_eq!(reg.total_count().await, 0);
    }

    #[tokio::test]
    async fn cleanup_keeps_fresh_alive_node() {
        let reg = ClusterRegistry::new();
        let id = new_id();
        reg.node_discovered(id, None).await;
        reg.cleanup_stale(5_000).await;
        assert_eq!(reg.alive_count().await, 1);
        assert_eq!(reg.total_count().await, 1);
    }

    #[tokio::test]
    async fn update_load_stored() {
        let reg = ClusterRegistry::new();
        let id = new_id();
        reg.node_discovered(id, None).await;

        let load = NodeLoad {
            cpu_percent: 45.0,
            ram_used_mb: 512,
            active_tasks: 3,
            active_connections: 10,
            measured_at: 0,
            ..Default::default()
        };
        reg.update_load(id, load.clone()).await;

        let snap = reg.snapshot().await;
        assert_eq!(snap[0].load.cpu_percent, 45.0);
    }

    #[tokio::test]
    async fn find_capable_filters_by_requirement() {
        let reg = ClusterRegistry::new();

        let id1 = new_id();
        let id2 = new_id();

        let cap1 = NodeCapability {
            cpu_cores: 8,
            ram_mb: 16384,
            ..NodeCapability::minimal()
        };
        let cap2 = NodeCapability {
            cpu_cores: 2,
            ram_mb: 2048,
            ..NodeCapability::minimal()
        };

        reg.node_discovered(id1, Some(cap1)).await;
        reg.node_discovered(id2, Some(cap2)).await;

        let req = CapabilityRequirement {
            min_cpu_cores: 4,
            ..Default::default()
        };
        let capable = reg.find_capable(&req).await;

        assert_eq!(capable.len(), 1);
        assert_eq!(capable[0].node_id, id1);
    }

    #[tokio::test]
    async fn least_loaded_picks_min_cpu() {
        let reg = ClusterRegistry::new();

        let id1 = new_id();
        let id2 = new_id();

        reg.node_discovered(id1, None).await;
        reg.node_discovered(id2, None).await;

        reg.update_load(
            id1,
            NodeLoad {
                cpu_percent: 80.0,
                ..NodeLoad::zero()
            },
        )
        .await;
        reg.update_load(
            id2,
            NodeLoad {
                cpu_percent: 20.0,
                ..NodeLoad::zero()
            },
        )
        .await;

        let best = reg.least_loaded(&CapabilityRequirement::any()).await;
        assert_eq!(best, Some(id2));
    }

    #[tokio::test]
    async fn busy_node_not_available() {
        let reg = ClusterRegistry::new();
        let id = new_id();
        reg.node_discovered(id, None).await;

        reg.update_load(
            id,
            NodeLoad {
                cpu_percent: 95.0,
                ..NodeLoad::zero()
            },
        )
        .await;

        let snap = reg.snapshot().await;
        assert!(!snap[0].is_available(), "aşırı yüklü node müsait olmamalı");
    }
}
