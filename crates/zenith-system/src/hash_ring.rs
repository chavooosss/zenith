//! Consistent hashing — virtual node'lu hash ring ile veri yerleşimi.
//!
//! Her fiziksel node, ring üzerinde `vnodes` kadar sanal noktaya sahiptir.
//! Key'ler ring üzerinde saat yönünde en yakın node'a atanır.
//! Node ekleme/çıkarmada sadece komşu key'ler taşınır (minimal disruption).

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};
use zenith_core::NodeId;

/// Hash ring üzerindeki sanal node sayısı (fiziksel node başına).
const DEFAULT_VNODES: u32 = 150;

/// Consistent hash ring.
#[derive(Debug, Clone)]
pub struct HashRing {
    ring: BTreeMap<u64, NodeId>,
    vnodes: u32,
    nodes: Vec<NodeId>,
}

impl HashRing {
    /// Yeni boş hash ring oluştur.
    #[must_use]
    pub fn new() -> Self {
        Self {
            ring: BTreeMap::new(),
            vnodes: DEFAULT_VNODES,
            nodes: Vec::new(),
        }
    }

    /// Özel vnode sayısı ile oluştur.
    #[must_use]
    pub fn with_vnodes(vnodes: u32) -> Self {
        Self {
            ring: BTreeMap::new(),
            vnodes,
            nodes: Vec::new(),
        }
    }

    /// Node'u ring'e ekle (vnodes kadar sanal nokta oluşturur).
    pub fn add_node(&mut self, node_id: NodeId) {
        if self.nodes.contains(&node_id) {
            return;
        }
        for i in 0..self.vnodes {
            let hash = Self::hash_vnode(&node_id, i);
            self.ring.insert(hash, node_id);
        }
        self.nodes.push(node_id);
    }

    /// Node'u ring'den çıkar.
    pub fn remove_node(&mut self, node_id: NodeId) {
        for i in 0..self.vnodes {
            let hash = Self::hash_vnode(&node_id, i);
            self.ring.remove(&hash);
        }
        self.nodes.retain(|&n| n != node_id);
    }

    /// Key için sorumlu node'u bul (saat yönünde en yakın).
    #[must_use]
    pub fn lookup(&self, key: &str) -> Option<NodeId> {
        if self.ring.is_empty() {
            return None;
        }
        let hash = Self::hash_key(key);
        // Saat yönünde ilk node'u bul.
        self.ring
            .range(hash..)
            .next()
            .or_else(|| self.ring.iter().next()) // Wrap-around.
            .map(|(_, &node_id)| node_id)
    }

    /// Key için N tane sorumlu node bul (replication factor).
    /// Farklı fiziksel node'lar döner (aynı node'un vnode'larını atlar).
    #[must_use]
    pub fn lookup_n(&self, key: &str, n: usize) -> Vec<NodeId> {
        if self.ring.is_empty() || n == 0 {
            return Vec::new();
        }
        let hash = Self::hash_key(key);
        let mut result = Vec::with_capacity(n.min(self.nodes.len()));
        let mut seen = std::collections::HashSet::new();

        // Saat yönünde dolaş, farklı fiziksel node'ları topla.
        let iter = self.ring.range(hash..).chain(self.ring.iter());
        for (_, &node_id) in iter {
            if seen.insert(node_id) {
                result.push(node_id);
                if result.len() >= n || result.len() >= self.nodes.len() {
                    break;
                }
            }
        }
        result
    }

    /// Ring'deki toplam fiziksel node sayısı.
    #[must_use]
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// Ring'deki tüm fiziksel node'lar.
    #[must_use]
    pub fn nodes(&self) -> &[NodeId] {
        &self.nodes
    }

    /// Ring boş mu?
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Key'in hash'ini hesapla.
    fn hash_key(key: &str) -> u64 {
        let mut hasher = Sha256::new();
        hasher.update(key.as_bytes());
        let result = hasher.finalize();
        u64::from_be_bytes(result[..8].try_into().unwrap())
    }

    /// Virtual node hash'i — node_id + vnode index.
    fn hash_vnode(node_id: &NodeId, vnode: u32) -> u64 {
        let mut hasher = Sha256::new();
        hasher.update(node_id.to_string().as_bytes());
        hasher.update(b":");
        hasher.update(vnode.to_be_bytes());
        let result = hasher.finalize();
        u64::from_be_bytes(result[..8].try_into().unwrap())
    }
}

impl Default for HashRing {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_nodes(n: usize) -> Vec<NodeId> {
        (0..n).map(|_| NodeId::new()).collect()
    }

    #[test]
    fn empty_ring_returns_none() {
        let ring = HashRing::new();
        assert!(ring.lookup("any-key").is_none());
    }

    #[test]
    fn single_node_owns_all_keys() {
        let mut ring = HashRing::new();
        let node = NodeId::new();
        ring.add_node(node);

        assert_eq!(ring.lookup("key1"), Some(node));
        assert_eq!(ring.lookup("key2"), Some(node));
        assert_eq!(ring.lookup("any"), Some(node));
    }

    #[test]
    fn keys_distribute_across_nodes() {
        let mut ring = HashRing::new();
        let nodes = make_nodes(3);
        for &n in &nodes {
            ring.add_node(n);
        }

        // 1000 key dağıtımı — her node en az 100 key almalı.
        let mut counts = std::collections::HashMap::new();
        for i in 0..1000 {
            let key = format!("key-{i}");
            let owner = ring.lookup(&key).unwrap();
            *counts.entry(owner).or_insert(0) += 1;
        }

        assert_eq!(counts.len(), 3, "tüm node'lar key almalı");
        for count in counts.values() {
            assert!(*count > 100, "dağılım dengesiz: {counts:?}");
        }
    }

    #[test]
    fn add_node_minimal_disruption() {
        let mut ring = HashRing::new();
        let nodes = make_nodes(3);
        for &n in &nodes {
            ring.add_node(n);
        }

        // İlk dağılımı kaydet.
        let mut before = Vec::new();
        for i in 0..1000 {
            before.push(ring.lookup(&format!("key-{i}")).unwrap());
        }

        // 4. node ekle.
        let new_node = NodeId::new();
        ring.add_node(new_node);

        // Kaç key yer değiştirdi?
        let mut moved = 0;
        for (i, &owner) in before.iter().enumerate() {
            let after = ring.lookup(&format!("key-{i}")).unwrap();
            if after != owner {
                moved += 1;
            }
        }

        // İdeal: 1000/4 = 250 key taşınır. Tolerans: %40'tan az taşınmalı.
        assert!(
            moved < 400,
            "çok fazla key taşındı: {moved}/1000 (expected ~250)"
        );
    }

    #[test]
    fn remove_node_works() {
        let mut ring = HashRing::new();
        let nodes = make_nodes(3);
        for &n in &nodes {
            ring.add_node(n);
        }

        ring.remove_node(nodes[1]);
        assert_eq!(ring.node_count(), 2);

        // Silinen node'a artık key atanmamalı.
        for i in 0..100 {
            let owner = ring.lookup(&format!("key-{i}")).unwrap();
            assert_ne!(owner, nodes[1]);
        }
    }

    #[test]
    fn lookup_n_returns_distinct_nodes() {
        let mut ring = HashRing::new();
        let nodes = make_nodes(5);
        for &n in &nodes {
            ring.add_node(n);
        }

        let replicas = ring.lookup_n("my-chunk", 3);
        assert_eq!(replicas.len(), 3);

        // Hepsi farklı olmalı.
        let unique: std::collections::HashSet<_> = replicas.iter().collect();
        assert_eq!(unique.len(), 3);
    }

    #[test]
    fn lookup_n_caps_at_node_count() {
        let mut ring = HashRing::new();
        let nodes = make_nodes(2);
        for &n in &nodes {
            ring.add_node(n);
        }

        let replicas = ring.lookup_n("key", 5);
        assert_eq!(replicas.len(), 2); // 5 istendi ama sadece 2 node var.
    }

    #[test]
    fn duplicate_add_is_idempotent() {
        let mut ring = HashRing::new();
        let node = NodeId::new();
        ring.add_node(node);
        ring.add_node(node);
        assert_eq!(ring.node_count(), 1);
    }
}
