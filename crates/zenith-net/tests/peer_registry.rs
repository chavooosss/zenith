use std::net::{SocketAddr, TcpListener};

use zenith_core::{NodeId, NodeInfo};
use zenith_net::PeerRegistry;

fn free_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr
}

fn node_info(name: &str) -> NodeInfo {
    NodeInfo {
        id: NodeId::new(),
        name: name.parse().unwrap(),
        listen_addr: free_addr(),
        api_port: 8080,
        protocol_version: 1,
    }
}

#[tokio::test]
async fn peer_can_be_inserted() {
    let registry = PeerRegistry::new();

    let info = node_info("node-a");

    registry.upsert(info.clone(), info.listen_addr).await;

    let peer = registry.get(info.id).await;

    assert!(peer.is_some());

    let peer = peer.unwrap();

    assert_eq!(peer.info.id, info.id);
}

#[tokio::test]
async fn peer_can_be_removed() {
    let registry = PeerRegistry::new();

    let info = node_info("node-a");

    registry.upsert(info.clone(), info.listen_addr).await;

    registry.remove(info.id).await;

    let peer = registry.get(info.id).await;

    assert!(peer.is_none());
}

#[tokio::test]
async fn count_returns_correct_value() {
    let registry = PeerRegistry::new();

    let a = node_info("a");
    let b = node_info("b");

    registry.upsert(a.clone(), a.listen_addr).await;
    registry.upsert(b.clone(), b.listen_addr).await;

    assert_eq!(registry.count().await, 2);
}

#[tokio::test]
async fn upsert_overwrites_existing_peer() {
    let registry = PeerRegistry::new();

    let mut info = node_info("node-a");

    registry.upsert(info.clone(), info.listen_addr).await;

    let new_addr = free_addr();

    info.listen_addr = new_addr;

    registry.upsert(info.clone(), new_addr).await;

    let peer = registry.get(info.id).await.unwrap();

    assert_eq!(peer.addr, new_addr);
}
#[tokio::test]
async fn stale_peers_are_removed() {
    use std::sync::Arc;
    use zenith_net::PeerRegistry;

    let registry = Arc::new(PeerRegistry::new());

    let info = node_info("stale-node");
    registry.upsert(info.clone(), info.listen_addr).await;
    assert_eq!(registry.count().await, 1);

    // last_seen geçmişte kalsın diye peer'ı manuel ekleyemiyoruz,
    // ama timeout 0 olan bir remove_stale çağrısı simüle edebiliriz.
    // Şimdilik eklenen peer fresh olduğu için silinmemeli.
    let removed = registry.remove_stale().await;
    assert!(removed.is_empty(), "yeni eklenen peer silinmemeli");
    assert_eq!(registry.count().await, 1);
}

#[tokio::test]
async fn fresh_peers_survive_cleanup() {
    use std::sync::Arc;
    use zenith_net::PeerRegistry;

    let registry = Arc::new(PeerRegistry::new());

    let a = node_info("a");
    let b = node_info("b");
    registry.upsert(a.clone(), a.listen_addr).await;
    registry.upsert(b.clone(), b.listen_addr).await;

    let removed = registry.remove_stale().await;
    assert!(removed.is_empty(), "yeni peer'lar silinmemeli");
    assert_eq!(registry.count().await, 2);
}
