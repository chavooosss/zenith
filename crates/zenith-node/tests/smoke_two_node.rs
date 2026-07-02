//! End-to-end smoke test: iki node başlatılır, discovery → Raft election
//! → chunk replication zinciri doğrulanır.
//!
//! Orchestrator'dan farklı olarak NetworkConfig alanlarını doğrudan ayarlar
//! (pub fields) — bu sayede broadcast yerine unicast discovery kullanılır
//! ve test ortamında port çakışması olmaz.

use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{mpsc, watch};
use tokio::time::{sleep, timeout};

use zenith_consensus::{ConsensusEvent, RaftMessage, RaftNode, Role};
use zenith_core::{
    EventBus, EventSubscriber, NodeEvent, NodeId, NodeInfo, StorageEvent, ZenithEvent,
};
use zenith_net::{NetworkConfig, NetworkService, WireTransport};
use zenith_node::consensus_transport::{run_raft_sender, RaftMessageHandler};
use zenith_node::replicator::{ReplicationPolicy, Replicator};
use zenith_storage::{local_manager, StorageConfig};

// ---------------------------------------------------------------------------
// Yardımcılar
// ---------------------------------------------------------------------------

/// İşletim sisteminden kullanılabilir bir TCP portu alır.
fn free_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn node_info(id: NodeId, comm_port: u16, api_port: u16) -> NodeInfo {
    NodeInfo {
        id,
        name: format!("node-{}", &id.to_string()[..8]).parse().unwrap(),
        listen_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), comm_port),
        api_port,
        protocol_version: 1,
    }
}

// ---------------------------------------------------------------------------
// Test
// ---------------------------------------------------------------------------

/// İki node'un birbirini discovery ile bulması, Raft leader seçimi yapması
/// ve chunk replication'ı tamamlaması beklenir.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_node_discovery_raft_and_replication() {
    // --- Port tahsisi ---
    let comm_a = free_port();
    let comm_b = free_port();
    let api_a = free_port();
    let api_b = free_port();
    let disc_a = free_port();
    let disc_b = free_port();

    let id_a = NodeId::new();
    let id_b = NodeId::new();

    let info_a = node_info(id_a, comm_a, api_a);
    let info_b = node_info(id_b, comm_b, api_b);

    // --- EventBus ---
    let events_a = EventBus::with_default_capacity();
    let events_b = EventBus::with_default_capacity();

    let mut sub_a = EventSubscriber::new(events_a.subscribe());
    let mut sub_b = EventSubscriber::new(events_b.subscribe());

    // --- Storage (geçici dizin) ---
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();

    let storage_a = local_manager(
        StorageConfig::new(dir_a.path().to_str().unwrap(), 8 * 1024 * 1024),
        events_a.clone(),
        id_a,
        None,
    )
    .await
    .unwrap();

    let storage_b = local_manager(
        StorageConfig::new(dir_b.path().to_str().unwrap(), 8 * 1024 * 1024),
        events_b.clone(),
        id_b,
        None,
    )
    .await
    .unwrap();

    // --- Raft kurulumu (node A) ---
    let (msg_tx_a, msg_rx_a) = mpsc::channel::<(NodeId, RaftMessage)>(256);
    let (evt_tx_a, _evt_rx_a) = mpsc::channel::<ConsensusEvent>(64);
    let (raft_a, handle_a, cmd_rx_a) = RaftNode::new(id_a, vec![], msg_tx_a, evt_tx_a);

    // --- Raft kurulumu (node B) ---
    let (msg_tx_b, msg_rx_b) = mpsc::channel::<(NodeId, RaftMessage)>(256);
    let (evt_tx_b, _evt_rx_b) = mpsc::channel::<ConsensusEvent>(64);
    let (raft_b, handle_b, cmd_rx_b) = RaftNode::new(id_b, vec![], msg_tx_b, evt_tx_b);

    // --- Shutdown kanalları ---
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // --- NetworkConfig (A): disc_a → disc_b unicast ---
    let mut net_cfg_a = NetworkConfig::new(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), comm_a),
        disc_a, // NetworkConfig::new bunu broadcast portuna dönüştürür; aşağıda override edilir
        info_a.clone(),
        events_a.clone(),
        None,
        None,
    );
    net_cfg_a.discovery_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), disc_a);
    net_cfg_a.discovery_broadcast = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), disc_b);
    net_cfg_a.announce_interval = Duration::from_millis(100);
    net_cfg_a.message_handler =
        Some(Arc::new(RaftMessageHandler::new(handle_a.clone()))
            as Arc<dyn zenith_net::MessageHandler>);

    // --- NetworkConfig (B): disc_b → disc_a unicast ---
    let mut net_cfg_b = NetworkConfig::new(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), comm_b),
        disc_b,
        info_b.clone(),
        events_b.clone(),
        None,
        None,
    );
    net_cfg_b.discovery_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), disc_b);
    net_cfg_b.discovery_broadcast = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), disc_a);
    net_cfg_b.announce_interval = Duration::from_millis(100);
    net_cfg_b.message_handler =
        Some(Arc::new(RaftMessageHandler::new(handle_b.clone()))
            as Arc<dyn zenith_net::MessageHandler>);

    // --- NetworkService başlat ---
    let net_a = NetworkService::new(net_cfg_a).spawn();
    let net_b = NetworkService::new(net_cfg_b).spawn();

    let peers_a = net_a.service().peers();
    let peers_b = net_b.service().peers();

    // --- Raft sender'lar ---
    let peer_conns_a = zenith_net::PeerConnManager::new(info_a.clone(), WireTransport::Plain, None);
    tokio::spawn(run_raft_sender(
        id_a,
        msg_rx_a,
        Arc::clone(&peers_a),
        info_a.clone(),
        WireTransport::Plain,
        Arc::clone(&peer_conns_a),
        shutdown_rx.clone(),
    ));
    let peer_conns_b = zenith_net::PeerConnManager::new(info_b.clone(), WireTransport::Plain, None);
    tokio::spawn(run_raft_sender(
        id_b,
        msg_rx_b,
        Arc::clone(&peers_b),
        info_b.clone(),
        WireTransport::Plain,
        Arc::clone(&peer_conns_b),
        shutdown_rx.clone(),
    ));

    // --- Raft döngüleri ---
    tokio::spawn(raft_a.run(cmd_rx_a, shutdown_rx.clone()));
    tokio::spawn(raft_b.run(cmd_rx_b, shutdown_rx.clone()));

    // --- Peer watcher: discovery olayı → Raft peer güncellemesi ---
    {
        let h = handle_a.clone();
        let mut rx = events_a.subscribe();
        let mut sd = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut known: Vec<NodeId> = vec![];
            loop {
                tokio::select! {
                    biased;
                    c = sd.changed() => { if c.is_ok() && *sd.borrow() { break; } }
                    ev = rx.recv() => match ev {
                        Ok(ZenithEvent::Node(NodeEvent::PeerDiscovered { peer, .. })) => {
                            known.push(peer.node_id);
                            let _ = h.update_peers(known.clone()).await;
                        }
                        Ok(ZenithEvent::Node(NodeEvent::PeerLost { node_id, .. })) => {
                            known.retain(|id| *id != node_id);
                            let _ = h.update_peers(known.clone()).await;
                        }
                        Ok(_) | Err(_) => {}
                    }
                }
            }
        });
    }
    {
        let h = handle_b.clone();
        let mut rx = events_b.subscribe();
        let mut sd = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut known: Vec<NodeId> = vec![];
            loop {
                tokio::select! {
                    biased;
                    c = sd.changed() => { if c.is_ok() && *sd.borrow() { break; } }
                    ev = rx.recv() => match ev {
                        Ok(ZenithEvent::Node(NodeEvent::PeerDiscovered { peer, .. })) => {
                            known.push(peer.node_id);
                            let _ = h.update_peers(known.clone()).await;
                        }
                        Ok(ZenithEvent::Node(NodeEvent::PeerLost { node_id, .. })) => {
                            known.retain(|id| *id != node_id);
                            let _ = h.update_peers(known.clone()).await;
                        }
                        Ok(_) | Err(_) => {}
                    }
                }
            }
        });
    }

    // --- Replicator'lar ---
    let (repl_sd_tx, repl_sd_rx) = watch::channel(false);
    tokio::spawn(
        Replicator::new(
            id_a,
            ReplicationPolicy::default(),
            Arc::clone(&storage_a),
            Arc::clone(&peers_a),
            events_a.clone(),
            WireTransport::Plain,
            info_a.clone(),
        )
        .run(repl_sd_rx.clone()),
    );
    tokio::spawn(
        Replicator::new(
            id_b,
            ReplicationPolicy::default(),
            Arc::clone(&storage_b),
            Arc::clone(&peers_b),
            events_b.clone(),
            WireTransport::Plain,
            info_b.clone(),
        )
        .run(repl_sd_rx),
    );

    // ==========================================================
    // Doğrulama 1: Her iki node da birbirini keşfetmeli
    // ==========================================================
    let peer_a_sees_b = timeout(Duration::from_secs(5), async {
        loop {
            match sub_a.recv().await.unwrap() {
                ZenithEvent::Node(NodeEvent::PeerDiscovered { peer, .. })
                    if peer.node_id == id_b =>
                {
                    break peer;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("Node A, Node B'yi 5 saniye içinde keşfetmeli");

    assert_eq!(
        peer_a_sees_b.addr,
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), comm_b),
        "Node A yanlış adreste B'yi gördü"
    );

    let peer_b_sees_a = timeout(Duration::from_secs(5), async {
        loop {
            match sub_b.recv().await.unwrap() {
                ZenithEvent::Node(NodeEvent::PeerDiscovered { peer, .. })
                    if peer.node_id == id_a =>
                {
                    break peer;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("Node B, Node A'yı 5 saniye içinde keşfetmeli");

    assert_eq!(
        peer_b_sees_a.addr,
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), comm_a),
        "Node B yanlış adreste A'yı gördü"
    );

    // ==========================================================
    // Doğrulama 2: Raft leader seçimi tamamlanmalı
    // ==========================================================
    // Election timeout 150-300 ms, biz 2 saniye bekliyoruz.
    let leader_elected = timeout(Duration::from_secs(2), async {
        loop {
            let role_a = handle_a.role().await;
            let role_b = handle_b.role().await;
            let leader_count = [&role_a, &role_b]
                .iter()
                .filter(|r| ***r == Role::Leader)
                .count();
            if leader_count == 1 {
                break (role_a, role_b);
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("Raft: 2 saniye içinde tam olarak 1 leader seçilmeli");

    let (role_a, role_b) = leader_elected;
    assert!(
        role_a == Role::Leader || role_b == Role::Leader,
        "Leader yok: A={role_a:?}, B={role_b:?}"
    );
    assert!(
        !(role_a == Role::Leader && role_b == Role::Leader),
        "İki leader olamaz: A={role_a:?}, B={role_b:?}"
    );

    // ==========================================================
    // Doğrulama 3: Chunk replication çalışmalı
    // ==========================================================
    // Tek-kopya modelinde her chunk'ın tek sahibi var (A veya B). Bir chunk
    // %50 A'da kalır (event yok). Birden çok chunk store et — en az biri B'ye
    // taşınmalı (owner=B → ChunkReplicated).
    let mut keys = Vec::new();
    for i in 0..12 {
        let data = Bytes::from(format!("zenith smoke test verisi {i}"));
        keys.push(storage_a.store(data).await.unwrap().key);
    }

    let replicated = timeout(Duration::from_secs(5), async {
        loop {
            if let ZenithEvent::Storage(StorageEvent::ChunkReplicated { key, target, .. }) =
                sub_a.recv().await.unwrap()
            {
                break (key, target);
            }
        }
    })
    .await
    .expect("en az bir chunk 5 saniye içinde replicate edilmeli");

    assert!(
        keys.contains(&replicated.0),
        "replicate edilen chunk store edilenlerden biri olmalı"
    );
    assert_eq!(replicated.1, id_b, "Replication hedefi node B olmalı");

    // ==========================================================
    // Temizlik
    // ==========================================================
    let _ = shutdown_tx.send(true);
    let _ = repl_sd_tx.send(true);
    net_a.stop();
    net_b.stop();
}
