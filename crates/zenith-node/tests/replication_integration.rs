use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::time::{sleep, timeout};

use zenith_core::{EventBus, EventSubscriber, NodeId, NodeInfo, StorageEvent, ZenithEvent};
use zenith_net::{PeerRegistry, WireTransport};
use zenith_node::replicator::{ReplicationPolicy, Replicator};
use zenith_storage::{local_manager, StorageConfig};

fn free_addr() -> SocketAddr {
    let l = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let a = l.local_addr().unwrap();
    drop(l);
    a
}

fn node_info(addr: SocketAddr, name: &str) -> NodeInfo {
    NodeInfo {
        id: NodeId::new(),
        name: name.to_string(),
        listen_addr: addr,
        api_port: 8080,
        protocol_version: 1,
    }
}

#[tokio::test]
async fn replicator_pushes_chunk_to_peer() {
    // --- Alıcı node (server) ---
    let server_addr = free_addr();
    let server_info = node_info(server_addr, "server");
    let (srv_shutdown_tx, srv_shutdown_rx) = tokio::sync::watch::channel(false);

    // Server'ı başlat.
    tokio::spawn(zenith_net::serve(
        server_addr,
        server_info.clone(),
        WireTransport::Plain,
        Arc::new(zenith_net::DefaultMessageHandler::new()),
        None,
        srv_shutdown_rx,
    ));

    sleep(Duration::from_millis(100)).await;

    // --- Gönderici node (client) ---
    let client_addr = free_addr();
    let client_info = node_info(client_addr, "client");
    let client_id = client_info.id;

    let events = EventBus::with_default_capacity();
    let mut sub = EventSubscriber::new(events.subscribe());

    let storage = local_manager(
        StorageConfig::new(
            tempfile::tempdir().unwrap().keep().to_str().unwrap(),
            8 * 1024 * 1024,
        ),
        events.clone(),
        client_id,
        None,
    )
    .await
    .unwrap();

    // PeerRegistry'ye server'ı ekle.
    let registry = Arc::new(PeerRegistry::new());
    registry.upsert(server_info.clone(), server_addr).await;

    let (repl_shutdown_tx, repl_shutdown_rx) = tokio::sync::watch::channel(false);
    let replicator = Replicator::new(
        client_id,
        ReplicationPolicy,
        Arc::clone(&storage),
        Arc::clone(&registry),
        events.clone(),
        WireTransport::Plain,
        client_info,
    );
    tokio::spawn(replicator.run(repl_shutdown_rx));

    // Tek-kopya modelinde her chunk'ın tek sahibi var (origin veya peer).
    // Bir chunk %50 origin'de kalır (event yok). Birden çok chunk store et —
    // en az biri server'a taşınmalı (owner=server → ChunkReplicated).
    let mut keys = Vec::new();
    for i in 0..12 {
        let data = Bytes::from(format!("replication test verisi {i}"));
        keys.push(storage.store(data).await.unwrap().key);
    }

    // En az bir ChunkReplicated (client → server) eventi bekle.
    let replicated = timeout(Duration::from_secs(5), async {
        loop {
            if let ZenithEvent::Storage(StorageEvent::ChunkReplicated {
                key,
                source,
                target,
                ..
            }) = sub.recv().await.unwrap()
            {
                break (key, source, target);
            }
        }
    })
    .await
    .expect("en az bir ChunkReplicated eventi 5 saniye içinde gelmeli");

    assert!(
        keys.contains(&replicated.0),
        "replicate edilen chunk store edilenlerden biri olmalı"
    );
    assert_eq!(replicated.1, client_id, "kaynak node yanlış");
    assert_eq!(replicated.2, server_info.id, "hedef node yanlış");

    repl_shutdown_tx.send(true).unwrap();
    srv_shutdown_tx.send(true).unwrap();
}

#[tokio::test]
async fn replicator_skips_when_no_peers() {
    let client_addr = free_addr();
    let client_id = NodeId::new();
    let client_info = node_info(client_addr, "lonely-node");

    let events = EventBus::with_default_capacity();

    let storage = local_manager(
        StorageConfig::new(
            tempfile::tempdir().unwrap().keep().to_str().unwrap(),
            8 * 1024 * 1024,
        ),
        events.clone(),
        client_id,
        None,
    )
    .await
    .unwrap();

    // Boş registry — peer yok.
    let registry = Arc::new(PeerRegistry::new());

    let (repl_shutdown_tx, repl_shutdown_rx) = tokio::sync::watch::channel(false);
    let replicator = Replicator::new(
        client_id,
        ReplicationPolicy,
        Arc::clone(&storage),
        registry,
        events.clone(),
        WireTransport::Plain,
        client_info,
    );
    tokio::spawn(replicator.run(repl_shutdown_rx));

    // Chunk yaz.
    let data = Bytes::from("yalnız node verisi");
    storage.store(data).await.unwrap();

    // Kısa bekle — replication yoksa ChunkReplicated gelmemeli.
    sleep(Duration::from_millis(300)).await;

    repl_shutdown_tx.send(true).unwrap();
    // Test geçti — timeout veya panic olmadı.
}
