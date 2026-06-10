use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::watch;
use tokio::time::sleep;

use zenith_core::{ChunkKey, NodeId, NodeInfo};
use zenith_net::{push_chunk, serve, DefaultMessageHandler, WireMessage, WireTransport};

fn free_addr() -> SocketAddr {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr
}

fn node_info(addr: SocketAddr, name: &str) -> NodeInfo {
    NodeInfo {
        id: NodeId::new(),
        name: name.parse().unwrap(),
        listen_addr: addr,
        api_port: 8080,
        protocol_version: 1,
    }
}

#[tokio::test]
async fn push_chunk_succeeds_over_real_tcp() {
    let addr = free_addr();
    let server_info = node_info(addr, "server");
    let (tx, rx) = watch::channel(false);

    let server = tokio::spawn(async move {
        serve(
            addr,
            server_info,
            WireTransport::Plain,
            Arc::new(DefaultMessageHandler::new()),
            None,
            rx,
        )
        .await
    });

    sleep(Duration::from_millis(100)).await;

    let client_info = node_info(free_addr(), "client");
    let key = ChunkKey::new();
    let data = Bytes::from("merhaba zenith chunk transfer");

    let result = push_chunk(addr, key, data, client_info, &WireTransport::Plain).await;
    assert!(result.is_ok(), "chunk push başarısız: {result:?}");

    tx.send(true).unwrap();
    assert!(server.await.unwrap().is_ok());
}

#[tokio::test]
async fn push_chunk_large_data_succeeds() {
    let addr = free_addr();
    let server_info = node_info(addr, "server");
    let (tx, rx) = watch::channel(false);

    let server = tokio::spawn(async move {
        serve(
            addr,
            server_info,
            WireTransport::Plain,
            Arc::new(DefaultMessageHandler::new()),
            None,
            rx,
        )
        .await
    });

    sleep(Duration::from_millis(100)).await;

    let client_info = node_info(free_addr(), "client");
    let key = ChunkKey::new();
    // 1MB veri
    let data = Bytes::from(vec![0u8; 1024 * 1024]);

    let result = push_chunk(addr, key, data, client_info, &WireTransport::Plain).await;
    assert!(result.is_ok(), "büyük chunk push başarısız: {result:?}");

    tx.send(true).unwrap();
    assert!(server.await.unwrap().is_ok());
}

#[tokio::test]
async fn chunk_push_roundtrip_message() {
    let key = ChunkKey::new();
    let data = Bytes::from("test data");
    let msg = WireMessage::chunk_push(key, data.clone());

    match msg {
        WireMessage::ChunkPush {
            key: k,
            size,
            data: d,
        } => {
            assert_eq!(k, key);
            assert_eq!(size, data.len() as u64);
            assert_eq!(d, data.as_ref());
        }
        other => panic!("beklenmedik mesaj: {other:?}"),
    }
}
