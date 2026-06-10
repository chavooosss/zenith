use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::sleep;

use zenith_core::{NodeId, NodeInfo};
use zenith_net::{connect_handshake, ping, serve, DefaultMessageHandler, WireTransport};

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
async fn two_nodes_can_handshake_and_ping() {
    let addr_a = free_addr();
    let addr_b = free_addr();

    let node_a = node_info(addr_a, "node-a");
    let node_b = node_info(addr_b, "node-b");

    let (tx_a, rx_a) = watch::channel(false);
    let (tx_b, rx_b) = watch::channel(false);

    let server_a = tokio::spawn({
        let node = node_a.clone();

        async move {
            serve(
                addr_a,
                node,
                WireTransport::Plain,
                Arc::new(DefaultMessageHandler::new()),
                None,
                rx_a,
            )
            .await
        }
    });

    let server_b = tokio::spawn({
        let node = node_b.clone();

        async move {
            serve(
                addr_b,
                node,
                WireTransport::Plain,
                Arc::new(DefaultMessageHandler::new()),
                None,
                rx_b,
            )
            .await
        }
    });

    sleep(Duration::from_millis(100)).await;

    // A -> B handshake
    connect_handshake(addr_b, node_a.clone(), &WireTransport::Plain)
        .await
        .unwrap();

    // B -> A handshake
    connect_handshake(addr_a, node_b.clone(), &WireTransport::Plain)
        .await
        .unwrap();

    // A pings B
    ping(addr_b, node_a.id, &WireTransport::Plain)
        .await
        .unwrap();

    // B pings A
    ping(addr_a, node_b.id, &WireTransport::Plain)
        .await
        .unwrap();

    tx_a.send(true).unwrap();
    tx_b.send(true).unwrap();

    assert!(server_a.await.unwrap().is_ok());
    assert!(server_b.await.unwrap().is_ok());
}
