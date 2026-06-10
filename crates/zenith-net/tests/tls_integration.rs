use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::sleep;

use zenith_core::{NodeId, NodeInfo};
use zenith_net::{connect_handshake, ping, serve, DefaultMessageHandler, WireTransport};

use zenith_security::{try_build, SecurityContext, TlsConfig, TlsMode};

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

fn dev_tls() -> Arc<SecurityContext> {
    let cfg = TlsConfig {
        mode: TlsMode::Dev,
        server_name: "zenith.local".into(),
    };

    Arc::new(
        try_build(cfg)
            .expect("failed to build dev tls")
            .expect("tls should be enabled"),
    )
}

#[tokio::test]
async fn tls_nodes_can_handshake_and_ping() {
    let addr_a = free_addr();
    let addr_b = free_addr();

    let node_a = node_info(addr_a, "tls-a");
    let node_b = node_info(addr_b, "tls-b");

    let tls_a = dev_tls();
    let tls_b = dev_tls();

    let (tx_a, rx_a) = watch::channel(false);
    let (tx_b, rx_b) = watch::channel(false);

    let server_a = tokio::spawn({
        let node = node_a.clone();
        let tls = tls_a.clone();

        async move {
            serve(
                addr_a,
                node,
                WireTransport::Tls(tls),
                Arc::new(DefaultMessageHandler::new()),
                None,
                rx_a,
            )
            .await
        }
    });

    let server_b = tokio::spawn({
        let node = node_b.clone();
        let tls = tls_b.clone();

        async move {
            serve(
                addr_b,
                node,
                WireTransport::Tls(tls),
                Arc::new(DefaultMessageHandler::new()),
                None,
                rx_b,
            )
            .await
        }
    });

    sleep(Duration::from_millis(200)).await;

    // TLS handshake A -> B
    connect_handshake(addr_b, node_a.clone(), &WireTransport::Tls(tls_a.clone()))
        .await
        .unwrap();

    // TLS handshake B -> A
    connect_handshake(addr_a, node_b.clone(), &WireTransport::Tls(tls_b.clone()))
        .await
        .unwrap();

    // TLS ping A -> B
    ping(addr_b, node_a.id, &WireTransport::Tls(tls_a.clone()))
        .await
        .unwrap();

    // TLS ping B -> A
    ping(addr_a, node_b.id, &WireTransport::Tls(tls_b.clone()))
        .await
        .unwrap();

    tx_a.send(true).unwrap();
    tx_b.send(true).unwrap();

    assert!(server_a.await.unwrap().is_ok());
    assert!(server_b.await.unwrap().is_ok());
}
