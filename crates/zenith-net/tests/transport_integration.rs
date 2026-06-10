use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::sleep;

use zenith_core::{NodeId, NodeInfo};
use zenith_net::{
    connect_handshake, ping, read_frame, serve, write_frame, DefaultMessageHandler, WireMessage,
    WireTransport,
};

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
async fn handshake_succeeds_over_real_tcp() {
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

    let result = connect_handshake(addr, client_info, &WireTransport::Plain).await;

    assert!(result.is_ok());

    tx.send(true).unwrap();

    let server_result = server.await.unwrap();
    assert!(server_result.is_ok());
}

#[tokio::test]
async fn ping_receives_pong_over_real_tcp() {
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

    let result = ping(addr, NodeId::new(), &WireTransport::Plain).await;

    assert!(result.is_ok());

    tx.send(true).unwrap();

    let server_result = server.await.unwrap();
    assert!(server_result.is_ok());
}

#[tokio::test]
async fn handshake_inside_message_loop_is_protocol_error() {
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

    let mut stream = TcpStream::connect(addr).await.unwrap();

    let client_info = node_info(free_addr(), "client");

    // Initial valid handshake
    write_frame(
        &mut stream,
        &WireMessage::Handshake {
            info: client_info.clone(),
        },
    )
    .await
    .unwrap();

    let response: WireMessage = read_frame(&mut stream).await.unwrap();

    match response {
        WireMessage::Handshake { .. } => {}

        other => panic!("expected handshake response, got {other:?}"),
    }

    // Illegal second handshake inside message loop
    write_frame(&mut stream, &WireMessage::Handshake { info: client_info })
        .await
        .unwrap();

    let result = read_frame::<_, WireMessage>(&mut stream).await;

    assert!(result.is_err());

    tx.send(true).unwrap();

    let server_result = server.await.unwrap();
    assert!(server_result.is_ok());
}
