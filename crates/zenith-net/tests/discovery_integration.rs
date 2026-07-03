use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::timeout;

use zenith_core::{EventBus, EventSubscriber, NodeEvent, NodeId, PeerAddress, ZenithEvent};

use zenith_net::{run_discovery, DiscoveryAnnounce, DiscoveryConfig};

fn free_addr() -> SocketAddr {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr
}

fn make_announce(node_id: NodeId, comm_addr: SocketAddr, name: &str) -> DiscoveryAnnounce {
    DiscoveryAnnounce {
        node_id,
        name: name.parse().unwrap(),
        protocol_version: 1,
        comm_addr,
        api_port: 8080,
        use_tls: false,
        capability: None,
    }
}

#[tokio::test]
async fn nodes_discover_each_other() {
    let discovery_a = free_addr();
    let discovery_b = free_addr();

    let comm_a = free_addr();
    let comm_b = free_addr();

    let node_a = NodeId::new();
    let node_b = NodeId::new();

    let bus_a = EventBus::with_default_capacity();
    let bus_b = EventBus::with_default_capacity();

    let mut sub_a = EventSubscriber::new(bus_a.subscribe());
    let mut sub_b = EventSubscriber::new(bus_b.subscribe());

    let config_a = DiscoveryConfig {
        bind_addr: discovery_a,
        broadcast_addr: discovery_b,
        announce: make_announce(node_a, comm_a, "node-a"),
        announce_interval: Duration::from_millis(100),
        grid_secret: None,
    };

    let config_b = DiscoveryConfig {
        bind_addr: discovery_b,
        broadcast_addr: discovery_a,
        announce: make_announce(node_b, comm_b, "node-b"),
        announce_interval: Duration::from_millis(100),
        grid_secret: None,
    };

    let (tx_a, rx_a) = watch::channel(false);
    let (tx_b, rx_b) = watch::channel(false);

    let task_a =
        tokio::spawn(async move { run_discovery(config_a, bus_a, node_a, None, None, rx_a).await });

    let task_b =
        tokio::spawn(async move { run_discovery(config_b, bus_b, node_b, None, None, rx_b).await });

    let discovered_a = timeout(Duration::from_secs(5), async {
        loop {
            match sub_a.recv().await.unwrap() {
                ZenithEvent::Node(NodeEvent::PeerDiscovered { peer, .. }) => {
                    break peer;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("node A did not discover node B");

    let discovered_b = timeout(Duration::from_secs(5), async {
        loop {
            match sub_b.recv().await.unwrap() {
                ZenithEvent::Node(NodeEvent::PeerDiscovered { peer, .. }) => {
                    break peer;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("node B did not discover node A");

    assert_eq!(
        discovered_a,
        PeerAddress {
            node_id: node_b,
            addr: comm_b,
        }
    );

    assert_eq!(
        discovered_b,
        PeerAddress {
            node_id: node_a,
            addr: comm_a,
        }
    );

    tx_a.send(true).unwrap();
    tx_b.send(true).unwrap();

    assert!(task_a.await.unwrap().is_ok());
    assert!(task_b.await.unwrap().is_ok());
}
