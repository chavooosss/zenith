use zenith_core::NodeId;
use zenith_infra::NodeConfig;
use zenith_node::{NodeContext, ShutdownReason};

fn test_config() -> NodeConfig {
    NodeConfig {
        node_id: NodeId::new(),
        node_name: "cli-test-node".to_string(),
        api_port: 0,
        comm_port: 0,
        discovery_port: 0,
        bind_addr: "127.0.0.1".parse().unwrap(),
        advertise_addr: None,
        protocol_version: 1,
        tls: Default::default(),
        drain_timeout_ms: 100,
        jwt_secret: None,
        seed_peers: vec![],
        transport: zenith_infra::TransportKind::Tcp,
        nat_traversal: false,
        raft_voter: true,
        allow_insecure: false,
        simulated_latency_ms: 0,
        data_dir: std::path::PathBuf::from("data"),
    }
}

#[test]
fn node_context_health_is_initializing_on_start() {
    let ctx = NodeContext::new(test_config());
    let health = ctx.health();
    assert!(!health.ready, "yeni node hazır olmamalı");
    assert_eq!(
        format!("{:?}", health.state),
        "Initializing",
        "başlangıç durumu Initializing olmalı"
    );
}

#[test]
fn node_context_node_name_matches_config() {
    let ctx = NodeContext::new(test_config());
    assert_eq!(ctx.node_info().name, "cli-test-node");
}

#[test]
fn node_context_config_ports_match() {
    let ctx = NodeContext::new(test_config());
    assert_eq!(ctx.config().api_port, 0);
    assert_eq!(ctx.config().comm_port, 0);
    assert_eq!(ctx.config().discovery_port, 0);
}

#[tokio::test]
async fn shutdown_reason_is_propagated() {
    use std::sync::Arc;

    let ctx = NodeContext::new(test_config());
    let ctx2 = Arc::clone(&ctx);

    let mut rx = ctx.subscribe_shutdown();

    ctx2.request_shutdown(ShutdownReason::Requested);

    rx.changed().await.expect("shutdown sinyali gelmeli");
    assert!(rx.borrow().is_some(), "shutdown reason set edilmiş olmalı");
}
