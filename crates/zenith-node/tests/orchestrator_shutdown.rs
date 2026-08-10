use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::time::sleep;

use zenith_core::NodeId;
use zenith_infra::NodeConfig;
use zenith_node::{NodeContext, NodeOrchestrator, ShutdownReason};

fn test_config(drain_timeout_ms: u64) -> NodeConfig {
    NodeConfig {
        node_id: NodeId::new(),
        node_name: "test-node".to_string(),
        api_port: 0,
        comm_port: 0,
        discovery_port: 0,
        bind_addr: "127.0.0.1".parse().unwrap(),
        advertise_addr: None,
        protocol_version: 1,
        tls: Default::default(),
        drain_timeout_ms,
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

#[tokio::test]
async fn orchestrator_shuts_down_on_request() {
    let ctx = NodeContext::new(test_config(100));
    let ctx_clone = Arc::clone(&ctx);
    let orchestrator = NodeOrchestrator::new(ctx);

    let handle = tokio::spawn(async move { orchestrator.run().await });

    // Node'un ayağa kalkması için bekle.
    sleep(Duration::from_millis(150)).await;

    // Düzgün shutdown isteği gönder.
    ctx_clone.request_shutdown(ShutdownReason::Requested);

    // 3 saniye içinde kapanmalı.
    let result = tokio::time::timeout(Duration::from_secs(3), handle).await;
    assert!(result.is_ok(), "shutdown 3 saniye içinde tamamlanmalı");
}

#[tokio::test]
async fn orchestrator_respects_drain_timeout() {
    let drain_ms = 200u64;
    let ctx = NodeContext::new(test_config(drain_ms));
    let ctx_clone = Arc::clone(&ctx);
    let orchestrator = NodeOrchestrator::new(ctx);

    let handle = tokio::spawn(async move { orchestrator.run().await });

    // Node'un ayağa kalkması için bekle.
    sleep(Duration::from_millis(150)).await;

    let start = Instant::now();
    ctx_clone.request_shutdown(ShutdownReason::Requested);

    let _ = tokio::time::timeout(Duration::from_secs(3), handle).await;
    let elapsed = start.elapsed();

    // Drain süresi kadar beklemiş olmalı (±50ms tolerans).
    assert!(
        elapsed >= Duration::from_millis(drain_ms - 50),
        "drain süresinden önce kapandı: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "shutdown çok uzun sürdü: {elapsed:?}"
    );
}

#[tokio::test]
async fn orchestrator_shutdown_is_idempotent() {
    let ctx = NodeContext::new(test_config(50));
    let ctx_clone = Arc::clone(&ctx);
    let orchestrator = NodeOrchestrator::new(ctx);

    let handle = tokio::spawn(async move { orchestrator.run().await });

    sleep(Duration::from_millis(100)).await;

    // Aynı anda iki kez shutdown isteği — ikincisi görmezden gelinmeli.
    ctx_clone.request_shutdown(ShutdownReason::Requested);
    ctx_clone.request_shutdown(ShutdownReason::CtrlC);

    let result = tokio::time::timeout(Duration::from_secs(3), handle).await;
    assert!(result.is_ok(), "çift shutdown isteği sonrası takılı kaldı");
}
