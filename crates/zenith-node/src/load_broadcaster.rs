//! Periyodik yük bilgisi broadcaster'ı.
//!
//! Her node kendi CPU/RAM/task yükünü periyodik olarak tüm peer'lara
//! `WireMessage::NodeLoadBroadcast` ile gönderir. Diğer node'lar bu bilgiyi
//! `ClusterRegistry`'ye kaydeder — scheduler bu veriye göre karar verir.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tracing::debug;
use zenith_core::{NodeId, NodeInfo, NodeLoad};
use zenith_net::{send_wire_message, PeerRegistry, WireMessage, WireTransport};
use zenith_system::{measure_cpu_percent, measure_ram_used_mb, ClusterRegistry, SystemMetrics};

/// Broadcast aralığı — her 5 saniyede yük bilgisi gönderilir.
const BROADCAST_INTERVAL: Duration = Duration::from_secs(5);

/// Periyodik yük broadcast'ı çalıştırır.
pub async fn run_load_broadcaster(
    local_id: NodeId,
    node_info: NodeInfo,
    metrics: Arc<SystemMetrics>,
    peers: Arc<PeerRegistry>,
    cluster_registry: Arc<ClusterRegistry>,
    transport: WireTransport,
    mut shutdown: watch::Receiver<bool>,
) {
    debug!("load broadcaster başlatıldı");

    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    debug!("load broadcaster kapanıyor");
                    break;
                }
            }
            _ = tokio::time::sleep(BROADCAST_INTERVAL) => {
                broadcast_load(
                    local_id,
                    &node_info,
                    &metrics,
                    &peers,
                    &cluster_registry,
                    &transport,
                ).await;
            }
        }
    }
}

async fn broadcast_load(
    local_id: NodeId,
    node_info: &NodeInfo,
    metrics: &SystemMetrics,
    peers: &PeerRegistry,
    cluster_registry: &ClusterRegistry,
    transport: &WireTransport,
) {
    let snap = metrics.snapshot();

    let load = NodeLoad {
        cpu_percent: measure_cpu_percent(),
        ram_used_mb: measure_ram_used_mb(),
        active_tasks: snap.open_tasks,
        active_connections: snap.active_connections,
        measured_at: zenith_core::now_epoch_millis(),
    };

    // Kendi durumumuzu ClusterRegistry'ye yaz.
    cluster_registry.update_load(local_id, load.clone()).await;

    // Tüm peer'lara gönder.
    let peer_list = peers.list().await;
    if peer_list.is_empty() {
        return;
    }

    let msg = WireMessage::NodeLoadBroadcast {
        from: local_id,
        load,
    };

    for peer in &peer_list {
        let addr = peer.addr;
        let ni = node_info.clone();
        let t = transport.clone();
        let m = msg.clone();

        tokio::spawn(async move {
            if let Err(e) = send_wire_message(addr, ni, m, &t).await {
                debug!(peer = %addr, error = %e, "load broadcast gönderilemedi");
            }
        });
    }

    debug!(peers = peer_list.len(), "load broadcast gönderildi");
}
