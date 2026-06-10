//! Reactive state gossip — task state değiştiğinde anında peer'lara push.
//!
//! 5 saniyelik periyodik load broadcast yerine, state değişim anında
//! tüm peer'lara `WireMessage::TaskStateGossip` gönderir.
//! Periyodik broadcast anti-entropy olarak devam eder.

use std::sync::Arc;

use tokio::sync::{broadcast, watch};
use tracing::{debug, info};
use zenith_core::{NodeId, NodeInfo};
use zenith_net::{send_wire_message, PeerRegistry, WireMessage, WireTransport};
use zenith_system::{TaskStateChange, TaskStateView};

/// Reactive gossip çalıştırır — TaskTracker'dan state change dinler,
/// lokal CRDT view'a merge eder ve anında tüm peer'lara push eder.
pub async fn run_state_gossip(
    local_id: NodeId,
    node_info: NodeInfo,
    peers: Arc<PeerRegistry>,
    transport: WireTransport,
    local_view: Arc<TaskStateView>,
    mut state_rx: broadcast::Receiver<TaskStateChange>,
    mut shutdown: watch::Receiver<bool>,
) {
    info!("reactive state gossip başlatıldı");

    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    debug!("state gossip kapanıyor");
                    break;
                }
            }
            change = state_rx.recv() => {
                match change {
                    Ok(sc) => {
                        // Önce lokal CRDT view'a merge et.
                        local_view.merge_remote(
                            sc.task_id,
                            sc.generation,
                            sc.status.clone(),
                            sc.assigned_to,
                            sc.at,
                            local_id,
                        ).await;

                        // Sonra tüm peer'lara push et.
                        broadcast_state_change(
                            local_id,
                            &node_info,
                            &peers,
                            &transport,
                            sc,
                        ).await;
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        debug!(skipped = n, "state gossip geride kaldı — atlandı");
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        debug!("state gossip kanalı kapandı");
                        break;
                    }
                }
            }
        }
    }
}

async fn broadcast_state_change(
    local_id: NodeId,
    node_info: &NodeInfo,
    peers: &PeerRegistry,
    transport: &WireTransport,
    change: TaskStateChange,
) {
    let peer_list = peers.list().await;
    if peer_list.is_empty() {
        return;
    }

    info!(
        task_id = %change.task_id,
        status = %change.status,
        peers = peer_list.len(),
        "gossip push"
    );

    let msg = WireMessage::TaskStateGossip {
        from: local_id,
        task_id: change.task_id,
        status: change.status,
        generation: change.generation,
        assigned_to: change.assigned_to,
        at: change.at,
    };

    for peer in &peer_list {
        let addr = peer.addr;
        let ni = node_info.clone();
        let t = transport.clone();
        let m = msg.clone();

        tokio::spawn(async move {
            if let Err(e) = send_wire_message(addr, ni, m, &t).await {
                debug!(peer = %addr, error = %e, "gossip push başarısız");
            }
        });
    }
}
