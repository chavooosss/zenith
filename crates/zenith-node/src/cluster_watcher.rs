//! ClusterRegistry'yi EventBus'tan otomatik güncelleyen watcher.
//!
//! `zenith-system` → `zenith-net` döngüsel bağımlılığını önlemek için
//! bu modül `zenith-node`'da yaşar.
//!
//! PeerLost event'inde ölü node'a atanmış task'ları otomatik retry eder.

use std::sync::Arc;

use tokio::sync::watch;
use tracing::info;
use zenith_core::{EventSubscriber, NodeEvent, ZenithEvent};
use zenith_net::PeerRegistry;
use zenith_system::{ClusterRegistry, TaskQueue, TaskTracker};

/// EventBus'taki `PeerDiscovered` ve `PeerLost` event'lerini dinleyerek
/// `ClusterRegistry`'yi otomatik günceller.
/// PeerLost'ta ölü node'daki task'ları retry kuyruğuna geri atar.
pub async fn watch_cluster_events(
    registry: Arc<ClusterRegistry>,
    peers: Arc<PeerRegistry>,
    task_tracker: Option<Arc<TaskTracker>>,
    task_queue: Option<Arc<TaskQueue>>,
    mut event_sub: EventSubscriber,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() { break; }
            }
            event = event_sub.recv() => {
                match event {
                    Ok(ZenithEvent::Node(NodeEvent::PeerDiscovered { peer, .. })) => {
                        let cap = peers.get_capability(peer.node_id).await;
                        registry.node_discovered(peer.node_id, cap).await;
                    }
                    Ok(ZenithEvent::Node(NodeEvent::PeerLost { node_id, .. })) => {
                        registry.node_lost(node_id).await;

                        // Ölü node'daki task'ları yeniden kuyruğa at.
                        if let (Some(tracker), Some(queue)) = (&task_tracker, &task_queue) {
                            let retryable = tracker.reassign_from_dead_node(node_id).await;
                            if !retryable.is_empty() {
                                info!(
                                    dead_node = %node_id,
                                    count = retryable.len(),
                                    "ölü node'dan task'lar yeniden kuyruğa alındı"
                                );
                                for task in retryable {
                                    queue.push(task).await;
                                }
                            }
                        }
                    }
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
        }
    }
}
