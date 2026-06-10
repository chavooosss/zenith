//! Heartbeat monitor — ölü peer'ları tespit edip `PeerLost` event'i yayar.
//!
//! Periyodik olarak `PeerRegistry.remove_stale()` çağırır.
//! Kaldırılan her peer için `NodeEvent::PeerLost` emit eder.
//! `ClusterRegistry` watcher bu event'i dinler ve node'u dead olarak işaretler.
//! Scheduler artık o node'a task göndermez.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tracing::{debug, info};
use zenith_core::{EventBus, NodeEvent};
use zenith_net::PeerRegistry;

/// Heartbeat kontrol aralığı.
const CHECK_INTERVAL: Duration = Duration::from_secs(10);

/// Periyodik heartbeat kontrolü çalıştırır.
pub async fn run_heartbeat_monitor(
    peers: Arc<PeerRegistry>,
    events: EventBus,
    mut shutdown: watch::Receiver<bool>,
) {
    debug!("heartbeat monitor başlatıldı");

    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    debug!("heartbeat monitor kapanıyor");
                    break;
                }
            }
            _ = tokio::time::sleep(CHECK_INTERVAL) => {
                let stale = peers.remove_stale().await;
                for node_id in stale {
                    info!(%node_id, "heartbeat timeout — peer lost");
                    events
                        .publish_typed(NodeEvent::PeerLost {
                            node_id,
                            reason: "heartbeat timeout".to_string(),
                            at: zenith_core::now_epoch_millis(),
                        })
                        .ok();
                }
            }
        }
    }
}
