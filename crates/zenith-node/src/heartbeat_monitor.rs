//! Heartbeat monitor — ölü peer'ları tespit edip `PeerLost` event'i yayar.
//!
//! İki katmanlı tespit:
//! 1. **Phi accrual (adaptif, hızlı):** her gelen mesaj `PhiDetector`'a
//!    heartbeat olarak işlenir; phi eşiği aşılırsa peer birkaç saniyede
//!    kaybedilmiş sayılır (sessiz akışta ~2-3 kaçan mesaj).
//! 2. **Sabit timeout (fallback):** `PeerRegistry.remove_stale()` —
//!    120 sn'dir mesaj göndermeyen peer her koşulda temizlenir.
//!
//! Kaldırılan her peer için `NodeEvent::PeerLost` emit edilir.
//! `ClusterRegistry` watcher bu event'i dinler ve node'u dead işaretler.
//! Scheduler artık o node'a task göndermez.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{watch, RwLock};
use tracing::{debug, info};
use zenith_core::{EventBus, NodeEvent};
use zenith_net::PeerRegistry;
use zenith_system::PhiDetector;

/// Heartbeat kontrol aralığı.
const CHECK_INTERVAL: Duration = Duration::from_secs(10);

/// Periyodik heartbeat kontrolü çalıştırır.
pub async fn run_heartbeat_monitor(
    peers: Arc<PeerRegistry>,
    phi: Arc<RwLock<PhiDetector>>,
    events: EventBus,
    mut shutdown: watch::Receiver<bool>,
) {
    debug!("heartbeat monitor başlatıldı (phi accrual + sabit timeout)");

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
                // 1. Phi accrual: sadece history'si olan (en az bir mesaj
                //    göndermiş) peer'lar değerlendirilir — hiç konuşmamış
                //    peer'a phi 16 döner, o yüzden all_phi() üzerinden gidilir.
                let phi_failed: Vec<_> = {
                    let detector = phi.read().await;
                    detector
                        .all_phi()
                        .into_iter()
                        .filter(|(id, _)| detector.is_failed(*id))
                        .collect()
                };
                for (node_id, phi_val) in phi_failed {
                    // Registry'de hâlâ varsa kaldır ve PeerLost yay.
                    if peers.get(node_id).await.is_some() {
                        peers.remove(node_id).await;
                        info!(%node_id, phi = format!("{phi_val:.1}"), "phi eşiği aşıldı — peer lost");
                        events
                            .publish_typed(NodeEvent::PeerLost {
                                node_id,
                                reason: format!("phi accrual failure (phi={phi_val:.1})"),
                                at: zenith_core::now_epoch_millis(),
                            })
                            .ok();
                    }
                    // History'yi sıfırla — node dönerse temiz başlar.
                    phi.write().await.remove(node_id);
                }

                // 2. Sabit timeout fallback.
                let stale = peers.remove_stale().await;
                for node_id in stale {
                    info!(%node_id, "heartbeat timeout — peer lost");
                    phi.write().await.remove(node_id);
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
