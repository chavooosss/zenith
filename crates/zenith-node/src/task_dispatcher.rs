//! Task dispatcher — kuyruğu periyodik yoklayıp task'ları node'lara atar.
//!
//! Akış:
//! 1. TaskQueue'dan en yüksek öncelikli task'ı al
//! 2. TaskScheduler ile en uygun node'u bul
//! 3. WireMessage::TaskAssign olarak TCP üzerinden gönder
//! 4. TaskTracker'da durumu güncelle (Assigned)
//! 5. Başarısız olursa task'ı logla (drop — ileride retry queue)

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tracing::{debug, info, warn};
use zenith_core::NodeInfo;
use zenith_net::{send_wire_message, MessageHandler, PeerRegistry, WireMessage, WireTransport};
use zenith_security::GridKeyStore;
use zenith_system::{TaskQueue, TaskScheduler, TaskTracker};

use crate::consensus_transport::PeerRegistryExt;

/// Dispatcher kuyruğu yoklama aralığı.
const POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Kuyruktan task'ları çekip uygun node'lara gönderir.
pub async fn run_task_dispatcher(
    queue: Arc<TaskQueue>,
    scheduler: Arc<TaskScheduler>,
    tracker: Arc<TaskTracker>,
    peers: Arc<PeerRegistry>,
    handler: Arc<dyn MessageHandler>,
    node_info: NodeInfo,
    transport: WireTransport,
    key_store: Arc<GridKeyStore>,
    mut shutdown: watch::Receiver<bool>,
) {
    info!("task dispatcher başlatıldı");

    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    debug!("task dispatcher kapanıyor");
                    break;
                }
            }
            _ = tokio::time::sleep(POLL_INTERVAL) => {
                dispatch_pending(&queue, &scheduler, &tracker, &peers, Some(&handler), &node_info, &transport, &key_store).await;
            }
        }
    }
}

async fn dispatch_pending(
    queue: &TaskQueue,
    scheduler: &TaskScheduler,
    tracker: &Arc<TaskTracker>,
    peers: &PeerRegistry,
    handler: Option<&Arc<dyn MessageHandler>>,
    node_info: &NodeInfo,
    transport: &WireTransport,
    key_store: &GridKeyStore,
) {
    // Kuyruktan tüm bekleyen task'ları işle.
    while let Some(task) = queue.pop().await {
        let task_id = task.id;

        // Scheduler'dan karar al.
        let decision = match scheduler.schedule(&task).await {
            Some(d) => d,
            None => {
                warn!(
                    task_id = %task_id,
                    "task schedule edilemedi — uygun node yok"
                );
                // Task drop edilir — ileride dead-letter queue eklenebilir.
                continue;
            }
        };

        let assigned_node = decision.assigned_node;

        // Tracker'ı güncelle.
        tracker.mark_assigned(task_id, assigned_node).await;

        // Local node'a atandıysa TCP atla — doğrudan handler'a ver.
        if assigned_node == node_info.id {
            info!(task_id = %task_id, "task local node'a atandı — doğrudan çalıştırılıyor");
            let fence_token = key_store
                .get()
                .await
                .ok()
                .map(|k| k.derive_fence_token(&task_id.to_string(), task.generation));
            let msg = WireMessage::TaskAssign {
                from: node_info.id,
                task,
                fence_token,
            };
            let local_addr: std::net::SocketAddr = "127.0.0.1:0".parse().expect("static addr");
            if let Some(h) = &handler {
                if let Err(e) = h.handle(local_addr, msg).await {
                    warn!(task_id = %task_id, error = %e, "local task çalıştırma hatası");
                }
            }
            continue;
        }

        // Hedef node'un adresini bul.
        let Some(addr) = peers.get_addr(assigned_node).await else {
            warn!(
                task_id = %task_id,
                %assigned_node,
                "atanan node'un adresi bulunamadı"
            );
            continue;
        };

        // Eğer task bu node'a atandıysa (local), yine wire message gönder
        // çünkü ComposedKeyHandler::TaskAssign handler'ı yakalar.

        let fence_token = key_store
            .get()
            .await
            .ok()
            .map(|k| k.derive_fence_token(&task_id.to_string(), task.generation));
        let msg = WireMessage::TaskAssign {
            from: node_info.id,
            task,
            fence_token,
        };

        let ni = node_info.clone();
        let t = transport.clone();
        let tracker_clone = tracker.clone();

        tokio::spawn(async move {
            match send_wire_message(addr, ni, msg, &t).await {
                Ok(()) => {
                    info!(
                        task_id = %task_id,
                        %assigned_node,
                        "task başarıyla gönderildi"
                    );
                }
                Err(e) => {
                    warn!(
                        task_id = %task_id,
                        %assigned_node,
                        error = %e,
                        "task gönderilemedi"
                    );
                    // Başarısızlığı tracker'a yaz.
                    tracker_clone
                        .record_result(zenith_core::TaskResult::failure(
                            task_id,
                            assigned_node,
                            format!("dispatch failed: {e}"),
                            0,
                        ))
                        .await;
                }
            }
        });
    }
}
