//! Gossip v2 — periyodik anti-entropy.
//!
//! Her 15 saniyede task state digest (SHA-256) hesaplar ve peer'lara gönderir.
//! Peer'lar digest uyuşmazlığı tespit ederse tam sync ister.
//! Reactive gossip'in yakalayamadığı kayıpları (partition recovery,
//! geç katılan node, mesaj kaybı) telafi eder.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tracing::{debug, info};
use zenith_core::{NodeId, NodeInfo};
use zenith_net::{send_wire_message, PeerRegistry, WireMessage, WireTransport};
use zenith_system::TaskStateView;

/// Anti-entropy periyodu.
const ANTI_ENTROPY_INTERVAL: Duration = Duration::from_secs(15);

/// Periyodik anti-entropy loop başlatır.
pub async fn run_anti_entropy(
    local_id: NodeId,
    node_info: NodeInfo,
    peers: Arc<PeerRegistry>,
    transport: WireTransport,
    local_view: Arc<TaskStateView>,
    mut shutdown: watch::Receiver<bool>,
) {
    info!(
        "gossip v2 anti-entropy başlatıldı ({}s period)",
        ANTI_ENTROPY_INTERVAL.as_secs()
    );

    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    debug!("anti-entropy kapanıyor");
                    break;
                }
            }
            _ = tokio::time::sleep(ANTI_ENTROPY_INTERVAL) => {
                let digest = local_view.compute_digest().await;
                let total = local_view.count().await;

                if total == 0 {
                    continue; // Boş state — digest göndermeye gerek yok.
                }

                let connected = peers.list().await;
                if connected.is_empty() {
                    continue;
                }

                debug!(
                    total,
                    digest_prefix = %format!("{:02x}{:02x}{:02x}{:02x}", digest[0], digest[1], digest[2], digest[3]),
                    peer_count = connected.len(),
                    "anti-entropy digest gönderiliyor"
                );

                let msg = WireMessage::AntiEntropyDigest {
                    from: local_id,
                    digest: digest.clone(),
                    count: total as u64,
                };

                for peer in &connected {
                    if peer.info.id == local_id {
                        continue;
                    }
                    let addr = peer.addr;
                    let ni = node_info.clone();
                    let t = transport.clone();
                    let m = msg.clone();

                    tokio::spawn(async move {
                        if let Err(e) = send_wire_message(addr, ni, m, &t).await {
                            debug!(peer = %addr, %e, "anti-entropy digest gönderilemedi");
                        }
                    });
                }
            }
        }
    }

    info!("anti-entropy durduruldu");
}
