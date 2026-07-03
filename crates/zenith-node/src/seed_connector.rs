//! Seed peer connector — bilinen node'lara TLS ile bağlanır ve retry yapar.
//!
//! Docker veya NAT ortamlarında UDP broadcast çalışmaz.
//! Seed peers, node'ların birbirini bulması için statik adres listesidir.
//! Her seed peer'a TLS Handshake yapılır → remote NodeInfo alınır → PeerRegistry'ye eklenir.
//! Bağlantı başarısız olursa periyodik retry yapılır.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tracing::{debug, info, warn};
use zenith_core::{EventBus, NodeEvent, NodeInfo, PeerAddress};
use zenith_net::{connect_and_get_info, PeerRegistry, WireTransport};

/// Retry aralığı.
const RETRY_INTERVAL: Duration = Duration::from_secs(5);

/// Seed peer'lara bağlan — başarısız olanları arka planda retry et.
pub fn spawn_seed_connector(
    seeds: Vec<SocketAddr>,
    local_info: NodeInfo,
    peers: Arc<PeerRegistry>,
    transport: WireTransport,
    events: EventBus,
    mut shutdown: watch::Receiver<bool>,
) {
    if seeds.is_empty() {
        debug!("seed peer yok — sadece UDP discovery kullanılacak");
        return;
    }

    info!(count = seeds.len(), "seed peer connector başlatıldı");

    tokio::spawn(async move {
        let mut pending: HashSet<SocketAddr> = seeds
            .into_iter()
            .filter(|a| *a != local_info.listen_addr)
            .collect();

        let mut attempt = 0;

        // Seed'e bağlanana kadar süresiz dene (5s aralık + shutdown kontrolü).
        // İki-NAT/mobil ortamda UDP discovery ağları geçmez → seed tek yoldur;
        // 60s cap (eski MAX_RETRIES) flaky mobil bağlantıda erken pes ediyordu.
        while !pending.is_empty() {
            let mut connected = Vec::new();

            for &addr in &pending {
                match connect_and_get_info(addr, local_info.clone(), &transport).await {
                    Ok(remote_info) => {
                        let remote_id = remote_info.id;
                        peers.upsert(remote_info, addr).await;
                        // UDP discovery ile aynı event — Raft peer watcher ve
                        // ClusterRegistry bunu dinler. Bu olmadan seed'le gelen
                        // peer'lar Raft'a hiç ulaşmaz (discovery yoksa her node
                        // kendini tek-node cluster sanıp lider seçer).
                        events
                            .publish_typed(NodeEvent::PeerDiscovered {
                                peer: PeerAddress {
                                    node_id: remote_id,
                                    addr,
                                },
                                at: zenith_core::now_epoch_millis(),
                            })
                            .ok();
                        info!(%addr, %remote_id, "seed peer bağlantısı kuruldu");
                        connected.push(addr);
                    }
                    Err(e) => {
                        // NAT teşhisi için görünür ama backoff'lu: ilk 3 deneme
                        // (bootstrap penceresi, ~15s) warn; sonra süresiz retry'da
                        // her 12 denemede bir (~60s) warn — kalıcı erişilemez
                        // seed'de saatlerce log spam'i olmasın.
                        let visible = attempt < 3 || attempt % 12 == 0;
                        if visible {
                            warn!(%addr, attempt, error = %e, "seed peer'a bağlanılamıyor — retry (NAT/erişim?)");
                        } else {
                            debug!(%addr, attempt, error = %e, "seed peer bağlantısı başarısız — retry");
                        }
                    }
                }
            }

            for addr in &connected {
                pending.remove(addr);
            }

            if pending.is_empty() {
                break;
            }

            attempt += 1;

            tokio::select! {
                biased;
                changed = shutdown.changed() => {
                    if changed.is_ok() && *shutdown.borrow() {
                        debug!("seed connector kapanıyor");
                        return;
                    }
                }
                _ = tokio::time::sleep(RETRY_INTERVAL) => {}
            }
        }

        if !pending.is_empty() {
            warn!(
                remaining = pending.len(),
                "bazı seed peer'lara bağlanılamadı"
            );
        } else {
            info!("tüm seed peer'lara bağlanıldı");
        }
    });
}
