//! Seed peer connector — bilinen node'lara TCP bağlanır ve retry yapar.
//!
//! Docker veya NAT ortamlarında UDP broadcast çalışmaz.
//! Seed peers, node'ların birbirini bulması için statik adres listesidir.
//! Her seed peer'a TCP Handshake yapılır → remote NodeInfo alınır → PeerRegistry'ye eklenir.
//! Bağlantı başarısız olursa periyodik retry yapılır.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::split;
use tokio::net::TcpStream;
use tokio::sync::watch;
use tracing::{debug, info, warn};
use zenith_core::{NodeInfo, Result};
use zenith_net::{
    frame::{read_frame, write_frame},
    PeerRegistry, WireMessage,
};

/// Retry aralığı.
const RETRY_INTERVAL: Duration = Duration::from_secs(5);

/// Maksimum retry sayısı.
const MAX_RETRIES: usize = 12; // 12 × 5s = 60 saniye

/// Seed peer'lara bağlan — başarısız olanları arka planda retry et.
pub fn spawn_seed_connector(
    seeds: Vec<SocketAddr>,
    local_info: NodeInfo,
    peers: Arc<PeerRegistry>,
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

        while !pending.is_empty() && attempt < MAX_RETRIES {
            let mut connected = Vec::new();

            for &addr in &pending {
                match handshake_and_register(addr, local_info.clone(), &peers).await {
                    Ok(remote_id) => {
                        info!(%addr, %remote_id, "seed peer bağlantısı kuruldu");
                        connected.push(addr);
                    }
                    Err(e) => {
                        debug!(%addr, attempt, error = %e, "seed peer bağlantısı başarısız — retry");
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

            // Shutdown kontrolü ile bekle.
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

async fn handshake_and_register(
    addr: SocketAddr,
    local_info: NodeInfo,
    peers: &PeerRegistry,
) -> Result<zenith_core::NodeId> {
    let stream = TcpStream::connect(addr)
        .await
        .map_err(|e| zenith_core::ZenithError::Network(zenith_core::NetworkError::Io(e)))?;

    let (mut reader, mut writer) = split(stream);

    // Handshake gönder.
    write_frame(
        &mut writer,
        &WireMessage::Handshake {
            info: local_info.clone(),
        },
    )
    .await?;

    // Karşı tarafın handshake'ini al.
    let remote_info = match read_frame::<_, WireMessage>(&mut reader).await? {
        WireMessage::Handshake { info } => info,
        other => {
            return Err(zenith_core::ZenithError::Network(
                zenith_core::NetworkError::Protocol(format!("expected handshake, got {other:?}")),
            ));
        }
    };

    let remote_id = remote_info.id;

    // PeerRegistry'ye ekle.
    peers.upsert(remote_info, addr).await;

    Ok(remote_id)
}
