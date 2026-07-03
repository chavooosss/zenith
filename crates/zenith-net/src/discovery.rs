//! UDP peer discovery via periodic announce datagrams.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::net::UdpSocket as StdUdpSocket;
use std::sync::Arc;
use std::time::{Duration, Instant};

use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::{watch, Mutex};
use tracing::{debug, info, warn};
use zenith_core::{EventBus, NetworkError, NodeEvent, NodeId, PeerAddress, Result, ZenithError};
use zenith_system::SystemMetrics;

use crate::message::DiscoveryAnnounce;
use crate::peer_registry::PeerRegistry;

const DISCOVERY_PACKET_MAGIC: &[u8; 4] = b"ZNDC";

/// Bir peer'dan en az bu kadar süre haber alınamazsa ölü sayılır.
const PEER_TIMEOUT: Duration = Duration::from_secs(15);

/// Ölü peer temizliği bu sıklıkla yapılır.
const CLEANUP_INTERVAL: Duration = Duration::from_secs(10);

/// Configuration for UDP discovery.
#[derive(Debug, Clone)]
pub struct DiscoveryConfig {
    pub bind_addr: SocketAddr,
    pub broadcast_addr: SocketAddr,
    pub announce: DiscoveryAnnounce,
    pub announce_interval: Duration,
    /// Grid secret — verilirse anonslar HMAC ile imzalanır ve gelen anonslar
    /// doğrulanır (secret'ı bilmeyenin anonsu düşer, roster kirlenmez).
    /// `None` = kimliksiz discovery (LAN, secret'sız — eski davranış).
    pub grid_secret: Option<String>,
}

#[derive(Debug)]
struct PeerEntry {
    _address: PeerAddress,
    last_seen: Instant,
}

#[derive(Debug, Default)]
struct PeerTable {
    peers: HashMap<NodeId, PeerEntry>,
}

impl PeerTable {
    /// Peer'ı ekler veya `last_seen` zamanını günceller.
    /// Yeni bir peer ise `true` döner.
    fn insert(&mut self, peer: PeerAddress) -> bool {
        let is_new = !self.peers.contains_key(&peer.node_id);

        self.peers.insert(
            peer.node_id,
            PeerEntry {
                _address: peer,
                last_seen: Instant::now(),
            },
        );

        is_new
    }

    /// `PEER_TIMEOUT` süredir haber alınamayan peer'ları siler.
    /// Silinen peer ID'lerini döner.
    fn remove_stale(&mut self) -> Vec<NodeId> {
        let now = Instant::now();

        let stale: Vec<NodeId> = self
            .peers
            .iter()
            .filter(|(_, e)| now.duration_since(e.last_seen) > PEER_TIMEOUT)
            .map(|(id, _)| *id)
            .collect();

        for id in &stale {
            self.peers.remove(id);
        }

        stale
    }

    fn len(&self) -> usize {
        self.peers.len()
    }
}

/// Runs the discovery loop (announce + receive + cleanup) until shutdown.
pub async fn run_discovery(
    config: DiscoveryConfig,
    events: EventBus,
    local_id: NodeId,
    metrics: Option<Arc<SystemMetrics>>,
    registry: Option<Arc<PeerRegistry>>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    // socket2 ile reusable UDP socket oluştur
    let socket = {
        let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))
            .map_err(NetworkError::Io)?;

        socket.set_reuse_address(true).map_err(NetworkError::Io)?;

        socket
            .bind(&config.bind_addr.into())
            .map_err(NetworkError::Io)?;

        socket.set_broadcast(true).map_err(NetworkError::Io)?;

        let std_socket: StdUdpSocket = socket.into();

        std_socket.set_nonblocking(true).map_err(NetworkError::Io)?;

        UdpSocket::from_std(std_socket).map_err(NetworkError::Io)?
    };

    info!(
        bind = %config.bind_addr,
        broadcast = %config.broadcast_addr,
        "udp discovery active"
    );

    let peers = Arc::new(Mutex::new(PeerTable::default()));

    let mut announce_ticker = tokio::time::interval(config.announce_interval);
    announce_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let mut cleanup_ticker = tokio::time::interval(CLEANUP_INTERVAL);
    cleanup_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let mut recv_buf = [0u8; 4096];

    loop {
        tokio::select! {
            biased;

            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    info!("udp discovery shutting down");
                    break;
                }
            }

            _ = cleanup_ticker.tick() => {
                let stale = peers.lock().await.remove_stale();

                for node_id in stale {
                    warn!(%node_id, "peer timed out, removing");

                    if let Some(reg) = &registry {
                        reg.remove(node_id).await;
                    }

                    events
                        .publish_typed(NodeEvent::PeerLost {
                            node_id,
                            reason: "discovery timeout".into(),
                            at: zenith_core::now_epoch_millis(),
                        })
                        .map(|_| ())?;
                }

                if let Some(m) = &metrics {
                    let count = peers.lock().await.len() as u32;
                    m.set_discovery_peers(count);
                }
            }

            _ = announce_ticker.tick() => {
                if let Err(e) = send_announce(
                    &socket,
                    &config.announce,
                    config.broadcast_addr,
                    config.grid_secret.as_deref(),
                ).await {
                    warn!(error = %e, "discovery announce failed");
                }

                let loopback = SocketAddr::new(
                    std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
                    config.broadcast_addr.port(),
                );

                if loopback != config.broadcast_addr {
                    if let Err(e) = send_announce(
                        &socket,
                        &config.announce,
                        loopback,
                        config.grid_secret.as_deref(),
                    ).await {
                        warn!(error = %e, "discovery loopback announce failed");
                    }
                }
            }

            recv = socket.recv_from(&mut recv_buf) => {
                match recv {
                    Ok((len, from)) => {
                        if let Err(e) = handle_datagram(
                            &recv_buf[..len],
                            from,
                            local_id,
                            &peers,
                            &events,
                            registry.as_deref(),
                            metrics.as_ref(),
                            config.grid_secret.as_deref(),
                        ).await {
                            debug!(
                                %from,
                                error = %e,
                                "ignored discovery datagram"
                            );
                        }
                    }

                    Err(e) => {
                        warn!(error = %e, "discovery recv failed");
                    }
                }
            }
        }
    }

    Ok(())
}

async fn send_announce(
    socket: &UdpSocket,
    announce: &DiscoveryAnnounce,
    target: SocketAddr,
    grid_secret: Option<&str>,
) -> Result<()> {
    let payload = serde_json::to_vec(announce).map_err(|e| {
        ZenithError::Network(NetworkError::Framing(format!("announce encode: {e}")))
    })?;

    // Format: MAGIC(4) + payload + [grid_secret varsa HMAC-SHA256(32)]
    let mut buf = Vec::with_capacity(4 + payload.len() + 32);
    buf.extend_from_slice(DISCOVERY_PACKET_MAGIC);
    buf.extend_from_slice(&payload);
    if let Some(secret) = grid_secret {
        let tag = zenith_security::discovery_tag(secret, &payload);
        buf.extend_from_slice(&tag);
    }

    socket
        .send_to(&buf, target)
        .await
        .map_err(NetworkError::Io)?;

    Ok(())
}

fn decode_announce(data: &[u8], grid_secret: Option<&str>) -> Result<DiscoveryAnnounce> {
    if data.len() < 4 || &data[..4] != DISCOVERY_PACKET_MAGIC {
        return Err(ZenithError::Network(NetworkError::Framing(
            "invalid discovery magic".into(),
        )));
    }

    let body = &data[4..];
    // grid_secret varsa son 32 bayt HMAC etiketidir — doğrula ve ayır.
    // Secret'ı bilmeyenin (veya etiketsiz eski/sahte) anonsu reddedilir:
    // roster/keşif katmanının kimlik doğrulaması (ZENITH-SEC-DISCOVERY).
    let payload = if let Some(secret) = grid_secret {
        if body.len() < 32 {
            return Err(ZenithError::Network(NetworkError::Framing(
                "announce HMAC eksik".into(),
            )));
        }
        let (payload, tag) = body.split_at(body.len() - 32);
        if !zenith_security::verify_discovery_tag(secret, payload, tag) {
            return Err(ZenithError::Network(NetworkError::Framing(
                "announce HMAC doğrulanamadı — yanlış grid secret".into(),
            )));
        }
        payload
    } else {
        body
    };

    serde_json::from_slice(payload)
        .map_err(|e| ZenithError::Network(NetworkError::Framing(format!("announce decode: {e}"))))
}

async fn handle_datagram(
    data: &[u8],
    from: SocketAddr,
    local_id: NodeId,
    peers: &Mutex<PeerTable>,
    events: &EventBus,
    registry: Option<&PeerRegistry>,
    metrics: Option<&Arc<SystemMetrics>>,
    grid_secret: Option<&str>,
) -> Result<()> {
    let announce = decode_announce(data, grid_secret)?;

    if announce.node_id == local_id {
        return Ok(());
    }

    let peer = announce.to_peer_address();

    let is_new = peers.lock().await.insert(peer.clone());

    if is_new {
        info!(
            %from,
            peer_id = %peer.node_id,
            comm = %peer.addr,
            "peer discovered"
        );

        // PeerRegistry'ye de yaz — capability varsa birlikte kaydet.
        if let Some(reg) = registry {
            let info = zenith_core::NodeInfo {
                id: peer.node_id,
                name: announce.name.clone(),
                listen_addr: peer.addr,
                api_port: announce.api_port,
                protocol_version: announce.protocol_version,
            };

            if let Some(cap) = announce.capability.clone() {
                reg.upsert_with_capability(info, peer.addr, cap).await;
            } else {
                reg.upsert(info, peer.addr).await;
            }
        }

        events
            .publish_typed(NodeEvent::PeerDiscovered {
                peer,
                at: zenith_core::now_epoch_millis(),
            })
            .map(|_| ())?;

        if let Some(m) = metrics {
            let count = peers.lock().await.len() as u32;
            m.set_discovery_peers(count);
        }
    }

    Ok(())
}
