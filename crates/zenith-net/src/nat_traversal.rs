//! NAT traversal — Zero-Config Global Mesh altyapısı.
//!
//! STUN binding ile public endpoint keşfi,
//! Rendezvous protokolü ile endpoint paylaşımı,
//! UDP hole punching ile NAT duvarlarını delme.
//!
//! Akış:
//! 1. `StunProbe::discover()` → public IP:port öğren
//! 2. Seed peer'a `RendezvousRegister` gönder
//! 3. Bağlanmak istediğin node için `RendezvousConnect` iste
//! 4. `HolePuncher::punch()` → UDP hole punch
//! 5. Tünel kuruldu → üzerinden WireMessage akışı

use std::net::SocketAddr;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::net::UdpSocket;
use tracing::{debug, info, warn};
use zenith_core::NodeId;

/// STUN binding response timeout.
const STUN_TIMEOUT: Duration = Duration::from_secs(3);

/// Hole punch deneme sayısı.
const PUNCH_ATTEMPTS: usize = 10;

/// Hole punch denemeler arası bekleme.
const PUNCH_INTERVAL: Duration = Duration::from_millis(200);

// ---------------------------------------------------------------------------
// STUN Probe — public endpoint keşfi
// ---------------------------------------------------------------------------

/// Basit STUN-like binding: UDP paket gönder, sunucu gördüğü adresi döner.
/// Tam RFC 5389 STUN yerine lightweight özel protokol.
#[derive(Debug)]
pub struct StunProbe;

/// STUN binding request/response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum StunMessage {
    /// "Benim public adresim ne?" sorusu.
    BindingRequest { node_id: NodeId },
    /// "Senin public adresin bu." cevabı.
    BindingResponse {
        public_addr: SocketAddr,
        server_id: NodeId,
    },
}

impl StunProbe {
    /// STUN sunucusuna binding request gönder, public adresini öğren.
    pub async fn discover(
        stun_server: SocketAddr,
        local_socket: &UdpSocket,
        node_id: NodeId,
    ) -> Result<SocketAddr, String> {
        let request = StunMessage::BindingRequest { node_id };
        let data = serde_json::to_vec(&request).map_err(|e| format!("stun encode error: {e}"))?;

        local_socket
            .send_to(&data, stun_server)
            .await
            .map_err(|e| format!("stun send error: {e}"))?;

        let mut buf = vec![0u8; 1024];
        let result = tokio::time::timeout(STUN_TIMEOUT, local_socket.recv_from(&mut buf)).await;

        match result {
            Ok(Ok((len, _from))) => {
                let response: StunMessage = serde_json::from_slice(&buf[..len])
                    .map_err(|e| format!("stun decode error: {e}"))?;
                match response {
                    StunMessage::BindingResponse { public_addr, .. } => {
                        info!(%public_addr, "STUN: public endpoint keşfedildi");
                        Ok(public_addr)
                    }
                    _ => Err("unexpected stun response".into()),
                }
            }
            Ok(Err(e)) => Err(format!("stun recv error: {e}")),
            Err(_) => Err("stun timeout".into()),
        }
    }

    /// STUN sunucusu tarafı: gelen binding request'e cevap ver.
    pub async fn handle_binding(
        socket: &UdpSocket,
        data: &[u8],
        from: SocketAddr,
        server_id: NodeId,
    ) -> Result<(), String> {
        let msg: StunMessage =
            serde_json::from_slice(data).map_err(|e| format!("stun decode: {e}"))?;

        if let StunMessage::BindingRequest { node_id } = msg {
            debug!(%node_id, %from, "STUN binding request alındı");
            let response = StunMessage::BindingResponse {
                public_addr: from,
                server_id,
            };
            let resp_data =
                serde_json::to_vec(&response).map_err(|e| format!("stun encode: {e}"))?;
            socket
                .send_to(&resp_data, from)
                .await
                .map_err(|e| format!("stun send: {e}"))?;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Rendezvous — endpoint paylaşımı (seed peer üzerinden)
// ---------------------------------------------------------------------------

/// Rendezvous protokol mesajları.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RendezvousMessage {
    /// Node kendini seed peer'a kaydet.
    Register {
        node_id: NodeId,
        public_addr: SocketAddr,
        local_addr: SocketAddr,
    },
    /// Başka bir node'a bağlanmak için endpoint iste.
    ConnectRequest { from: NodeId, to: NodeId },
    /// Bağlantı bilgisi cevabı.
    ConnectResponse {
        target_id: NodeId,
        public_addr: SocketAddr,
        local_addr: SocketAddr,
    },
    /// Hedef node bulunamadı.
    NotFound { target_id: NodeId },
    /// Her iki tarafa da "şimdi punch yapın" sinyali.
    PunchSignal {
        peer_id: NodeId,
        peer_public_addr: SocketAddr,
        peer_local_addr: SocketAddr,
    },
}

/// Rendezvous sunucusu — seed peer üzerinde çalışır.
/// Kayıtlı node'ların endpoint bilgilerini tutar.
#[derive(Debug, Default)]
pub struct RendezvousServer {
    /// Kayıtlı node'lar: NodeId → (public_addr, local_addr).
    registry: std::collections::HashMap<NodeId, (SocketAddr, SocketAddr)>,
}

impl RendezvousServer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Node kaydı.
    pub fn register(&mut self, node_id: NodeId, public_addr: SocketAddr, local_addr: SocketAddr) {
        info!(%node_id, %public_addr, %local_addr, "rendezvous: node registered");
        self.registry.insert(node_id, (public_addr, local_addr));
    }

    /// Node endpoint'ini sorgula.
    pub fn lookup(&self, node_id: NodeId) -> Option<(SocketAddr, SocketAddr)> {
        self.registry.get(&node_id).copied()
    }

    /// Kayıtlı node sayısı.
    pub fn count(&self) -> usize {
        self.registry.len()
    }

    /// Node kaydını sil.
    pub fn unregister(&mut self, node_id: NodeId) {
        self.registry.remove(&node_id);
    }
}

// ---------------------------------------------------------------------------
// UDP Hole Puncher
// ---------------------------------------------------------------------------

/// UDP hole punch sonucu.
#[derive(Debug, Clone)]
pub struct PunchResult {
    /// Bağlantı kuruldu mu?
    pub success: bool,
    /// Karşı tarafın adresi (doğrulanmış).
    pub peer_addr: Option<SocketAddr>,
    /// Deneme sayısı.
    pub attempts: usize,
}

/// UDP hole punching — NAT duvarlarını deler.
#[derive(Debug)]
pub struct HolePuncher;

impl HolePuncher {
    /// UDP hole punch dene.
    ///
    /// Her iki taraf aynı anda karşı tarafa UDP paketi gönderir.
    /// NAT tabloları açılınca bidirectional akış kurulur.
    pub async fn punch(
        socket: &UdpSocket,
        peer_public_addr: SocketAddr,
        node_id: NodeId,
    ) -> PunchResult {
        let punch_msg = serde_json::to_vec(&PunchPayload {
            node_id,
            magic: PUNCH_MAGIC,
        })
        .unwrap_or_default();

        let mut buf = vec![0u8; 256];

        for attempt in 1..=PUNCH_ATTEMPTS {
            // UDP paketi gönder — NAT tablosunu aç.
            if let Err(e) = socket.send_to(&punch_msg, peer_public_addr).await {
                debug!(attempt, %e, "hole punch send failed");
                continue;
            }

            // Karşıdan cevap bekle (kısa timeout).
            match tokio::time::timeout(PUNCH_INTERVAL, socket.recv_from(&mut buf)).await {
                Ok(Ok((len, from))) => {
                    if let Ok(payload) = serde_json::from_slice::<PunchPayload>(&buf[..len]) {
                        if payload.magic == PUNCH_MAGIC {
                            info!(
                                attempt,
                                %from,
                                peer = %payload.node_id,
                                "hole punch SUCCESS — NAT traversal tamamlandı"
                            );
                            return PunchResult {
                                success: true,
                                peer_addr: Some(from),
                                attempts: attempt,
                            };
                        }
                    }
                }
                Ok(Err(e)) => debug!(attempt, %e, "hole punch recv error"),
                Err(_) => debug!(attempt, "hole punch timeout — retrying"),
            }
        }

        warn!(%peer_public_addr, "hole punch FAILED — tüm denemeler başarısız");
        PunchResult {
            success: false,
            peer_addr: None,
            attempts: PUNCH_ATTEMPTS,
        }
    }
}

const PUNCH_MAGIC: u64 = 0x5A45_4E48_5055_4E43; // "ZENHPUNC"

#[derive(Debug, Serialize, Deserialize)]
struct PunchPayload {
    node_id: NodeId,
    magic: u64,
}

// ---------------------------------------------------------------------------
// NAT type detection
// ---------------------------------------------------------------------------

/// Tespit edilen NAT tipi.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum NatType {
    /// Public IP — NAT yok, doğrudan erişilebilir.
    Public,
    /// Full Cone NAT — en kolay traverse.
    FullCone,
    /// Restricted Cone — hole punch genellikle çalışır.
    Restricted,
    /// Symmetric NAT — hole punch zor, relay gerekebilir.
    Symmetric,
    /// Belirlenemedi.
    Unknown,
}

/// NAT tipini tespit et (basitleştirilmiş).
/// İki farklı STUN sunucusundan alınan public adresleri karşılaştırır.
pub async fn detect_nat_type(
    socket: &UdpSocket,
    stun1: SocketAddr,
    stun2: SocketAddr,
    node_id: NodeId,
) -> NatType {
    let addr1 = StunProbe::discover(stun1, socket, node_id).await;
    let addr2 = StunProbe::discover(stun2, socket, node_id).await;

    match (addr1, addr2) {
        (Ok(a1), Ok(a2)) => {
            if a1 == a2 {
                // Aynı public adres → Full Cone veya Public.
                let local = socket.local_addr().ok();
                if local.map(|l| l.ip()) == Some(a1.ip()) {
                    info!(nat = "public", "NAT type: public IP");
                    NatType::Public
                } else {
                    info!(nat = "full_cone", "NAT type: full cone");
                    NatType::FullCone
                }
            } else {
                // Farklı public port → Symmetric NAT.
                if a1.ip() == a2.ip() {
                    info!(nat = "restricted", "NAT type: restricted cone");
                    NatType::Restricted
                } else {
                    info!(nat = "symmetric", "NAT type: symmetric (relay gerekebilir)");
                    NatType::Symmetric
                }
            }
        }
        _ => {
            warn!("NAT type detection failed");
            NatType::Unknown
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rendezvous_register_and_lookup() {
        let mut server = RendezvousServer::new();
        let node = NodeId::new();
        let public: SocketAddr = "1.2.3.4:5000".parse().unwrap();
        let local: SocketAddr = "192.168.1.10:5000".parse().unwrap();

        server.register(node, public, local);
        assert_eq!(server.count(), 1);

        let (pub_addr, loc_addr) = server.lookup(node).unwrap();
        assert_eq!(pub_addr, public);
        assert_eq!(loc_addr, local);
    }

    #[test]
    fn rendezvous_not_found() {
        let server = RendezvousServer::new();
        assert!(server.lookup(NodeId::new()).is_none());
    }

    #[test]
    fn rendezvous_unregister() {
        let mut server = RendezvousServer::new();
        let node = NodeId::new();
        server.register(
            node,
            "1.2.3.4:5000".parse().unwrap(),
            "10.0.0.1:5000".parse().unwrap(),
        );
        server.unregister(node);
        assert_eq!(server.count(), 0);
    }

    #[test]
    fn punch_payload_roundtrip() {
        let payload = PunchPayload {
            node_id: NodeId::new(),
            magic: PUNCH_MAGIC,
        };
        let data = serde_json::to_vec(&payload).unwrap();
        let decoded: PunchPayload = serde_json::from_slice(&data).unwrap();
        assert_eq!(decoded.magic, PUNCH_MAGIC);
    }

    #[test]
    fn stun_message_roundtrip() {
        let msg = StunMessage::BindingRequest {
            node_id: NodeId::new(),
        };
        let data = serde_json::to_vec(&msg).unwrap();
        let decoded: StunMessage = serde_json::from_slice(&data).unwrap();
        matches!(decoded, StunMessage::BindingRequest { .. });
    }

    #[test]
    fn nat_types_are_distinct() {
        assert_ne!(NatType::Public, NatType::Symmetric);
        assert_ne!(NatType::FullCone, NatType::Restricted);
    }

    #[tokio::test]
    async fn stun_probe_timeout_on_no_server() {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        // Var olmayan sunucuya istek → timeout.
        let result = StunProbe::discover(
            "127.0.0.1:1".parse().unwrap(), // Muhtemelen dinleyen yok.
            &socket,
            NodeId::new(),
        )
        .await;
        assert!(result.is_err());
    }
}
