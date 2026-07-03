//! RFC 5389 STUN istemcisi — public (reflexive) adres keşfi.
//!
//! NAT arkasındaki bir node, dış dünyadaki adresini (public IP:port)
//! bilemez. STUN sunucusuna bir Binding Request yollar; sunucu paketi
//! hangi kaynak adresten gördüyse onu XOR-MAPPED-ADDRESS olarak geri döner.
//!
//! Önceki `nat_traversal.rs`'teki "STUN" custom JSON'du ve sunucu olarak
//! bir Zenith node gerektiriyordu. Bu modül gerçek RFC 5389 konuşur:
//! `stun.l.google.com:19302` gibi herkese açık STUN sunucuları kullanılır.
//!
//! Kritik: keşif, QUIC'in kullanacağı **aynı UDP soketinde** yapılmalı.
//! Farklı sokette yapılırsa (özellikle symmetric NAT'ta) mapping farklı olur
//! ve keşfedilen adres QUIC trafiği için geçersiz kalır.

use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::time::Duration;

use tracing::debug;

/// STUN magic cookie (RFC 5389).
const MAGIC_COOKIE: u32 = 0x2112_A442;

/// Binding Request mesaj tipi.
const BINDING_REQUEST: u16 = 0x0001;
/// Binding Success Response mesaj tipi.
const BINDING_SUCCESS: u16 = 0x0101;

/// XOR-MAPPED-ADDRESS attribute tipi.
const ATTR_XOR_MAPPED_ADDRESS: u16 = 0x0020;
/// MAPPED-ADDRESS attribute tipi (eski, XOR'suz — fallback).
const ATTR_MAPPED_ADDRESS: u16 = 0x0001;

/// Varsayılan herkese açık STUN sunucuları (sırayla denenir).
pub const DEFAULT_STUN_SERVERS: &[&str] = &[
    "stun.l.google.com:19302",
    "stun1.l.google.com:19302",
    "stun.cloudflare.com:3478",
];

/// 20 baytlık STUN başlığı + rastgele transaction ID'li Binding Request kurar.
fn build_binding_request(txid: &[u8; 12]) -> [u8; 20] {
    let mut pkt = [0u8; 20];
    pkt[0..2].copy_from_slice(&BINDING_REQUEST.to_be_bytes());
    pkt[2..4].copy_from_slice(&0u16.to_be_bytes()); // message length = 0 (attr yok)
    pkt[4..8].copy_from_slice(&MAGIC_COOKIE.to_be_bytes());
    pkt[8..20].copy_from_slice(txid);
    pkt
}

/// Yanıttan XOR-MAPPED-ADDRESS (veya fallback MAPPED-ADDRESS) çözer.
fn parse_mapped_address(resp: &[u8], txid: &[u8; 12]) -> Option<SocketAddr> {
    if resp.len() < 20 {
        return None;
    }
    let msg_type = u16::from_be_bytes([resp[0], resp[1]]);
    if msg_type != BINDING_SUCCESS {
        return None;
    }
    let msg_len = u16::from_be_bytes([resp[2], resp[3]]) as usize;
    // Transaction ID doğrula (yanıtın bize ait olduğunu garantiler).
    if &resp[8..20] != txid {
        return None;
    }

    let mut i = 20;
    let end = (20 + msg_len).min(resp.len());
    while i + 4 <= end {
        let attr_type = u16::from_be_bytes([resp[i], resp[i + 1]]);
        let attr_len = u16::from_be_bytes([resp[i + 2], resp[i + 3]]) as usize;
        let val_start = i + 4;
        let val_end = val_start + attr_len;
        if val_end > resp.len() {
            break;
        }
        let val = &resp[val_start..val_end];

        if attr_type == ATTR_XOR_MAPPED_ADDRESS && val.len() >= 8 {
            // family(1) reserved(1) x-port(2) x-addr(4/16)
            let xport = u16::from_be_bytes([val[2], val[3]]);
            let port = xport ^ (MAGIC_COOKIE >> 16) as u16;
            let xaddr = u32::from_be_bytes([val[4], val[5], val[6], val[7]]);
            let addr = xaddr ^ MAGIC_COOKIE;
            return Some(SocketAddr::from((addr.to_be_bytes(), port)));
        }
        if attr_type == ATTR_MAPPED_ADDRESS && val.len() >= 8 {
            let port = u16::from_be_bytes([val[2], val[3]]);
            let addr = u32::from_be_bytes([val[4], val[5], val[6], val[7]]);
            return Some(SocketAddr::from((addr.to_be_bytes(), port)));
        }

        // Attribute'lar 4 bayta hizalı (padding).
        i = val_end + ((4 - attr_len % 4) % 4);
    }
    None
}

/// Verilen (blocking) UDP soketinden public adresi keşfeder.
///
/// Sokette STUN paketi gönderip yanıtı bekler; yanıt hedefe eşleşmiyorsa
/// (başka bir peer paketi olabilir) birkaç kez tekrar okur. Keşif başarılı
/// olduğunda soket QUIC'e devredilebilir — NAT mapping korunur.
pub fn discover_on_socket(socket: &UdpSocket, stun_server: SocketAddr) -> io::Result<SocketAddr> {
    let txid: [u8; 12] = rand_txid();
    let req = build_binding_request(&txid);
    socket.set_read_timeout(Some(Duration::from_secs(3)))?;
    socket.send_to(&req, stun_server)?;

    let mut buf = [0u8; 512];
    // STUN yanıtı gelene kadar (en fazla birkaç paket) oku.
    for _ in 0..5 {
        let (n, from) = socket.recv_from(&mut buf)?;
        if from.ip() != stun_server.ip() {
            continue; // STUN sunucusundan değil — atla.
        }
        if let Some(public) = parse_mapped_address(&buf[..n], &txid) {
            debug!(%public, %stun_server, "STUN: public endpoint keşfedildi");
            return Ok(public);
        }
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "STUN yanıtında geçerli mapped address yok",
    ))
}

/// Sunucu listesini sırayla dener; ilk başarılı yanıtı döner.
pub fn discover_first(socket: &UdpSocket, servers: &[&str]) -> io::Result<SocketAddr> {
    let mut last_err = io::Error::new(io::ErrorKind::NotFound, "hiç STUN sunucusu denenmedi");
    for server in servers {
        // DNS çözümü (birden çok A kaydı olabilir — ilkini al).
        match std::net::ToSocketAddrs::to_socket_addrs(server) {
            Ok(mut addrs) => {
                if let Some(addr) = addrs.next() {
                    match discover_on_socket(socket, addr) {
                        Ok(public) => return Ok(public),
                        Err(e) => last_err = e,
                    }
                }
            }
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
}

/// Kriptografik olmayan ama yeterince rastgele transaction ID.
fn rand_txid() -> [u8; 12] {
    let mut id = [0u8; 12];
    // getrandom zaten workspace'te (zenith-security üzerinden) — ama burada
    // basit tutup sistem entropi kaynağını doğrudan kullanıyoruz.
    if getrandom::getrandom(&mut id).is_err() {
        // Fallback: zaman tabanlı (STUN için yeterli — sadece eşleştirme).
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        id.copy_from_slice(&nanos.to_le_bytes()[..12]);
    }
    id
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_request_has_magic_cookie() {
        let txid = [7u8; 12];
        let pkt = build_binding_request(&txid);
        assert_eq!(u16::from_be_bytes([pkt[0], pkt[1]]), BINDING_REQUEST);
        assert_eq!(
            u32::from_be_bytes([pkt[4], pkt[5], pkt[6], pkt[7]]),
            MAGIC_COOKIE
        );
        assert_eq!(&pkt[8..20], &txid);
    }

    #[test]
    fn parses_xor_mapped_address() {
        // Elle kurulmuş bir Binding Success yanıtı: public 203.0.113.5:51234.
        let txid = [1u8; 12];
        let public = SocketAddr::from(([203, 0, 113, 5], 51234));
        let SocketAddr::V4(v4) = public else {
            unreachable!()
        };
        let xport = v4.port() ^ (MAGIC_COOKIE >> 16) as u16;
        let xaddr = u32::from_be_bytes(v4.ip().octets()) ^ MAGIC_COOKIE;

        let mut resp = Vec::new();
        resp.extend_from_slice(&BINDING_SUCCESS.to_be_bytes());
        resp.extend_from_slice(&12u16.to_be_bytes()); // attr uzunluğu (4 başlık + 8 değer)
        resp.extend_from_slice(&MAGIC_COOKIE.to_be_bytes());
        resp.extend_from_slice(&txid);
        // XOR-MAPPED-ADDRESS attribute
        resp.extend_from_slice(&ATTR_XOR_MAPPED_ADDRESS.to_be_bytes());
        resp.extend_from_slice(&8u16.to_be_bytes());
        resp.push(0); // reserved
        resp.push(0x01); // family IPv4
        resp.extend_from_slice(&xport.to_be_bytes());
        resp.extend_from_slice(&xaddr.to_be_bytes());

        let parsed = parse_mapped_address(&resp, &txid);
        assert_eq!(parsed, Some(public));
    }

    #[test]
    fn rejects_wrong_transaction_id() {
        let resp = {
            let mut r = vec![0u8; 20];
            r[0..2].copy_from_slice(&BINDING_SUCCESS.to_be_bytes());
            r[4..8].copy_from_slice(&MAGIC_COOKIE.to_be_bytes());
            r[8..20].copy_from_slice(&[9u8; 12]);
            r
        };
        // Beklediğimiz txid farklı → reddedilmeli.
        assert_eq!(parse_mapped_address(&resp, &[1u8; 12]), None);
    }
}
