//! Persistent outbound peer connections.
//!
//! Her peer için tek bir uzun ömürlü TCP bağlantısı tutar.
//! `send_wire_message` her çağrıda yeni bağlantı açar — bu modül
//! bağlantıyı yeniden kullanarak handshake flood'ını önler.
//!
//! # Nasıl Çalışır
//!
//! ```text
//! PeerConnManager::send(addr, msg)
//!   ├─ Mevcut bağlantı var mı? → yeniden kullan
//!   ├─ Yok veya kopmuş? → yeni bağlantı aç, handshake yap, cache'le
//!   └─ Gönder başarısız? → bağlantıyı temizle, bir kez yeniden dene
//! ```
//!
//! # Neden Önemli
//!
//! 3 node'lu cluster'da Raft heartbeat + load broadcast + gossip birlikte
//! saniyede onlarca mesaj üretir. Her mesaj için yeni TCP + mTLS handshake
//! açmak:
//! - FD (file descriptor) tüketir
//! - CPU'yu kriptografik el sıkışmalarla yorar
//! - Loglarda yüzlerce "handshake complete" satırı üretir (ZENITH-NET-001)
//!
//! Bu modül her peer için tek bir bağlantı tutarak bu sorunu çözer.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tracing::debug;
use zenith_core::{NodeInfo, Result, ZenithError};
use zenith_security::SecurityContext;

use crate::frame::write_frame;
use crate::message::WireMessage;
use crate::transport::WireTransport;

type BoxWriter = Box<dyn AsyncWrite + Send + Unpin>;

struct PeerConn {
    writer: BoxWriter,
}

impl PeerConn {
    fn new(writer: BoxWriter) -> Self {
        Self { writer }
    }

    async fn send(&mut self, msg: &WireMessage) -> Result<()> {
        write_frame(&mut self.writer, msg).await
    }
}

impl std::fmt::Debug for PeerConn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerConn").finish_non_exhaustive()
    }
}

/// Peer başına persistent outbound bağlantı yöneticisi.
#[derive(Debug)]
pub struct PeerConnManager {
    conns: Mutex<HashMap<SocketAddr, PeerConn>>,
    node_info: NodeInfo,
    transport: WireTransport,
    #[allow(dead_code)]
    security: Option<Arc<SecurityContext>>,
}

impl PeerConnManager {
    #[must_use]
    pub fn new(
        node_info: NodeInfo,
        transport: WireTransport,
        security: Option<Arc<SecurityContext>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            conns: Mutex::new(HashMap::new()),
            node_info,
            transport,
            security,
        })
    }

    pub async fn send(&self, addr: SocketAddr, msg: &WireMessage) -> Result<()> {
        {
            let mut conns = self.conns.lock().await;
            if let Some(conn) = conns.get_mut(&addr) {
                match conn.send(msg).await {
                    Ok(()) => {
                        debug!(%addr, "reused persistent connection");
                        return Ok(());
                    }
                    Err(e) => {
                        debug!(%addr, error = %e, "persistent connection broken, reconnecting");
                        conns.remove(&addr);
                    }
                }
            }
        }

        let mut conn = self.open_conn(addr).await?;
        conn.send(msg).await?;
        self.conns.lock().await.insert(addr, conn);
        debug!(%addr, "new persistent connection cached");

        Ok(())
    }

    pub async fn evict(&self, addr: SocketAddr) {
        if self.conns.lock().await.remove(&addr).is_some() {
            debug!(%addr, "persistent connection evicted");
        }
    }

    pub async fn close_all(&self) {
        let mut conns = self.conns.lock().await;
        let count = conns.len();
        conns.clear();
        debug!(count, "all persistent connections closed");
    }

    pub async fn connection_count(&self) -> usize {
        self.conns.lock().await.len()
    }

    async fn open_conn(&self, addr: SocketAddr) -> Result<PeerConn> {
        match &self.transport {
            WireTransport::Plain => {
                let tcp = TcpStream::connect(addr).await.map_err(|e| {
                    ZenithError::Network(zenith_core::NetworkError::ConnectionFailed {
                        endpoint: addr.to_string(),
                        source: e,
                    })
                })?;
                let (reader, writer) = tokio::io::split(tcp);
                let writer = Box::new(writer) as BoxWriter;
                Self::do_handshake_plain(reader, writer, &self.node_info).await
            }

            WireTransport::Tls(ctx) => {
                let tls =
                    zenith_security::SecureConnector::connect_to(ctx.connector().as_ref(), addr)
                        .await?;
                let (reader, writer) = tokio::io::split(tls);
                let writer = Box::new(writer) as BoxWriter;
                Self::do_handshake_tls(reader, writer, &self.node_info).await
            }

            WireTransport::Quic(q) => {
                // connect_quic app-level handshake'i de yapar. Join stream'i
                // komple writer olarak saklıyoruz — RecvStream canlı kalır,
                // düşürülseydi karşı tarafa STOP_SENDING gider ve sunucunun
                // (örn. Pong) yazma denemeleri bağlantıyı koparırdı.
                let (stream, peer_info) = crate::quic::connect_quic(
                    &q.endpoint,
                    addr,
                    &q.server_name,
                    self.node_info.clone(),
                )
                .await?;
                debug!(peer_id = %peer_info.id, "persistent handshake complete (quic)");
                Ok(PeerConn::new(Box::new(stream) as BoxWriter))
            }
        }
    }

    async fn do_handshake_plain<R>(
        mut reader: R,
        mut writer: BoxWriter,
        info: &NodeInfo,
    ) -> Result<PeerConn>
    where
        R: AsyncRead + Unpin + Send + 'static,
    {
        use crate::frame::read_frame;

        write_frame(&mut writer, &WireMessage::handshake(info.clone())).await?;

        match read_frame(&mut reader).await? {
            WireMessage::Handshake {
                info: peer_info, ..
            } => {
                debug!(peer_id = %peer_info.id, "persistent handshake complete (plain)");
            }
            other => {
                return Err(ZenithError::Network(zenith_core::NetworkError::Protocol(
                    format!("expected handshake response, got {other:?}"),
                )));
            }
        }

        drop(reader);
        Ok(PeerConn::new(writer))
    }

    async fn do_handshake_tls<R>(
        mut reader: R,
        mut writer: BoxWriter,
        info: &NodeInfo,
    ) -> Result<PeerConn>
    where
        R: AsyncRead + Unpin + Send + 'static,
    {
        use crate::frame::read_frame;

        write_frame(&mut writer, &WireMessage::handshake(info.clone())).await?;

        match read_frame(&mut reader).await? {
            WireMessage::Handshake {
                info: peer_info, ..
            } => {
                debug!(peer_id = %peer_info.id, "persistent handshake complete (tls)");
            }
            other => {
                return Err(ZenithError::Network(zenith_core::NetworkError::Protocol(
                    format!("expected handshake response, got {other:?}"),
                )));
            }
        }

        drop(reader);
        Ok(PeerConn::new(writer))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_conn_manager_starts_empty() {
        let info = NodeInfo {
            id: zenith_core::NodeId::new(),
            name: "test".parse().unwrap(),
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            api_port: 0,
            protocol_version: 1,
        };
        let mgr = PeerConnManager::new(info, WireTransport::Plain, None);
        assert!(std::sync::Arc::strong_count(&mgr) == 1);
    }
}
