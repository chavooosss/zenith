//! QUIC transport — quinn üzerinde WireMessage taşıması.
//!
//! TCP transport'la aynı model: bağlantı başına tek bi-directional stream,
//! üzerinde MessagePack framing'li `WireMessage` akışı. quinn stream'leri
//! tokio `AsyncRead`/`AsyncWrite` implement ettiğinden TCP tarafındaki
//! `handle_stream` sunucu döngüsü olduğu gibi yeniden kullanılır.
//!
//! Neden QUIC: UDP tabanlı olduğundan NAT hole punching ile uyumludur —
//! TCP transport'un yapısal olarak yapamadığı şey. TLS 1.3 zorunludur;
//! `TlsMode::Disabled`'da bile bağlantı şifrelidir (self-signed dev cert,
//! doğrulamasız — LAN/dev senaryosu).

use std::net::SocketAddr;
use std::sync::Arc;

use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{ClientConfig, Endpoint, ServerConfig};
use tokio::sync::watch;
use tracing::{debug, info};
use zenith_core::{NetworkError, NodeInfo, Result, ZenithError};
use zenith_security::TlsConfig;

use crate::transport::{handle_stream, MessageHandler};

fn net_err(msg: impl Into<String>) -> ZenithError {
    ZenithError::Network(NetworkError::Protocol(msg.into()))
}

/// QUIC server endpoint'i kurar (UDP soketi `listen_addr`'a bağlanır).
pub fn make_server_endpoint(
    listen_addr: SocketAddr,
    tls: &TlsConfig,
    grid_secret: Option<&str>,
) -> Result<Endpoint> {
    let rustls_config = zenith_security::build_quic_server_config(tls, grid_secret)?;
    let quic_config = QuicServerConfig::try_from(rustls_config.as_ref().clone())
        .map_err(|e| net_err(format!("quic server config: {e}")))?;
    let server_config = ServerConfig::with_crypto(Arc::new(quic_config));
    Endpoint::server(server_config, listen_addr)
        .map_err(|e| net_err(format!("quic endpoint bind {listen_addr}: {e}")))
}

/// STUN ile public adresi keşfeden QUIC server endpoint'i kurar.
///
/// Kritik: STUN, endpoint'in kullanacağı **tam soketin** üstünde yapılır —
/// önce `std::net::UdpSocket` bind edilir, STUN sorgusu o soketten gider,
/// sonra aynı soket quinn'e devredilir. Böylece keşfedilen public adres
/// QUIC trafiği için geçerlidir (NAT mapping aynı 5-tuple'a bağlı).
///
/// STUN başarısızsa (STUN sunucusu erişilemez / NAT yok) endpoint yine
/// kurulur ama public adres `None` döner — LAN/port-forward senaryosu.
pub fn make_server_endpoint_with_stun(
    listen_addr: SocketAddr,
    tls: &TlsConfig,
    grid_secret: Option<&str>,
    stun_servers: &[&str],
) -> Result<(Endpoint, Option<SocketAddr>)> {
    use quinn::{EndpointConfig, ServerConfig as QServerConfig};

    let std_sock = std::net::UdpSocket::bind(listen_addr)
        .map_err(|e| net_err(format!("udp bind {listen_addr}: {e}")))?;

    // STUN keşfi — aynı soket üzerinde, quinn devralmadan önce.
    let public = match crate::stun::discover_first(&std_sock, stun_servers) {
        Ok(addr) => {
            info!(%addr, "STUN: public endpoint keşfedildi (QUIC soketinde)");
            Some(addr)
        }
        Err(e) => {
            debug!(error = %e, "STUN keşfi başarısız — public adres yok (LAN/port-forward)");
            None
        }
    };

    // Soketi blocking-clear yapıp quinn'e ver.
    std_sock
        .set_read_timeout(None)
        .map_err(|e| net_err(format!("udp timeout temizle: {e}")))?;

    let rustls_config = zenith_security::build_quic_server_config(tls, grid_secret)?;
    let quic_config = QuicServerConfig::try_from(rustls_config.as_ref().clone())
        .map_err(|e| net_err(format!("quic server config: {e}")))?;
    let server_config = QServerConfig::with_crypto(Arc::new(quic_config));

    let runtime = quinn::default_runtime().ok_or_else(|| net_err("async runtime yok"))?;
    let mut endpoint = Endpoint::new(
        EndpointConfig::default(),
        Some(server_config),
        std_sock,
        runtime,
    )
    .map_err(|e| net_err(format!("quic endpoint from socket: {e}")))?;

    // Aynı endpoint'i outbound connect için de kullanabilmek üzere client
    // config ata. Hole punching için ŞART: connect ve accept aynı UDP
    // soketinden (aynı NAT mapping) yapılmalı — yoksa advertise edilen
    // public adres ile bağlantının çıktığı adres uyuşmaz.
    let client_rustls = zenith_security::build_quic_client_config(tls, grid_secret)?;
    let client_quic = QuicClientConfig::try_from(client_rustls.as_ref().clone())
        .map_err(|e| net_err(format!("quic client config: {e}")))?;
    endpoint.set_default_client_config(ClientConfig::new(Arc::new(client_quic)));

    Ok((endpoint, public))
}

/// QUIC client endpoint'i kurar (ephemeral UDP portu).
///
/// Aynı endpoint tüm outbound bağlantılar için paylaşılır — NAT traversal
/// için önemli: tek UDP soketi = tek dış (public) adres eşlemesi.
pub fn make_client_endpoint(tls: &TlsConfig, grid_secret: Option<&str>) -> Result<Endpoint> {
    let rustls_config = zenith_security::build_quic_client_config(tls, grid_secret)?;
    let quic_config = QuicClientConfig::try_from(rustls_config.as_ref().clone())
        .map_err(|e| net_err(format!("quic client config: {e}")))?;
    let bind: SocketAddr = "0.0.0.0:0".parse().expect("statik adres");
    let mut endpoint =
        Endpoint::client(bind).map_err(|e| net_err(format!("quic client bind: {e}")))?;
    endpoint.set_default_client_config(ClientConfig::new(Arc::new(quic_config)));
    Ok(endpoint)
}

/// QUIC accept döngüsü — her bağlantının ilk bi-stream'i mesaj kanalıdır.
///
/// TCP `serve` ile aynı sözleşme: handshake → handler'a ilet → mesaj döngüsü.
pub async fn serve_quic(
    endpoint: Endpoint,
    local_info: NodeInfo,
    handler: Arc<dyn MessageHandler>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let listen = endpoint
        .local_addr()
        .map_err(|e| net_err(format!("quic local_addr: {e}")))?;
    info!(%listen, "quic transport listening");

    loop {
        tokio::select! {
            biased;

            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    info!("quic transport shutting down");
                    endpoint.close(0u32.into(), b"shutdown");
                    break;
                }
            }

            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else {
                    // Endpoint kapandı.
                    break;
                };
                let h = Arc::clone(&handler);
                let info = local_info.clone();

                tokio::spawn(async move {
                    let peer = incoming.remote_address();
                    let conn = match incoming.await {
                        Ok(c) => c,
                        Err(e) => {
                            debug!(%peer, error = %e, "quic bağlantısı kurulamadı");
                            return;
                        }
                    };
                    // Karşı taraf mesaj kanalı olarak tek bi-stream açar.
                    let (send, recv) = match conn.accept_bi().await {
                        Ok(s) => s,
                        Err(e) => {
                            debug!(%peer, error = %e, "quic bi-stream açılamadı");
                            return;
                        }
                    };
                    let stream = tokio::io::join(recv, send);
                    if let Err(e) = handle_stream(stream, peer, info, h).await {
                        debug!(%peer, error = %e, "quic connection handler bitti");
                    }
                });
            }
        }
    }

    Ok(())
}

/// QUIC ile peer'a bağlanır, handshake yapar ve mesaj stream'ini döner.
///
/// Dönen stream `AsyncRead + AsyncWrite` — `read_frame`/`write_frame` ile
/// kullanılır. Handshake tamamlanmıştır (bizim `Handshake` gitti, karşı
/// tarafınki okundu).
pub async fn connect_quic(
    endpoint: &Endpoint,
    peer: SocketAddr,
    server_name: &str,
    local_info: NodeInfo,
) -> Result<(
    tokio::io::Join<quinn::RecvStream, quinn::SendStream>,
    NodeInfo,
)> {
    let conn = endpoint
        .connect(peer, server_name)
        .map_err(|e| net_err(format!("quic connect {peer}: {e}")))?
        .await
        .map_err(|e| net_err(format!("quic handshake {peer}: {e}")))?;

    let (send, recv) = conn
        .open_bi()
        .await
        .map_err(|e| net_err(format!("quic open_bi {peer}: {e}")))?;
    let mut stream = tokio::io::join(recv, send);

    // Uygulama seviyesi handshake — TCP ile aynı protokol.
    crate::frame::write_frame(
        &mut stream,
        &crate::message::WireMessage::Handshake { info: local_info },
    )
    .await?;
    let reply: crate::message::WireMessage = crate::frame::read_frame(&mut stream).await?;
    let remote_info = match reply {
        crate::message::WireMessage::Handshake { info } => info,
        other => {
            return Err(net_err(format!("expected handshake, got {other:?}")));
        }
    };
    debug!(%peer, remote_id = %remote_info.id, "quic handshake complete");

    Ok((stream, remote_info))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::WireMessage;
    use crate::transport::DefaultMessageHandler;
    use zenith_core::NodeId;
    use zenith_security::TlsMode;

    fn test_info(name: &str) -> NodeInfo {
        NodeInfo {
            id: NodeId::new(),
            name: name.parse().unwrap(),
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            api_port: 8080,
            protocol_version: 1,
        }
    }

    fn dev_tls() -> TlsConfig {
        TlsConfig {
            mode: TlsMode::Dev,
            server_name: "zenith.local".into(),
        }
    }

    #[tokio::test]
    async fn quic_handshake_and_ping_pong() {
        let tls = dev_tls();
        let server_info = test_info("quic-server");
        let server_id = server_info.id;

        let endpoint = make_server_endpoint("127.0.0.1:0".parse().unwrap(), &tls, None).unwrap();
        let server_addr = endpoint.local_addr().unwrap();
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let handler: Arc<dyn MessageHandler> = Arc::new(DefaultMessageHandler::new());
        tokio::spawn(serve_quic(
            endpoint,
            server_info,
            Arc::clone(&handler),
            shutdown_rx,
        ));

        // Sunucunun dinlemeye geçmesi için kısa bekleme.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let client = make_client_endpoint(&tls, None).unwrap();
        let (mut stream, remote_info) = connect_quic(
            &client,
            server_addr,
            "zenith.local",
            test_info("quic-client"),
        )
        .await
        .expect("quic bağlantısı kurulmalı");
        assert_eq!(
            remote_info.id, server_id,
            "handshake sunucu kimliğini vermeli"
        );

        // Ping → Pong (TCP mesaj döngüsüyle aynı davranış).
        crate::frame::write_frame(
            &mut stream,
            &WireMessage::Ping {
                node_id: NodeId::new(),
                at: 0,
            },
        )
        .await
        .unwrap();
        let reply: WireMessage = crate::frame::read_frame(&mut stream).await.unwrap();
        assert!(
            matches!(reply, WireMessage::Pong { node_id, .. } if node_id == server_id),
            "pong beklenirdi: {reply:?}"
        );
    }

    #[tokio::test]
    async fn quic_disabled_mode_still_encrypts() {
        // TlsMode::Disabled QUIC'te 'şifresiz' anlamına gelemez —
        // self-signed sertifikayla yine de bağlantı kurulmalı.
        let tls = TlsConfig {
            mode: TlsMode::Disabled,
            server_name: "zenith.local".into(),
        };
        let endpoint = make_server_endpoint("127.0.0.1:0".parse().unwrap(), &tls, None).unwrap();
        let server_addr = endpoint.local_addr().unwrap();
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let handler: Arc<dyn MessageHandler> = Arc::new(DefaultMessageHandler::new());
        tokio::spawn(serve_quic(endpoint, test_info("srv"), handler, shutdown_rx));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let client = make_client_endpoint(&tls, None).unwrap();
        let result = connect_quic(&client, server_addr, "zenith.local", test_info("cli")).await;
        assert!(result.is_ok(), "disabled modda da bağlanmalı: {result:?}");
    }

    #[tokio::test]
    async fn mtls_accepts_matching_grid_secret() {
        // Aynı grid secret → aynı CA → karşılıklı doğrulama geçer.
        let tls = dev_tls();
        let secret = "grid-uyeligi-secret-32-karakterden-uzun!";
        let endpoint =
            make_server_endpoint("127.0.0.1:0".parse().unwrap(), &tls, Some(secret)).unwrap();
        let server_addr = endpoint.local_addr().unwrap();
        let (_tx, rx) = watch::channel(false);
        let handler: Arc<dyn MessageHandler> = Arc::new(DefaultMessageHandler::new());
        tokio::spawn(serve_quic(endpoint, test_info("srv"), handler, rx));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let client = make_client_endpoint(&tls, Some(secret)).unwrap();
        let result = connect_quic(&client, server_addr, "zenith.local", test_info("cli")).await;
        assert!(result.is_ok(), "aynı secret bağlanmalı: {result:?}");
    }

    #[tokio::test]
    async fn mtls_rejects_wrong_grid_secret() {
        // Farklı secret → farklı CA → sunucu istemci sertifikasını
        // reddeder (gerçek mTLS kanıtı: secret'ı bilmeyen giremez).
        let tls = dev_tls();
        let endpoint = make_server_endpoint(
            "127.0.0.1:0".parse().unwrap(),
            &tls,
            Some("dogru-grid-secret-cok-uzun-key!!"),
        )
        .unwrap();
        let server_addr = endpoint.local_addr().unwrap();
        let (_tx, rx) = watch::channel(false);
        let handler: Arc<dyn MessageHandler> = Arc::new(DefaultMessageHandler::new());
        tokio::spawn(serve_quic(endpoint, test_info("srv"), handler, rx));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let client = make_client_endpoint(&tls, Some("yanlis-secret-farkli-ca-key!!")).unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            connect_quic(&client, server_addr, "zenith.local", test_info("cli")),
        )
        .await;
        // Timeout ya da hata — her ikisi de "bağlanamadı" demektir.
        let rejected = matches!(result, Ok(Err(_)) | Err(_));
        assert!(rejected, "yanlış secret reddedilmeliydi: {result:?}");
    }
}
