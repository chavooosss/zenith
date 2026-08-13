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
use tracing::{debug, info, warn};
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
                    debug!(%peer, "quic inbound bağlantı — handshake başlıyor");
                    let conn = match incoming.await {
                        Ok(c) => c,
                        Err(e) => {
                            // NAT/mTLS teşhisi için görünür seviyede: gelen
                            // bağlantının QUIC/TLS handshake'i neden düştü?
                            warn!(%peer, error = %e, "quic inbound handshake başarısız (mTLS/NAT?)");
                            return;
                        }
                    };
                    debug!(%peer, "quic handshake tamam — bi-stream bekleniyor");
                    // Karşı taraf mesaj kanalı olarak tek bi-stream açar.
                    let (send, recv) = match conn.accept_bi().await {
                        Ok(s) => s,
                        Err(e) => {
                            warn!(%peer, error = %e, "quic bi-stream açılamadı (accept_bi)");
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
        &crate::message::WireMessage::handshake(local_info),
    )
    .await?;
    let reply: crate::message::WireMessage = crate::frame::read_frame(&mut stream).await?;
    let remote_info = match reply {
        crate::message::WireMessage::Handshake { info, .. } => info,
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

    /// Parça okuma yolu QUIC + mTLS üzerinden çalışmalı.
    ///
    /// Asıl mesele bu: parça getirme eskiden düz HTTP'ydi ve hiçbir
    /// yapılandırmayla şifrelenemiyordu. Plain taşımayla yapılan testler
    /// bunun şifreli kanalda da çalıştığını göstermez — bu test onu gösterir.
    #[tokio::test]
    async fn fetch_chunk_over_quic_mtls() {
        use crate::transport::{fetch_chunk, MessageHandler, WireTransport};
        use zenith_core::ChunkKey;

        #[derive(Debug)]
        struct Holder {
            key: ChunkKey,
            data: Vec<u8>,
        }

        #[async_trait::async_trait]
        impl MessageHandler for Holder {
            async fn handle(
                &self,
                _peer: SocketAddr,
                _message: WireMessage,
            ) -> zenith_core::Result<()> {
                Ok(())
            }

            async fn fetch_chunk(&self, key: ChunkKey) -> zenith_core::Result<Option<Vec<u8>>> {
                Ok((key == self.key).then(|| self.data.clone()))
            }
        }

        let tls = dev_tls();
        let secret = "parca-okuma-grid-secret-32-karakterden-uzun";
        let key = ChunkKey::new();
        let data = b"sifreli kanaldan gelen parca".to_vec();

        let endpoint =
            make_server_endpoint("127.0.0.1:0".parse().unwrap(), &tls, Some(secret)).unwrap();
        let server_addr = endpoint.local_addr().unwrap();

        let (_tx, rx) = watch::channel(false);
        let handler: Arc<dyn MessageHandler> = Arc::new(Holder {
            key,
            data: data.clone(),
        });
        tokio::spawn(serve_quic(endpoint, test_info("chunk-srv"), handler, rx));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let transport = WireTransport::quic(&tls, Some(secret)).unwrap();
        assert!(transport.is_encrypted(), "taşıma şifreli olmalı");

        let got = fetch_chunk(server_addr, key, test_info("chunk-cli"), &transport).await;

        assert_eq!(
            got.unwrap(),
            Some(data),
            "parça QUIC/mTLS üzerinden birebir dönmeli"
        );
    }

    /// KV forward da şifreli kanaldan gitmeli.
    ///
    /// Parça okumada olduğu gibi: Plain taşımayla yapılan test bunun QUIC
    /// üzerinde çalıştığını göstermez.
    #[tokio::test]
    async fn forward_kv_over_quic_mtls() {
        use crate::transport::{forward_kv, MessageHandler, WireTransport};

        /// Lider taklidi: gelen komutu kabul eder ve sabit bir index döner.
        #[derive(Debug)]
        struct FakeLeader {
            seen: std::sync::Arc<tokio::sync::Mutex<Vec<Vec<u8>>>>,
        }

        #[async_trait::async_trait]
        impl MessageHandler for FakeLeader {
            async fn handle(
                &self,
                _peer: SocketAddr,
                _message: WireMessage,
            ) -> zenith_core::Result<()> {
                Ok(())
            }

            async fn forward_kv(&self, command: Vec<u8>) -> zenith_core::Result<Option<u64>> {
                self.seen.lock().await.push(command);
                Ok(Some(42))
            }
        }

        let tls = dev_tls();
        let secret = "kv-forward-grid-secret-32-karakterden-uzun";
        let command = b"\x01{\"Put\":{\"key\":\"k\",\"value\":[1,2,3]}}".to_vec();

        let seen = std::sync::Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let endpoint =
            make_server_endpoint("127.0.0.1:0".parse().unwrap(), &tls, Some(secret)).unwrap();
        let server_addr = endpoint.local_addr().unwrap();

        let (_tx, rx) = watch::channel(false);
        let handler: Arc<dyn MessageHandler> = Arc::new(FakeLeader {
            seen: std::sync::Arc::clone(&seen),
        });
        tokio::spawn(serve_quic(endpoint, test_info("kv-srv"), handler, rx));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let transport = WireTransport::quic(&tls, Some(secret)).unwrap();
        let got = forward_kv(
            server_addr,
            command.clone(),
            test_info("kv-cli"),
            &transport,
        )
        .await;

        assert_eq!(got.unwrap(), Some(42), "lider index dönmeli");
        assert_eq!(
            seen.lock().await.as_slice(),
            &[command],
            "komut baytları bozulmadan iletilmeli"
        );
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

    #[tokio::test]
    async fn stun_endpoint_mtls_accepts_and_dials() {
        // nat_traversal yolunun (make_server_endpoint_with_stun) mTLS'li
        // ikili rolü: STUN erişilemez STUN sunucusuyla (public=None) kurulur
        // ama endpoint hem ACCEPT hem CONNECT yapabilmeli. Bu, PC1'in Senaryo
        // B'deki tam kurulumudur — iki-laptop testinde handshake tamamlanmadı,
        // burada mTLS'in bu yolda çalıştığını izole ediyoruz.
        let tls = dev_tls();
        let secret = "nat-yolu-grid-secret-32-karakterden-uzun";
        // Erişilemez STUN adresi — keşif başarısız olur, public=None döner.
        let (endpoint, public) = make_server_endpoint_with_stun(
            "127.0.0.1:0".parse().unwrap(),
            &tls,
            Some(secret),
            &["127.0.0.1:1"], // kimse dinlemiyor → STUN timeout
        )
        .unwrap();
        assert!(public.is_none(), "erişilemez STUN'da public None olmalı");
        let server_addr = endpoint.local_addr().unwrap();

        // 1) Bu endpoint ACCEPT edebilmeli (server rolü).
        let (_tx, rx) = watch::channel(false);
        let handler: Arc<dyn MessageHandler> = Arc::new(DefaultMessageHandler::new());
        let srv_info = test_info("stun-srv");
        let srv_id = srv_info.id;
        tokio::spawn(serve_quic(endpoint.clone(), srv_info, handler, rx));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let client = make_client_endpoint(&tls, Some(secret)).unwrap();
        let r1 = connect_quic(&client, server_addr, "zenith.local", test_info("cli")).await;
        assert!(r1.is_ok(), "STUN endpoint mTLS ile accept etmeli: {r1:?}");

        // 2) Aynı endpoint CONNECT edebilmeli (client rolü — hole punch için).
        let peer_tls = dev_tls();
        let peer_ep =
            make_server_endpoint("127.0.0.1:0".parse().unwrap(), &peer_tls, Some(secret)).unwrap();
        let peer_addr = peer_ep.local_addr().unwrap();
        let (_tx2, rx2) = watch::channel(false);
        let ph: Arc<dyn MessageHandler> = Arc::new(DefaultMessageHandler::new());
        tokio::spawn(serve_quic(peer_ep, test_info("peer-srv"), ph, rx2));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let r2 = connect_quic(
            &endpoint,
            peer_addr,
            "zenith.local",
            test_info("stun-as-client"),
        )
        .await;
        assert!(
            r2.is_ok(),
            "STUN endpoint client olarak da bağlanmalı: {r2:?}"
        );
        let _ = srv_id;
    }
}
