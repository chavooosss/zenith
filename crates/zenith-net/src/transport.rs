//! TCP/TLS listener and framed message handling.
//transport.rs

use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::io::{split, AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tracing::{debug, info, warn};
use zenith_core::{now_epoch_millis, ChunkKey, NetworkError, NodeInfo, Result, ZenithError};
use zenith_security::SecurityContext;
use zenith_system::SystemMetrics;

use crate::frame::{read_frame, write_frame};
use crate::message::WireMessage;

/// QUIC transport durumu — `WireTransport::Quic` içinde Box'lanır (enum
/// varyantları arası boyut farkını önlemek için).
#[derive(Debug, Clone)]
pub struct QuicTransport {
    /// Paylaşılan client endpoint: tüm outbound bağlantılar aynı UDP
    /// soketinden çıkar (tek public adres eşlemesi — NAT traversal için önemli).
    pub endpoint: quinn::Endpoint,
    pub server_name: String,
    pub tls: zenith_security::TlsConfig,
    /// Grid secret — verilirse gerçek mTLS (secret'tan türetilen CA ile
    /// karşılıklı sertifika doğrulaması). Sunucu tarafı serve_quic'e bunu
    /// geçirir; istemci endpoint'i zaten bununla kuruldu.
    pub grid_secret: Option<String>,
}

/// Peer wire transport mode.
#[derive(Debug, Clone)]
pub enum WireTransport {
    Plain,
    Tls(Arc<SecurityContext>),
    /// QUIC — UDP tabanlı, her zaman şifreli (TLS 1.3). NAT hole punching
    /// ile uyumlu tek taşıma.
    Quic(Box<QuicTransport>),
}

impl WireTransport {
    #[must_use]
    pub fn is_tls(&self) -> bool {
        matches!(self, Self::Tls(_))
    }

    /// Şifreli mi? (TLS veya QUIC — QUIC her zaman şifrelidir.)
    #[must_use]
    pub fn is_encrypted(&self) -> bool {
        !matches!(self, Self::Plain)
    }

    #[must_use]
    pub fn is_quic(&self) -> bool {
        matches!(self, Self::Quic { .. })
    }

    #[must_use]
    pub fn from_security(security: Option<Arc<SecurityContext>>) -> Self {
        security.map_or(Self::Plain, Self::Tls)
    }

    /// QUIC transport kurar: paylaşılan client endpoint + TLS config.
    ///
    /// `grid_secret` verilirse istemci endpoint'i gerçek mTLS ile kurulur
    /// (secret'tan türetilen CA'ya karşı sunucu doğrulaması + kendi istemci
    /// sertifikamız). Sunucu tarafı için secret `Quic` varyantında taşınır.
    pub fn quic(tls: &zenith_security::TlsConfig, grid_secret: Option<&str>) -> Result<Self> {
        let endpoint = crate::quic::make_client_endpoint(tls, grid_secret)?;
        Ok(Self::Quic(Box::new(QuicTransport {
            endpoint,
            server_name: tls.server_name.clone(),
            tls: tls.clone(),
            grid_secret: grid_secret.map(str::to_owned),
        })))
    }

    /// Hazır bir endpoint ile QUIC transport kurar — NAT traversal için.
    ///
    /// STUN'la kurulmuş (server+client config'li) endpoint hem accept hem
    /// connect için kullanılır. Böylece outbound bağlantılar advertise edilen
    /// public adresle aynı NAT mapping'inden çıkar — hole punching çalışır.
    pub fn quic_with_endpoint(
        endpoint: quinn::Endpoint,
        tls: &zenith_security::TlsConfig,
        grid_secret: Option<&str>,
    ) -> Self {
        Self::Quic(Box::new(QuicTransport {
            endpoint,
            server_name: tls.server_name.clone(),
            tls: tls.clone(),
            grid_secret: grid_secret.map(str::to_owned),
        }))
    }
}

/// Handles inbound wire messages from peers.
#[async_trait]
pub trait MessageHandler: Send + Sync + std::fmt::Debug {
    async fn handle(&self, peer: SocketAddr, message: WireMessage) -> Result<()>;

    /// Peer bir parça istediğinde (`ChunkRequest`) çağrılır.
    ///
    /// `Ok(None)` = bu handler'da parça yok. Varsayılan davranış budur, çünkü
    /// handler'ların çoğunun (raft, anahtar, görev) depoya erişimi yok. Parça
    /// deposuna erişen handler bunu override eder.
    async fn fetch_chunk(&self, _key: ChunkKey) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }

    /// Peer "şu parçalar sende var mı?" diye sorduğunda çağrılır.
    ///
    /// Sorulanlardan sahip olunanları döner. Varsayılan boş liste — parça
    /// deposuna erişimi olmayan handler'lar için doğru cevap budur.
    async fn have_chunks(&self, _keys: Vec<ChunkKey>) -> Result<Vec<ChunkKey>> {
        Ok(Vec::new())
    }

    /// Peer bir KV yazmasını lidere iletmek istediğinde (`KvForward`) çağrılır.
    ///
    /// `Ok(Some(index))` = kabul edildi, raft'a propose edildi.
    /// `Ok(None)` = bu node lider değil (ya da consensus'a bağlı değil);
    /// çağıran sıradaki peer'ı denemeli. Varsayılan davranış budur.
    ///
    /// `command` opaque — `KvCommand::encode()` çıktısı.
    async fn forward_kv(&self, _command: Vec<u8>) -> Result<Option<u64>> {
        Ok(None)
    }
}

/// Logs inbound messages.
#[derive(Debug)]
pub struct DefaultMessageHandler;

impl DefaultMessageHandler {
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl Default for DefaultMessageHandler {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl MessageHandler for DefaultMessageHandler {
    async fn handle(&self, peer: SocketAddr, message: WireMessage) -> Result<()> {
        match &message {
            WireMessage::Ping { node_id, at } => {
                debug!(%peer, %node_id, at, "ping received");
            }

            WireMessage::Pong { node_id, at } => {
                debug!(%peer, %node_id, at, "pong received");
            }

            WireMessage::ChunkPush { key, size, .. } => {
                debug!(%peer, %key, %size, "chunk push received");
            }
            WireMessage::ChunkPushAck { key, error } => {
                debug!(%peer, %key, ?error, "chunk push ack received");
            }
            WireMessage::ChunkRequest { key, from } => {
                debug!(%peer, %key, %from, "chunk request received");
            }
            WireMessage::ChunkResponse { key, error, .. } => {
                debug!(%peer, %key, ?error, "chunk response received");
            }
            WireMessage::KvForward { from, command } => {
                debug!(%peer, %from, bytes = command.len(), "kv forward received (no handler registered)");
            }
            WireMessage::KvForwardResponse { index, error } => {
                debug!(%peer, ?index, ?error, "kv forward response received");
            }
            WireMessage::ChunkHaveRequest { from, keys } => {
                debug!(%peer, %from, sorulan = keys.len(), "parça varlık sorgusu (handler yok)");
            }
            WireMessage::ChunkHaveResponse { present } => {
                debug!(%peer, mevcut = present.len(), "parça varlık yanıtı");
            }
            WireMessage::RaftConsensus { from, payload } => {
                debug!(%peer, %from, bytes = payload.len(), "raft consensus message received (no handler registered)");
            }
            WireMessage::KeyRequest { from } => {
                debug!(%peer, %from, "key request received (no handler registered)");
            }
            WireMessage::KeyResponse { from, key_bytes } => {
                debug!(%peer, %from, bytes = key_bytes.len(), "key response received (no handler registered)");
            }
            WireMessage::NodeLoadBroadcast { from, .. } => {
                debug!(%peer, %from, "node load broadcast received (no handler registered)");
            }
            WireMessage::TaskAssign { from, .. } => {
                debug!(%peer, %from, "task assign received (no handler registered)");
            }
            WireMessage::TaskResultMsg { .. } => {
                debug!(%peer, "task result received (no handler registered)");
            }
            WireMessage::TaskStateGossip { from, .. } => {
                debug!(%peer, %from, "task state gossip received (no handler registered)");
            }
            WireMessage::AntiEntropyDigest { from, .. } => {
                debug!(%peer, %from, "anti-entropy digest received (no handler registered)");
            }
            WireMessage::AntiEntropySync { from, .. } => {
                debug!(%peer, %from, "anti-entropy sync received (no handler registered)");
            }
            WireMessage::Handshake { .. } => {
                // Loop'a ulaşamaz.
            }
        }

        Ok(())
    }
}

/// Serves peer connections until shutdown.
pub async fn serve(
    listen_addr: SocketAddr,
    local_info: NodeInfo,
    transport: WireTransport,
    handler: Arc<dyn MessageHandler>,
    metrics: Option<Arc<SystemMetrics>>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let listener = TcpListener::bind(listen_addr).await.map_err(|e| {
        ZenithError::Network(NetworkError::ConnectionFailed {
            endpoint: listen_addr.to_string(),
            source: e,
        })
    })?;

    match &transport {
        WireTransport::Plain => {
            info!(%listen_addr, "tcp transport listening");
        }

        WireTransport::Tls(_) => {
            info!(%listen_addr, "tls transport listening");
        }

        WireTransport::Quic(_) => {
            // QUIC kendi accept döngüsünü kullanır (quic::serve_quic).
            return Err(ZenithError::Network(NetworkError::Protocol(
                "quic transport requires serve_quic, not tcp serve".into(),
            )));
        }
    }

    loop {
        tokio::select! {
            biased;

            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    info!("transport shutting down");
                    break;
                }
            }

            accept = listener.accept() => {
                match accept {
                    Ok((stream, peer)) => {
                        let h = Arc::clone(&handler);
                        let info = local_info.clone();
                        let m = metrics.clone();
                        let t = transport.clone();

                        tokio::spawn(async move {
                            if let Some(metrics) = &m {
                                metrics.inc_active_connections();
                            }

                            let result =
                                accept_and_serve(
                                    stream,
                                    peer,
                                    info,
                                    t,
                                    h,
                                )
                                .await;

                            if let Some(metrics) = &m {
                                metrics.dec_active_connections();
                            }

                            if let Err(e) = result {
                                let msg = format!("{e}");
                                // Fire-and-forget bağlantılar (gossip, load broadcast, seed connect)
                                // mesaj gönderdikten sonra bağlantıyı kapatır. Alıcı tarafta
                                // frame okuma EOF alır — bu normal davranış, WARN değil.
                                if msg.contains("connection closed")
                                    || msg.contains("Connection reset")
                                    || msg.contains("broken pipe")
                                    || msg.contains("eof")
                                    || msg.contains("EOF")
                                    || msg.contains("framing error")
                                {
                                    debug!(
                                        %peer,
                                        "connection closed (fire-and-forget)"
                                    );
                                } else {
                                    warn!(
                                        %peer,
                                        error = %e,
                                        "connection handler failed"
                                    );
                                }
                            }
                        });
                    }

                    Err(e) => {
                        warn!(error = %e, "accept failed");
                    }
                }
            }
        }
    }

    Ok(())
}

async fn accept_and_serve(
    tcp: TcpStream,
    peer: SocketAddr,
    local_info: NodeInfo,
    transport: WireTransport,
    handler: Arc<dyn MessageHandler>,
) -> Result<()> {
    match transport {
        WireTransport::Plain => handle_stream(tcp, peer, local_info, handler).await,

        WireTransport::Tls(ctx) => {
            let tls = zenith_security::SecureAcceptor::accept(ctx.acceptor().as_ref(), tcp).await?;

            handle_stream(tls, peer, local_info, handler).await
        }

        WireTransport::Quic(_) => Err(ZenithError::Network(NetworkError::Protocol(
            "quic transport does not accept tcp connections".into(),
        ))),
    }
}

pub(crate) async fn handle_stream<S>(
    stream: S,
    peer: SocketAddr,
    local_info: NodeInfo,
    handler: Arc<dyn MessageHandler>,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut reader, mut writer) = split(stream);

    // Handshake exactly once.
    // Yetenek bilgisi de el sıkışmada gelir ve handler'a AYNEN aktarılır:
    // düşerse peer registry'de capability boş kalır ve node learner sayılır.
    let (peer_info, peer_capability) = match read_frame(&mut reader).await? {
        WireMessage::Handshake { info, capability } => (info, capability),

        other => {
            return Err(ZenithError::Network(NetworkError::Protocol(format!(
                "expected handshake, got {other:?}"
            ))));
        }
    };

    write_frame(&mut writer, &WireMessage::handshake(local_info.clone())).await?;

    info!(
        %peer,
        peer_id = %peer_info.id,
        "handshake complete"
    );

    // Handshake'i handler'a ilet — gelen peer'ın registry'ye kaydı ve
    // PeerDiscovered yayını burada tetiklenir. Bu olmadan PeerLost sonrası
    // geri dönen bir node (UDP discovery'siz ortamda: seed/NAT) bir daha
    // asla peer listesine giremiyordu → Raft election livelock.
    if let Err(e) = handler
        .handle(
            peer,
            WireMessage::Handshake {
                info: peer_info.clone(),
                capability: peer_capability.clone(),
            },
        )
        .await
    {
        warn!(%peer, error = %e, "handshake handler hatası");
    }

    loop {
        let message: WireMessage = read_frame(&mut reader).await?;

        match &message {
            WireMessage::Ping { .. } => {
                write_frame(
                    &mut writer,
                    &WireMessage::Pong {
                        node_id: local_info.id,
                        at: now_epoch_millis(),
                    },
                )
                .await?;
            }

            WireMessage::Pong { .. } => {}

            WireMessage::ChunkPush { key, .. } => {
                // Handler chunk'ı işler; sonucu ack olarak gönder.
                let ack = match handler.handle(peer, message.clone()).await {
                    Ok(()) => WireMessage::ChunkPushAck {
                        key: *key,
                        error: None,
                    },
                    Err(e) => WireMessage::ChunkPushAck {
                        key: *key,
                        error: Some(e.to_string()),
                    },
                };
                write_frame(&mut writer, &ack).await?;
                continue;
            }

            WireMessage::ChunkRequest { key, from } => {
                debug!(%peer, %key, %from, "chunk request received");
                let resp = build_chunk_response(handler.as_ref(), *key).await;
                write_frame(&mut writer, &resp).await?;
                continue;
            }

            WireMessage::KvForward { from, command } => {
                debug!(%peer, %from, bytes = command.len(), "kv forward received");
                let resp = build_kv_forward_response(handler.as_ref(), command.clone()).await;
                write_frame(&mut writer, &resp).await?;
                continue;
            }

            WireMessage::ChunkHaveRequest { from, keys } => {
                debug!(%peer, %from, sorulan = keys.len(), "parça varlık sorgusu");
                let present = handler.have_chunks(keys.clone()).await.unwrap_or_else(|e| {
                    warn!(%peer, error = %e, "parça varlık sorgusu başarısız");
                    Vec::new()
                });
                write_frame(&mut writer, &WireMessage::ChunkHaveResponse { present }).await?;
                continue;
            }

            WireMessage::ChunkPushAck { key, error } => {
                if let Some(e) = error {
                    warn!(%peer, %key, error = %e, "chunk push rejected by peer");
                } else {
                    debug!(%peer, %key, "chunk push acknowledged");
                }
            }

            // Yanıt mesajları; istemci tarafında okunur. Sunucu döngüsüne
            // gelmeleri protokol hatası anlamına gelir ama bağlantıyı
            // düşürmeye değmez.
            WireMessage::ChunkResponse { key, .. } => {
                warn!(%peer, %key, "sunucu döngüsünde beklenmeyen chunk response");
            }

            WireMessage::KvForwardResponse { .. } => {
                warn!(%peer, "sunucu döngüsünde beklenmeyen kv forward response");
            }

            WireMessage::ChunkHaveResponse { .. } => {
                warn!(%peer, "sunucu döngüsünde beklenmeyen parça varlık yanıtı");
            }

            WireMessage::RaftConsensus { .. } => {
                // Handler'a ilet — consensus_transport bunu yakalar.
            }

            WireMessage::KeyRequest { .. } | WireMessage::KeyResponse { .. } => {
                // Handler'a ilet — key_transport bunu yakalar.
            }

            WireMessage::NodeLoadBroadcast { .. } => {
                // Handler'a ilet — cluster_registry bunu yakalar.
            }

            WireMessage::TaskAssign { .. } | WireMessage::TaskResultMsg { .. } => {
                // Handler'a ilet — task_executor bunu yakalar.
            }

            WireMessage::TaskStateGossip { .. } => {
                // Handler'a ilet — key_transport bunu yakalar.
            }

            WireMessage::AntiEntropyDigest { .. } | WireMessage::AntiEntropySync { .. } => {
                // Handler'a ilet — key_transport bunu yakalar.
            }

            WireMessage::Handshake { .. } => {
                return Err(ZenithError::Network(NetworkError::Protocol(
                    "unexpected handshake in message loop".into(),
                )));
            }
        }

        handler.handle(peer, message).await?;
    }
}

async fn open_client_stream(peer: SocketAddr, transport: &WireTransport) -> Result<ClientStream> {
    match transport {
        WireTransport::Plain => {
            let tcp = TcpStream::connect(peer).await.map_err(|e| {
                ZenithError::Network(NetworkError::ConnectionFailed {
                    endpoint: peer.to_string(),
                    source: e,
                })
            })?;

            Ok(ClientStream::Plain(tcp))
        }

        WireTransport::Tls(ctx) => {
            let tls = zenith_security::SecureConnector::connect_to(ctx.connector().as_ref(), peer)
                .await?;

            Ok(ClientStream::Tls(Box::new(tls)))
        }

        WireTransport::Quic(q) => {
            let conn = q
                .endpoint
                .connect(peer, &q.server_name)
                .map_err(|e| {
                    ZenithError::Network(NetworkError::Protocol(format!(
                        "quic connect {peer}: {e}"
                    )))
                })?
                .await
                .map_err(|e| {
                    ZenithError::Network(NetworkError::Protocol(format!(
                        "quic handshake {peer}: {e}"
                    )))
                })?;
            let (send, recv) = conn.open_bi().await.map_err(|e| {
                ZenithError::Network(NetworkError::Protocol(format!("quic open_bi {peer}: {e}")))
            })?;
            Ok(ClientStream::Quic(Box::new(tokio::io::join(recv, send))))
        }
    }
}

enum ClientStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
    Quic(Box<tokio::io::Join<quinn::RecvStream, quinn::SendStream>>),
}

async fn handshake_on_stream<S>(stream: S, info: NodeInfo) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut reader, mut writer) = split(stream);

    // Client writes first.
    write_frame(&mut writer, &WireMessage::handshake(info)).await?;

    match read_frame(&mut reader).await? {
        WireMessage::Handshake { .. } => Ok(()),

        other => Err(ZenithError::Network(NetworkError::Protocol(format!(
            "expected handshake response, got {other:?}"
        )))),
    }
}

/// Opens a connection and performs handshake.
pub async fn connect_handshake(
    peer: SocketAddr,
    info: NodeInfo,
    transport: &WireTransport,
) -> Result<()> {
    match open_client_stream(peer, transport).await? {
        ClientStream::Plain(s) => handshake_on_stream(s, info).await,

        ClientStream::Tls(s) => handshake_on_stream(*s, info).await,

        ClientStream::Quic(s) => handshake_on_stream(*s, info).await,
    }
}

/// Sends ping and expects pong.
pub async fn ping(
    peer: SocketAddr,
    node_id: zenith_core::NodeId,
    transport: &WireTransport,
) -> Result<()> {
    let stream = open_client_stream(peer, transport).await?;

    match stream {
        ClientStream::Plain(s) => ping_on_stream(s, node_id).await,

        ClientStream::Tls(s) => ping_on_stream(*s, node_id).await,

        ClientStream::Quic(s) => ping_on_stream(*s, node_id).await,
    }
}

async fn ping_on_stream<S>(stream: S, node_id: zenith_core::NodeId) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let local_info = NodeInfo {
        id: node_id,
        name: "ping".parse().expect("static node name"),
        listen_addr: "0.0.0.0:0".parse().expect("static addr"),
        api_port: 0,
        protocol_version: 1,
    };

    let (mut reader, mut writer) = split(stream);

    // Handshake first.
    write_frame(&mut writer, &WireMessage::handshake(local_info)).await?;

    let response: WireMessage = read_frame(&mut reader).await?;

    match response {
        WireMessage::Handshake { .. } => {}

        other => {
            return Err(ZenithError::Network(NetworkError::Protocol(format!(
                "expected handshake response, got {other:?}"
            ))));
        }
    }

    // Ping after handshake.
    write_frame(
        &mut writer,
        &WireMessage::Ping {
            node_id,
            at: now_epoch_millis(),
        },
    )
    .await?;

    let response: WireMessage = read_frame(&mut reader).await?;

    match response {
        WireMessage::Pong { .. } => Ok(()),

        other => Err(ZenithError::Network(NetworkError::Protocol(format!(
            "expected pong, got {other:?}"
        )))),
    }
}

/// Tek bir `WireMessage`'ı peer'a gönderir (ACK beklenmez).
///
/// Raft gibi kendi retry mekanizması olan protokoller için uygundur.
/// Bağlantı açılamazsa veya yazma başarısız olursa hata loglanır ama panic olmaz.
pub async fn send_wire_message(
    peer: SocketAddr,
    node_info: NodeInfo,
    message: WireMessage,
    transport: &WireTransport,
) -> Result<()> {
    let stream = open_client_stream(peer, transport).await?;
    match stream {
        ClientStream::Plain(s) => send_wire_message_on_stream(s, node_info, message).await,
        ClientStream::Tls(s) => send_wire_message_on_stream(*s, node_info, message).await,
        ClientStream::Quic(s) => send_wire_message_on_stream(*s, node_info, message).await,
    }
}

async fn send_wire_message_on_stream<S>(
    stream: S,
    node_info: NodeInfo,
    message: WireMessage,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut reader, mut writer) = split(stream);

    // Handshake.
    write_frame(&mut writer, &WireMessage::handshake(node_info)).await?;
    match read_frame(&mut reader).await? {
        WireMessage::Handshake { .. } => {}
        other => {
            return Err(ZenithError::Network(NetworkError::Protocol(format!(
                "expected handshake, got {other:?}"
            ))))
        }
    }

    write_frame(&mut writer, &message).await?;
    Ok(())
}

/// Bir chunk'ı peer'a push eder ve ACK bekler.
pub async fn push_chunk(
    peer: SocketAddr,
    key: zenith_core::ChunkKey,
    data: bytes::Bytes,
    node_info: NodeInfo,
    transport: &WireTransport,
) -> Result<()> {
    let stream = open_client_stream(peer, transport).await?;
    match stream {
        ClientStream::Plain(s) => push_chunk_on_stream(s, key, data, node_info).await,
        ClientStream::Tls(s) => push_chunk_on_stream(*s, key, data, node_info).await,
        ClientStream::Quic(s) => push_chunk_on_stream(*s, key, data, node_info).await,
    }
}

async fn push_chunk_on_stream<S>(
    stream: S,
    key: zenith_core::ChunkKey,
    data: bytes::Bytes,
    node_info: NodeInfo,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut reader, mut writer) = split(stream);

    // Handshake.
    write_frame(&mut writer, &WireMessage::handshake(node_info)).await?;
    match read_frame(&mut reader).await? {
        WireMessage::Handshake { .. } => {}
        other => {
            return Err(ZenithError::Network(NetworkError::Protocol(format!(
                "expected handshake response, got {other:?}"
            ))))
        }
    }

    // Chunk'ı gönder.
    write_frame(&mut writer, &WireMessage::chunk_push(key, data)).await?;

    // ACK bekle.
    match read_frame(&mut reader).await? {
        WireMessage::ChunkPushAck { error: None, .. } => Ok(()),
        WireMessage::ChunkPushAck { error: Some(e), .. } => Err(ZenithError::Network(
            NetworkError::Protocol(format!("chunk push rejected: {e}")),
        )),
        other => Err(ZenithError::Network(NetworkError::Protocol(format!(
            "expected chunk push ack, got {other:?}"
        )))),
    }
}

/// Bir chunk'ı peer'dan ister ve yanıtı döndürür.
///
/// `push_chunk`'ın okuma yönündeki eşi. `Ok(None)` = peer'da parça yok
/// (hata değil; shard'lar tanım gereği düğümlere dağılmış durumda, bir
/// peer'da bulunmaması normal).
pub async fn fetch_chunk(
    peer: SocketAddr,
    key: zenith_core::ChunkKey,
    node_info: NodeInfo,
    transport: &WireTransport,
) -> Result<Option<Vec<u8>>> {
    with_peer_timeout(peer, "chunk fetch", async {
        let stream = open_client_stream(peer, transport).await?;
        match stream {
            ClientStream::Plain(s) => fetch_chunk_on_stream(s, key, node_info).await,
            ClientStream::Tls(s) => fetch_chunk_on_stream(*s, key, node_info).await,
            ClientStream::Quic(s) => fetch_chunk_on_stream(*s, key, node_info).await,
        }
    })
    .await
}

/// Peer'a yapılan tek seferlik istek/yanıt alışverişi için üst sınır.
///
/// Ölmüş ya da yanıt vermeyen bir peer çağıranı süresiz bloklamamalı:
/// parça toplama sırayla tüm peer'ları dener, bir tanesinde asılı kalmak
/// dosyanın hiç geri gelmemesi demektir. Bu yol eskiden HTTP'ydi ve
/// reqwest'in 5 sn'lik timeout'u vardı; wire protokolüne taşınırken o
/// koruma düşmüştü.
const PEER_RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

async fn with_peer_timeout<T, F>(peer: SocketAddr, what: &str, fut: F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    match tokio::time::timeout(PEER_RPC_TIMEOUT, fut).await {
        Ok(res) => res,
        Err(_) => Err(ZenithError::Network(NetworkError::Protocol(format!(
            "{what} zaman aşımı ({peer}, {} sn)",
            PEER_RPC_TIMEOUT.as_secs()
        )))),
    }
}

async fn fetch_chunk_on_stream<S>(
    stream: S,
    key: zenith_core::ChunkKey,
    node_info: NodeInfo,
) -> Result<Option<Vec<u8>>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut reader, mut writer) = split(stream);

    // Handshake.
    write_frame(&mut writer, &WireMessage::handshake(node_info.clone())).await?;
    match read_frame(&mut reader).await? {
        WireMessage::Handshake { .. } => {}
        other => {
            return Err(ZenithError::Network(NetworkError::Protocol(format!(
                "expected handshake response, got {other:?}"
            ))))
        }
    }

    // İsteği gönder.
    write_frame(
        &mut writer,
        &WireMessage::ChunkRequest {
            key,
            from: node_info.id,
        },
    )
    .await?;

    // Yanıtı bekle.
    match read_frame(&mut reader).await? {
        WireMessage::ChunkResponse {
            key: got_key,
            error: None,
            data,
        } => {
            // İstenen parça mı geldi? Yanlış parçayı kabul etmek, RS decode'a
            // sessizce yanlış veri beslemek demektir — dosya "kurtarıldı"
            // görünür ama bozuk çıkar.
            if got_key != key {
                return Err(ZenithError::Network(NetworkError::Protocol(format!(
                    "yanlış parça geldi: istenen {key}, gelen {got_key}"
                ))));
            }
            Ok(Some(data))
        }
        // Peer'da parça yok — bu beklenen bir durum, hata değil.
        WireMessage::ChunkResponse { error: Some(_), .. } => Ok(None),
        other => Err(ZenithError::Network(NetworkError::Protocol(format!(
            "expected chunk response, got {other:?}"
        )))),
    }
}

/// `ChunkRequest`'e verilecek yanıtı üretir.
///
/// TCP ve QUIC döngüleri bunu paylaşır; iki yolun davranışı zamanla
/// ayrışmasın diye tek yerde duruyor.
pub(crate) async fn build_chunk_response(
    handler: &dyn MessageHandler,
    key: ChunkKey,
) -> WireMessage {
    match handler.fetch_chunk(key).await {
        Ok(Some(data)) => WireMessage::ChunkResponse {
            key,
            data,
            error: None,
        },
        Ok(None) => WireMessage::ChunkResponse {
            key,
            data: Vec::new(),
            error: Some("chunk bu node'da yok".into()),
        },
        Err(e) => WireMessage::ChunkResponse {
            key,
            data: Vec::new(),
            error: Some(e.to_string()),
        },
    }
}

/// Peer'a "şu parçalardan hangileri sende var?" diye sorar.
///
/// Dönen liste, sorulanların peer'da BULUNAN alt kümesidir. Parça başına
/// ayrı çağrı yerine tek gidiş-dönüş; bir dosyanın 9 parçası için 9 değil
/// 1 istek gider.
pub async fn have_chunks(
    peer: SocketAddr,
    keys: Vec<zenith_core::ChunkKey>,
    node_info: NodeInfo,
    transport: &WireTransport,
) -> Result<Vec<zenith_core::ChunkKey>> {
    with_peer_timeout(peer, "parça varlık sorgusu", async {
        let stream = open_client_stream(peer, transport).await?;
        match stream {
            ClientStream::Plain(s) => have_chunks_on_stream(s, keys, node_info).await,
            ClientStream::Tls(s) => have_chunks_on_stream(*s, keys, node_info).await,
            ClientStream::Quic(s) => have_chunks_on_stream(*s, keys, node_info).await,
        }
    })
    .await
}

async fn have_chunks_on_stream<S>(
    stream: S,
    keys: Vec<zenith_core::ChunkKey>,
    node_info: NodeInfo,
) -> Result<Vec<zenith_core::ChunkKey>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut reader, mut writer) = split(stream);

    write_frame(&mut writer, &WireMessage::handshake(node_info.clone())).await?;
    match read_frame(&mut reader).await? {
        WireMessage::Handshake { .. } => {}
        other => {
            return Err(ZenithError::Network(NetworkError::Protocol(format!(
                "expected handshake response, got {other:?}"
            ))))
        }
    }

    write_frame(
        &mut writer,
        &WireMessage::ChunkHaveRequest {
            from: node_info.id,
            keys,
        },
    )
    .await?;

    match read_frame(&mut reader).await? {
        WireMessage::ChunkHaveResponse { present } => Ok(present),
        other => Err(ZenithError::Network(NetworkError::Protocol(format!(
            "expected chunk have response, got {other:?}"
        )))),
    }
}

/// Bir KV yazmasını peer'a iletir (peer lider ise uygular).
///
/// `Ok(Some(index))` = peer kabul etti ve raft'a propose etti.
/// `Ok(None)` = peer lider değil; çağıran sıradaki peer'ı denemeli.
///
/// `command` opaque: `KvCommand::encode()` çıktısı.
pub async fn forward_kv(
    peer: SocketAddr,
    command: Vec<u8>,
    node_info: NodeInfo,
    transport: &WireTransport,
) -> Result<Option<u64>> {
    with_peer_timeout(peer, "kv forward", async {
        let stream = open_client_stream(peer, transport).await?;
        match stream {
            ClientStream::Plain(s) => forward_kv_on_stream(s, command, node_info).await,
            ClientStream::Tls(s) => forward_kv_on_stream(*s, command, node_info).await,
            ClientStream::Quic(s) => forward_kv_on_stream(*s, command, node_info).await,
        }
    })
    .await
}

async fn forward_kv_on_stream<S>(
    stream: S,
    command: Vec<u8>,
    node_info: NodeInfo,
) -> Result<Option<u64>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut reader, mut writer) = split(stream);

    // Handshake.
    write_frame(&mut writer, &WireMessage::handshake(node_info.clone())).await?;
    match read_frame(&mut reader).await? {
        WireMessage::Handshake { .. } => {}
        other => {
            return Err(ZenithError::Network(NetworkError::Protocol(format!(
                "expected handshake response, got {other:?}"
            ))))
        }
    }

    write_frame(
        &mut writer,
        &WireMessage::KvForward {
            from: node_info.id,
            command,
        },
    )
    .await?;

    match read_frame(&mut reader).await? {
        WireMessage::KvForwardResponse {
            index: Some(idx), ..
        } => Ok(Some(idx)),
        // Peer komutu uygulamadı — sıradakine geçilecek.
        //
        // Çoğunlukla "lider değil" (normal). Ama komut reddedilmiş de
        // olabilir; o durumda çağıran taraf sebebi görmezse hata tüm
        // peer'lar denendikten sonra "lider bulunamadı" gibi görünür.
        // Sebep burada loglanıyor.
        WireMessage::KvForwardResponse { index: None, error } => {
            if let Some(reason) = error {
                debug!(reason = %reason, "peer kv forward'ı uygulamadı");
            }
            Ok(None)
        }
        other => Err(ZenithError::Network(NetworkError::Protocol(format!(
            "expected kv forward response, got {other:?}"
        )))),
    }
}

/// `KvForward`'a verilecek yanıtı üretir (TCP ve QUIC ortak kullanır).
pub(crate) async fn build_kv_forward_response(
    handler: &dyn MessageHandler,
    command: Vec<u8>,
) -> WireMessage {
    match handler.forward_kv(command).await {
        Ok(Some(index)) => WireMessage::KvForwardResponse {
            index: Some(index),
            error: None,
        },
        Ok(None) => WireMessage::KvForwardResponse {
            index: None,
            error: Some("bu node lider değil".into()),
        },
        Err(e) => WireMessage::KvForwardResponse {
            index: None,
            error: Some(e.to_string()),
        },
    }
}

/// Peer'a TLS/Plain ile bağlanır, handshake yapar ve remote NodeInfo'yu döndürür.
pub async fn connect_and_get_info(
    peer: SocketAddr,
    local_info: NodeInfo,
    transport: &WireTransport,
) -> Result<NodeInfo> {
    let stream = open_client_stream(peer, transport).await?;
    match stream {
        ClientStream::Plain(s) => get_info_on_stream(s, local_info).await,
        ClientStream::Tls(s) => get_info_on_stream(*s, local_info).await,
        ClientStream::Quic(s) => get_info_on_stream(*s, local_info).await,
    }
}

async fn get_info_on_stream<S>(stream: S, local_info: NodeInfo) -> Result<NodeInfo>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut reader, mut writer) = split(stream);

    write_frame(&mut writer, &WireMessage::handshake(local_info)).await?;

    match read_frame(&mut reader).await? {
        WireMessage::Handshake { info, .. } => Ok(info),
        other => Err(ZenithError::Network(NetworkError::Protocol(format!(
            "expected handshake response, got {other:?}"
        )))),
    }
}
