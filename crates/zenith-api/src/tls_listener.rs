//! TLS'li dinleyici — axum'un `Listener` trait'ini uygular.
//!
//! `axum::serve` düz `TcpListener` ile çalışır; araya TLS koymak için
//! kabul edilmiş bağlantıyı el sıkışmadan geçirip öyle vermek gerekiyor.
//! Bu tip tam olarak onu yapar, `axum::serve` ve graceful shutdown aynen
//! çalışmaya devam eder.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rustls::ServerConfig;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_rustls::server::TlsStream;
use tokio_rustls::TlsAcceptor;
use tracing::{debug, warn};

/// El sıkışmanın tamamlanması için üst sınır.
///
/// Sınır olmazsa "bağlan ve hiç konuşma" diyen bir istemci bağlantı
/// kaynaklarını süresiz tutabilir.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// El sıkışması bitmiş, teslim edilmeyi bekleyen bağlantı kuyruğu.
const READY_QUEUE: usize = 64;

/// TCP bağlantılarını kabul edip TLS el sıkışmasından geçiren dinleyici.
pub struct TlsListener {
    local_addr: SocketAddr,
    ready: mpsc::Receiver<(TlsStream<TcpStream>, SocketAddr)>,
    accept_task: JoinHandle<()>,
}

impl std::fmt::Debug for TlsListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsListener")
            .field("local_addr", &self.local_addr)
            .finish_non_exhaustive()
    }
}

impl TlsListener {
    /// Dinleyiciyi devralır ve arka planda kabul döngüsünü başlatır.
    pub fn new(listener: TcpListener, config: Arc<ServerConfig>) -> io::Result<Self> {
        let local_addr = listener.local_addr()?;
        let (tx, ready) = mpsc::channel(READY_QUEUE);
        let accept_task = tokio::spawn(accept_loop(listener, TlsAcceptor::from(config), tx));
        Ok(Self {
            local_addr,
            ready,
            accept_task,
        })
    }
}

impl Drop for TlsListener {
    fn drop(&mut self) {
        // Görev iptal edilmezse `TcpListener` onunla birlikte yaşamaya
        // devam eder ve port kapanmaz — kapatma sonrası aynı porta yeniden
        // bind etmek "address in use" ile düşer.
        self.accept_task.abort();
    }
}

impl axum::serve::Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.ready.recv().await {
            Some(conn) => conn,
            None => {
                // Kabul döngüsü durdu. Trait hata döndürmemize izin
                // vermiyor; askıda kalıyoruz, böylece süren istekler
                // tamamlanır ve kapatma sinyali hâlâ işler.
                warn!("tls kabul dongusu durdu - yeni baglanti alinmiyor");
                std::future::pending().await
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}

/// TCP bağlantılarını kabul eder, el sıkışmayı **ayrı görevlerde** yapar.
///
/// El sıkışmayı bu döngüde beklemek tek bir yavaş istemcinin sırayı
/// tıkamasına yeterdi: bağlanıp hiç veri göndermemek bütün paneli
/// erişilemez yapardı.
async fn accept_loop(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    ready: mpsc::Sender<(TlsStream<TcpStream>, SocketAddr)>,
) {
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(pair) => pair,
            Err(e) => {
                // Dosya tanıtıcısı tükenmesi gibi hatalar geçicidir;
                // sıkı döngüde CPU yakmamak için biraz bekleyip devam et.
                warn!(error = %e, "tcp kabul hatasi");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };

        let acceptor = acceptor.clone();
        let ready = ready.clone();
        tokio::spawn(async move {
            match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                Ok(Ok(tls)) => {
                    let _ = ready.send((tls, peer)).await;
                }
                // Bunlar olağan: tarayıcı sertifikaya güvenmeyip vazgeçer,
                // port tarayıcı bağlanıp kapatır. Uyarı değil, ayrıntı.
                Ok(Err(e)) => debug!(%peer, error = %e, "tls el sikismasi basarisiz"),
                Err(_) => debug!(%peer, "tls el sikismasi zaman asimi"),
            }
        });
    }
}
