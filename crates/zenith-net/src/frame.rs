//! Length-prefixed framing: `MAGIC | version | u32 len | MessagePack payload`.
//!
//! Wire format v2: JSON → MessagePack (~5-10x bandwidth reduction).

use std::io;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::{BufMut, BytesMut};
use serde::{de::DeserializeOwned, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use zenith_core::{NetworkError, Result, ZenithError};

use crate::message::{is_version_supported, FRAME_MAGIC, WIRE_VERSION};

/// Maximum allowed frame payload size (16 MiB).
pub const MAX_FRAME_PAYLOAD: usize = 16 * 1024 * 1024;

const HEADER_LEN: usize = 4 + 1 + 4;

// ---------------------------------------------------------------------------
// Wire sayaçları
//
// Node-to-node trafiğin TEK boğaz noktası bu modüldür: TCP de QUIC de aynı
// `write_frame`/`read_frame` çiftini kullanır. Sayaçlar bu yüzden burada
// tutuluyor — `SystemMetrics` nesnesini her çağrı yoluna taşımak yerine
// süreç genelinde atomik sayaç kullanılıyor. Ölçek testlerinde "cihaz sayısı
// arttıkça mesaj trafiği nasıl büyüyor" sorusunu yanıtlamak için gerekli.
// ---------------------------------------------------------------------------

static FRAMES_SENT: AtomicU64 = AtomicU64::new(0);
static FRAMES_RECEIVED: AtomicU64 = AtomicU64::new(0);
static BYTES_SENT: AtomicU64 = AtomicU64::new(0);
static BYTES_RECEIVED: AtomicU64 = AtomicU64::new(0);

/// Süreç açılışından beri biriken wire trafiği.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireCounters {
    pub frames_sent: u64,
    pub frames_received: u64,
    pub bytes_sent: u64,
    pub bytes_received: u64,
}

/// Wire sayaçlarının anlık değerini döner.
#[must_use]
pub fn wire_counters() -> WireCounters {
    WireCounters {
        frames_sent: FRAMES_SENT.load(Ordering::Relaxed),
        frames_received: FRAMES_RECEIVED.load(Ordering::Relaxed),
        bytes_sent: BYTES_SENT.load(Ordering::Relaxed),
        bytes_received: BYTES_RECEIVED.load(Ordering::Relaxed),
    }
}

// ---------------------------------------------------------------------------
// Yapay ağ gecikmesi (yalnızca ölçüm/deney için)
// ---------------------------------------------------------------------------

/// Her alınan çerçeveye eklenecek yapay gecikme (ms). 0 = kapalı.
static SIMULATED_LATENCY_MS: AtomicU64 = AtomicU64::new(0);

/// Yapay ağ gecikmesini ayarlar (ms). 0 kapatır.
///
/// # Neden ALICI tarafında?
///
/// Gerçek ağda gönderen, paketi yazdıktan sonra beklemez — gecikme yolda
/// geçer ve alıcıya geç ulaşır. Gecikmeyi gönderme yoluna koymak göndereni
/// bloke eder ve bağlantı başına yazma kilidini tutarsa aynı hat üzerindeki
/// tüm mesajları sıraya sokar; bu, ölçmek istediğimiz davranışı bozar.
/// Alıcı tarafında beklemek yayılma gecikmesini daha doğru modeller: her
/// bağlantının kendi görevi olduğundan hatlar birbirini bekletmez.
///
/// # Sınırları — dürüst olmak gerekirse
///
/// Bu GERÇEK ağ simülasyonu DEĞİLDİR. Paket kaybı, gecikme dalgalanması
/// (jitter), bant genişliği sınırı ve yeniden sıralama yoktur. Yalnızca sabit
/// yayılma gecikmesini modeller. Sonuçlar "gecikme enjeksiyonu" olarak
/// raporlanmalı, "ağ simülasyonu" olarak değil.
pub fn set_simulated_latency_ms(ms: u64) {
    SIMULATED_LATENCY_MS.store(ms, Ordering::Relaxed);
}

/// Ayarlı yapay gecikme (ms).
#[must_use]
pub fn simulated_latency_ms() -> u64 {
    SIMULATED_LATENCY_MS.load(Ordering::Relaxed)
}

/// Sayaçları sıfırlar — yalnızca testler için.
#[doc(hidden)]
pub fn reset_wire_counters() {
    FRAMES_SENT.store(0, Ordering::Relaxed);
    FRAMES_RECEIVED.store(0, Ordering::Relaxed);
    BYTES_SENT.store(0, Ordering::Relaxed);
    BYTES_RECEIVED.store(0, Ordering::Relaxed);
}

/// Encodes a value and writes one complete frame.
pub async fn write_frame<W, T>(writer: &mut W, value: &T) -> Result<()>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let payload = rmp_serde::to_vec_named(value)
        .map_err(|e| ZenithError::Network(NetworkError::Framing(format!("encode failed: {e}"))))?;
    if payload.len() > MAX_FRAME_PAYLOAD {
        return Err(ZenithError::Network(NetworkError::Framing(format!(
            "payload too large: {} bytes",
            payload.len()
        ))));
    }

    let mut buf = BytesMut::with_capacity(HEADER_LEN + payload.len());
    buf.put_slice(&FRAME_MAGIC);
    buf.put_u8(WIRE_VERSION);
    buf.put_u32(payload.len() as u32);
    buf.put_slice(&payload);

    writer.write_all(&buf).await.map_err(NetworkError::Io)?;
    writer.flush().await.map_err(NetworkError::Io)?;

    FRAMES_SENT.fetch_add(1, Ordering::Relaxed);
    BYTES_SENT.fetch_add(buf.len() as u64, Ordering::Relaxed);
    Ok(())
}

/// Reads one frame and decodes the payload.
pub async fn read_frame<R, T>(reader: &mut R) -> Result<T>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    let mut header = [0u8; HEADER_LEN];
    reader.read_exact(&mut header).await.map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            ZenithError::Network(NetworkError::Framing("connection closed".into()))
        } else {
            ZenithError::Network(NetworkError::Io(e))
        }
    })?;

    let mut magic = [0u8; 4];
    magic.copy_from_slice(&header[0..4]);
    if magic != FRAME_MAGIC {
        return Err(ZenithError::Network(NetworkError::Framing(format!(
            "invalid magic: {magic:?}"
        ))));
    }

    let version = header[4];
    if !is_version_supported(version) {
        return Err(ZenithError::Network(NetworkError::Protocol(format!(
            "unsupported wire version {version} (supported: {}-{})",
            crate::message::MIN_WIRE_VERSION,
            crate::message::MAX_WIRE_VERSION,
        ))));
    }

    let len_bytes: [u8; 4] = header[5..9]
        .try_into()
        .map_err(|_| ZenithError::Network(NetworkError::Framing("invalid length field".into())))?;
    let len = u32::from_be_bytes(len_bytes) as usize;
    if len > MAX_FRAME_PAYLOAD {
        return Err(ZenithError::Network(NetworkError::Framing(format!(
            "frame length {len} exceeds limit"
        ))));
    }

    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await.map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            ZenithError::Network(NetworkError::Framing("truncated frame".into()))
        } else {
            ZenithError::Network(NetworkError::Io(e))
        }
    })?;

    FRAMES_RECEIVED.fetch_add(1, Ordering::Relaxed);
    BYTES_RECEIVED.fetch_add((HEADER_LEN + payload.len()) as u64, Ordering::Relaxed);

    // Yapay yayılma gecikmesi (deney kipi). Varsayılan 0 — üretimde etkisiz.
    let latency = SIMULATED_LATENCY_MS.load(Ordering::Relaxed);
    if latency > 0 {
        tokio::time::sleep(std::time::Duration::from_millis(latency)).await;
    }

    rmp_serde::from_slice(&payload)
        .map_err(|e| ZenithError::Network(NetworkError::Framing(format!("decode failed: {e}"))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::WireMessage;
    use std::sync::OnceLock;
    use zenith_core::NodeId;

    /// Wire sayaçları süreç genelindedir; frame üreten testler paralel koşarsa
    /// sayaç ölçümleri birbirine karışır. Frame yazan/okuyan HER test bu kilidi
    /// alır — böylece sayaç testleri kesin doğrulama yapabilir.
    ///
    /// `std::sync::Mutex` değil `tokio::sync::Mutex`: guard `.await` noktaları
    /// boyunca tutuluyor, std guard'ı orada tutmak runtime'ı bloklayabilir.
    async fn frame_lock() -> tokio::sync::MutexGuard<'static, ()> {
        static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
            .lock()
            .await
    }

    async fn roundtrip(msg: &WireMessage) -> WireMessage {
        let mut buf = Vec::new();
        write_frame(&mut buf, msg)
            .await
            .expect("write_frame failed");
        let mut cursor = std::io::Cursor::new(buf);
        read_frame(&mut cursor).await.expect("read_frame failed")
    }

    #[tokio::test]
    async fn ping_roundtrip() {
        let _guard = frame_lock().await;
        let msg = WireMessage::Ping {
            node_id: NodeId::new(),
            at: 12345,
        };
        assert_eq!(roundtrip(&msg).await, msg);
    }

    #[tokio::test]
    async fn pong_roundtrip() {
        let _guard = frame_lock().await;
        let msg = WireMessage::Pong {
            node_id: NodeId::new(),
            at: 99999,
        };
        assert_eq!(roundtrip(&msg).await, msg);
    }

    #[tokio::test]
    async fn invalid_magic_is_rejected() {
        // Geçersiz magic byte ile sahte frame oluştur.
        let mut buf = Vec::new();
        buf.extend_from_slice(b"XXXX"); // yanlış magic
        buf.push(crate::message::WIRE_VERSION);
        buf.extend_from_slice(&0u32.to_be_bytes());
        let mut cursor = std::io::Cursor::new(buf);
        let result: zenith_core::Result<WireMessage> = read_frame(&mut cursor).await;
        assert!(result.is_err(), "geçersiz magic hata vermeli");
    }

    #[tokio::test]
    async fn wire_counters_track_traffic() {
        let _guard = frame_lock().await;
        reset_wire_counters();

        let msg = WireMessage::Ping {
            node_id: NodeId::new(),
            at: 1,
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &msg).await.unwrap();
        let wire_len = buf.len() as u64;

        let mut cursor = std::io::Cursor::new(buf);
        let decoded: WireMessage = read_frame(&mut cursor).await.unwrap();
        assert_eq!(decoded, msg, "frame turu bozulmamalı");

        let c = wire_counters();
        assert_eq!(c.frames_sent, 1);
        assert_eq!(c.frames_received, 1);
        // Bayt sayacı başlığı da içermeli — yalnızca payload sayılsaydı ölçek
        // testinde trafik olduğundan az görünürdü.
        assert_eq!(c.bytes_sent, wire_len, "gönderilen bayt = tam frame boyutu");
        assert_eq!(c.bytes_received, wire_len, "alınan bayt = tam frame boyutu");
        assert!(wire_len > HEADER_LEN as u64);
    }

    #[tokio::test]
    async fn wire_counters_accumulate() {
        let _guard = frame_lock().await;
        reset_wire_counters();

        for i in 0..5u64 {
            let mut buf = Vec::new();
            write_frame(
                &mut buf,
                &WireMessage::Ping {
                    node_id: NodeId::new(),
                    at: i,
                },
            )
            .await
            .unwrap();
        }

        let c = wire_counters();
        assert_eq!(c.frames_sent, 5, "sayaç birikmeli");
        assert_eq!(c.frames_received, 0, "okuma yapılmadı");
    }

    #[tokio::test]
    async fn wrong_version_is_rejected() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&crate::message::FRAME_MAGIC);
        buf.push(99); // desteklenmeyen version
        buf.extend_from_slice(&0u32.to_be_bytes());
        let mut cursor = std::io::Cursor::new(buf);
        let result: zenith_core::Result<WireMessage> = read_frame(&mut cursor).await;
        assert!(result.is_err(), "yanlış version hata vermeli");
    }
}
