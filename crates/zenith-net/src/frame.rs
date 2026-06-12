//! Length-prefixed framing: `MAGIC | version | u32 len | MessagePack payload`.
//!
//! Wire format v2: JSON → MessagePack (~5-10x bandwidth reduction).

use std::io;

use bytes::{BufMut, BytesMut};
use serde::{de::DeserializeOwned, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use zenith_core::{NetworkError, Result, ZenithError};

use crate::message::{is_version_supported, FRAME_MAGIC, WIRE_VERSION};

/// Maximum allowed frame payload size (16 MiB).
pub const MAX_FRAME_PAYLOAD: usize = 16 * 1024 * 1024;

const HEADER_LEN: usize = 4 + 1 + 4;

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

    rmp_serde::from_slice(&payload)
        .map_err(|e| ZenithError::Network(NetworkError::Framing(format!("decode failed: {e}"))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::WireMessage;
    use zenith_core::NodeId;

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
        let msg = WireMessage::Ping {
            node_id: NodeId::new(),
            at: 12345,
        };
        assert_eq!(roundtrip(&msg).await, msg);
    }

    #[tokio::test]
    async fn pong_roundtrip() {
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
