use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::watch;
use tokio::time::sleep;

use zenith_core::{ChunkKey, NodeId, NodeInfo};
use zenith_net::{
    fetch_chunk, forward_kv, have_chunks, push_chunk, serve, DefaultMessageHandler, MessageHandler,
    WireMessage, WireTransport,
};

/// Tek bir parçayı elinde tutan test handler'ı.
///
/// Gerçek node'da bu rolü ChunkManager'a bağlı handler oynar; burada
/// protokolün kendisini izole test etmek için sabit bir parça yeterli.
#[derive(Debug)]
struct ChunkHoldingHandler {
    key: ChunkKey,
    data: Vec<u8>,
}

#[async_trait::async_trait]
impl MessageHandler for ChunkHoldingHandler {
    async fn handle(&self, _peer: SocketAddr, _message: WireMessage) -> zenith_core::Result<()> {
        Ok(())
    }

    async fn fetch_chunk(&self, key: ChunkKey) -> zenith_core::Result<Option<Vec<u8>>> {
        if key == self.key {
            Ok(Some(self.data.clone()))
        } else {
            Ok(None)
        }
    }

    async fn have_chunks(&self, keys: Vec<ChunkKey>) -> zenith_core::Result<Vec<ChunkKey>> {
        Ok(keys.into_iter().filter(|k| *k == self.key).collect())
    }
}

fn free_addr() -> SocketAddr {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr
}

fn node_info(addr: SocketAddr, name: &str) -> NodeInfo {
    NodeInfo {
        id: NodeId::new(),
        name: name.parse().unwrap(),
        listen_addr: addr,
        api_port: 8080,
        protocol_version: 1,
    }
}

#[tokio::test]
async fn push_chunk_succeeds_over_real_tcp() {
    let addr = free_addr();
    let server_info = node_info(addr, "server");
    let (tx, rx) = watch::channel(false);

    let server = tokio::spawn(async move {
        serve(
            addr,
            server_info,
            WireTransport::Plain,
            Arc::new(DefaultMessageHandler::new()),
            None,
            rx,
        )
        .await
    });

    sleep(Duration::from_millis(100)).await;

    let client_info = node_info(free_addr(), "client");
    let key = ChunkKey::new();
    let data = Bytes::from("merhaba zenith chunk transfer");

    let result = push_chunk(addr, key, data, client_info, &WireTransport::Plain).await;
    assert!(result.is_ok(), "chunk push başarısız: {result:?}");

    tx.send(true).unwrap();
    assert!(server.await.unwrap().is_ok());
}

#[tokio::test]
async fn push_chunk_large_data_succeeds() {
    let addr = free_addr();
    let server_info = node_info(addr, "server");
    let (tx, rx) = watch::channel(false);

    let server = tokio::spawn(async move {
        serve(
            addr,
            server_info,
            WireTransport::Plain,
            Arc::new(DefaultMessageHandler::new()),
            None,
            rx,
        )
        .await
    });

    sleep(Duration::from_millis(100)).await;

    let client_info = node_info(free_addr(), "client");
    let key = ChunkKey::new();
    // 1MB veri
    let data = Bytes::from(vec![0u8; 1024 * 1024]);

    let result = push_chunk(addr, key, data, client_info, &WireTransport::Plain).await;
    assert!(result.is_ok(), "büyük chunk push başarısız: {result:?}");

    tx.send(true).unwrap();
    assert!(server.await.unwrap().is_ok());
}

/// Parça okuma yolu: peer'da olan bir parça şifreli/framed kanaldan
/// bit düzeyinde aynı şekilde geri gelmeli.
#[tokio::test]
async fn fetch_chunk_returns_peer_data() {
    let addr = free_addr();
    let server_info = node_info(addr, "server");
    let (tx, rx) = watch::channel(false);

    let key = ChunkKey::new();
    let data = b"parca okuma yolu artik sifreli kanaldan".to_vec();

    let handler = Arc::new(ChunkHoldingHandler {
        key,
        data: data.clone(),
    });

    let server = tokio::spawn(async move {
        serve(addr, server_info, WireTransport::Plain, handler, None, rx).await
    });

    sleep(Duration::from_millis(100)).await;

    let client_info = node_info(free_addr(), "client");
    let got = fetch_chunk(addr, key, client_info, &WireTransport::Plain).await;

    assert!(got.is_ok(), "chunk fetch başarısız: {got:?}");
    assert_eq!(
        got.unwrap(),
        Some(data),
        "geri gelen parça gönderilenle birebir aynı değil"
    );

    tx.send(true).unwrap();
    assert!(server.await.unwrap().is_ok());
}

/// Peer'da parça yoksa bu bir hata değil — shard'lar tanım gereği
/// düğümlere dağılmış, çağıran sıradaki peer'a geçmeli.
#[tokio::test]
async fn fetch_chunk_missing_is_none_not_error() {
    let addr = free_addr();
    let server_info = node_info(addr, "server");
    let (tx, rx) = watch::channel(false);

    let server = tokio::spawn(async move {
        serve(
            addr,
            server_info,
            WireTransport::Plain,
            // Varsayılan handler'ın parça deposu yok.
            Arc::new(DefaultMessageHandler::new()),
            None,
            rx,
        )
        .await
    });

    sleep(Duration::from_millis(100)).await;

    let client_info = node_info(free_addr(), "client");
    let got = fetch_chunk(addr, ChunkKey::new(), client_info, &WireTransport::Plain).await;

    assert!(got.is_ok(), "eksik parça hata olarak dönmemeli: {got:?}");
    assert_eq!(got.unwrap(), None);

    tx.send(true).unwrap();
    assert!(server.await.unwrap().is_ok());
}

/// Gerçek shard boyutu mertebesinde veri de tek parça hâlinde dönmeli
/// (framing sınırına takılmamalı).
#[tokio::test]
async fn fetch_chunk_large_data_roundtrip() {
    let addr = free_addr();
    let server_info = node_info(addr, "server");
    let (tx, rx) = watch::channel(false);

    let key = ChunkKey::new();
    let data: Vec<u8> = (0..1024 * 1024).map(|i| (i % 251) as u8).collect();

    let handler = Arc::new(ChunkHoldingHandler {
        key,
        data: data.clone(),
    });

    let server = tokio::spawn(async move {
        serve(addr, server_info, WireTransport::Plain, handler, None, rx).await
    });

    sleep(Duration::from_millis(100)).await;

    let client_info = node_info(free_addr(), "client");
    let got = fetch_chunk(addr, key, client_info, &WireTransport::Plain).await;

    assert_eq!(got.unwrap(), Some(data), "1MB parça bozulmadan dönmeli");

    tx.send(true).unwrap();
    assert!(server.await.unwrap().is_ok());
}

/// Lider olmayan peer `None` dönmeli — çağıran sıradakini denesin.
///
/// Varsayılan handler consensus'a bağlı değil, yani her follower gibi
/// davranır. Bu durumun hata değil `None` olması önemli: aksi hâlde ilk
/// follower'da forward zinciri kopardı ve yazma lidere hiç ulaşmazdı.
#[tokio::test]
async fn forward_kv_to_non_leader_returns_none() {
    let addr = free_addr();
    let server_info = node_info(addr, "server");
    let (tx, rx) = watch::channel(false);

    let server = tokio::spawn(async move {
        serve(
            addr,
            server_info,
            WireTransport::Plain,
            Arc::new(DefaultMessageHandler::new()),
            None,
            rx,
        )
        .await
    });

    sleep(Duration::from_millis(100)).await;

    let client_info = node_info(free_addr(), "client");
    let command = b"\x01{\"Delete\":{\"key\":\"k\"}}".to_vec();
    let got = forward_kv(addr, command, client_info, &WireTransport::Plain).await;

    assert!(got.is_ok(), "lider olmama hata olmamalı: {got:?}");
    assert_eq!(got.unwrap(), None);

    tx.send(true).unwrap();
    assert!(server.await.unwrap().is_ok());
}

/// Bağlantıyı kabul edip hiç cevap vermeyen bir peer çağıranı sonsuza
/// kadar bloklamamalı.
///
/// Bu yol eskiden HTTP'ydi ve reqwest'in 5 sn timeout'u vardı; wire
/// protokolüne taşınırken o koruma düşmüştü. Ölü bir peer'da asılı kalmak
/// dosyanın hiç geri gelmemesi demektir — parça toplama peer'ları sırayla
/// deniyor.
#[tokio::test]
async fn fetch_chunk_times_out_on_silent_peer() {
    // Kabul eden ama tek bayt bile yazmayan sahte peer.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let _sink = tokio::spawn(async move {
        let mut held = Vec::new();
        // Bağlantıyı açık tut, cevap verme.
        while let Ok((s, _)) = listener.accept().await {
            held.push(s);
        }
    });

    let client_info = node_info(free_addr(), "client");
    let started = std::time::Instant::now();
    let got = fetch_chunk(addr, ChunkKey::new(), client_info, &WireTransport::Plain).await;
    let elapsed = started.elapsed();

    assert!(got.is_err(), "sessiz peer hata vermeliydi: {got:?}");
    assert!(
        elapsed < Duration::from_secs(15),
        "çağrı zaman aşımına düşmeliydi, {elapsed:?} sürdü"
    );
}

/// Varlık sorgusu: sorulanlardan yalnızca SAHİP OLUNANLAR dönmeli.
///
/// Dosya sağlığı göstergesi bunun üstüne kuruluyor; yanlış sayı,
/// kullanıcıya olduğundan güvenli ya da olduğundan riskli bir tablo verir.
#[tokio::test]
async fn have_chunks_returns_only_present_keys() {
    let addr = free_addr();
    let server_info = node_info(addr, "server");
    let (tx, rx) = watch::channel(false);

    let owned = ChunkKey::new();
    let missing = ChunkKey::new();

    let handler = Arc::new(ChunkHoldingHandler {
        key: owned,
        data: b"var".to_vec(),
    });

    let server = tokio::spawn(async move {
        serve(addr, server_info, WireTransport::Plain, handler, None, rx).await
    });

    sleep(Duration::from_millis(100)).await;

    let client_info = node_info(free_addr(), "client");
    let got = have_chunks(
        addr,
        vec![owned, missing],
        client_info,
        &WireTransport::Plain,
    )
    .await;

    assert_eq!(
        got.unwrap(),
        vec![owned],
        "yalnızca peer'da bulunan anahtar dönmeliydi"
    );

    tx.send(true).unwrap();
    assert!(server.await.unwrap().is_ok());
}

#[tokio::test]
async fn chunk_push_roundtrip_message() {
    let key = ChunkKey::new();
    let data = Bytes::from("test data");
    let msg = WireMessage::chunk_push(key, data.clone());

    match msg {
        WireMessage::ChunkPush {
            key: k,
            size,
            data: d,
        } => {
            assert_eq!(k, key);
            assert_eq!(size, data.len() as u64);
            assert_eq!(d, data.as_ref());
        }
        other => panic!("beklenmedik mesaj: {other:?}"),
    }
}
