//! Grid key dağıtım köprüsü.
//!
//! İki görev:
//!
//! **Leader tarafı** (`ComposedKeyHandler`):
//!   - Gelen `WireMessage::KeyRequest`'i yakalar.
//!   - `KeyDistributor::handle_key_request()` ile key'i alır.
//!   - `WireMessage::KeyResponse` olarak geri gönderir.
//!
//! **Follower tarafı** (`request_grid_key`):
//!   - Leader'a `WireMessage::KeyRequest` gönderir.
//!   - `WireMessage::KeyResponse` bekler.
//!   - Gelen key'i `GridKeyStore`'a yazar.

use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use tracing::{debug, info, warn};
use zenith_core::NodeId;
use zenith_net::{
    DefaultMessageHandler, MessageHandler, PeerConnManager, PeerRegistry, WireMessage,
};
use zenith_security::{GridKey, GridKeyStore, KeyDistributor};

use crate::consensus_transport::PeerRegistryExt;

// ---------------------------------------------------------------------------
// Follower tarafı — key alma görevi
// ---------------------------------------------------------------------------

/// Follower node'u leader'dan key ister.
///
/// Consensus event akışından leader bilgisi gelince çağrılır.
/// Key alınana kadar yeniden dener (her 5 saniyede bir, maks 3 kez).
pub async fn request_grid_key(
    local_id: NodeId,
    leader_id: NodeId,
    peers: Arc<PeerRegistry>,
    store: Arc<GridKeyStore>,
    peer_conns: Arc<PeerConnManager>,
) {
    // Zaten key var mı?
    if store.has_key().await {
        debug!(%local_id, "grid key zaten mevcut, istek atlandı");
        return;
    }

    // Leader adresini bul.
    let Some(leader_addr) = peers.get_addr(leader_id).await else {
        warn!(%local_id, %leader_id, "leader peer registry'de bulunamadı");
        return;
    };

    let request = WireMessage::KeyRequest { from: local_id };

    // Basit retry: 3 deneme, 5'er saniye arayla.
    for attempt in 1..=3u32 {
        debug!(%local_id, %leader_id, attempt, "grid key isteği gönderiliyor");

        match peer_conns.send(leader_addr, &request).await {
            Ok(()) => {
                info!(%local_id, %leader_id, "grid key isteği gönderildi");
                // Response `ComposedKeyHandler` tarafından yakalanır —
                // burada sadece isteği gönderiyoruz.
                return;
            }
            Err(e) => {
                warn!(%local_id, %leader_id, attempt, error = %e, "key isteği gönderilemedi");
                peer_conns.evict(leader_addr).await;
                if attempt < 3 {
                    tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
                }
            }
        }
    }

    warn!(%local_id, %leader_id, "3 denemede key isteği başarısız");
}

use crate::consensus_transport::RaftMessageHandler;
use crate::task_executor::TaskExecutor;

// ---------------------------------------------------------------------------
// ComposedKeyHandler — Raft + key handler'larını birleştirir
// ---------------------------------------------------------------------------

/// Tek bir handler'da Raft + KeyRequest + KeyResponse + Task + LoadBroadcast yakalar.
#[derive(Debug)]
pub struct ComposedKeyHandler {
    distributor: Arc<KeyDistributor>,
    store: Arc<GridKeyStore>,
    local_id: NodeId,
    peers: Arc<PeerRegistry>,
    peer_conns: Arc<PeerConnManager>,
    raft: RaftMessageHandler,
    executor: TaskExecutor,
    cluster_registry: Option<Arc<zenith_system::ClusterRegistry>>,
    task_state_view: Option<Arc<zenith_system::TaskStateView>>,
    /// Chunk storage — gelen ChunkPush mesajlarını diske yazar.
    chunk_storage: Option<Arc<zenith_storage::ChunkManager>>,
    /// Phi accrual failure detector — her gelen mesaj heartbeat sayılır.
    phi: Option<Arc<tokio::sync::RwLock<zenith_system::PhiDetector>>>,
    /// Event bus — inbound handshake'te PeerDiscovered yaymak için.
    events: Option<zenith_core::EventBus>,
    inner: DefaultMessageHandler,
}

impl ComposedKeyHandler {
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        local_id: NodeId,
        distributor: Arc<KeyDistributor>,
        store: Arc<GridKeyStore>,
        peers: Arc<PeerRegistry>,
        peer_conns: Arc<PeerConnManager>,
        raft_handle: zenith_consensus::RaftHandle,
        task_tracker: Option<Arc<zenith_system::TaskTracker>>,
        cluster_registry: Option<Arc<zenith_system::ClusterRegistry>>,
        task_registry: Option<Arc<crate::task_registry::TaskRegistry>>,
        task_state_view: Option<Arc<zenith_system::TaskStateView>>,
        plugin_manager: Option<Arc<zenith_system::PluginManager>>,
        chunk_storage: Option<Arc<zenith_storage::ChunkManager>>,
        phi: Option<Arc<tokio::sync::RwLock<zenith_system::PhiDetector>>>,
        events: Option<zenith_core::EventBus>,
    ) -> Arc<Self> {
        let mut executor = TaskExecutor::new(local_id, Arc::clone(&peers), Arc::clone(&peer_conns));
        if let Some(tracker) = task_tracker {
            executor = executor.with_tracker(tracker);
        }
        if let Some(registry) = task_registry {
            executor = executor.with_registry(registry);
        }
        if let Some(pm) = plugin_manager {
            executor = executor.with_plugin_manager(pm);
        }
        Arc::new(Self {
            distributor,
            store,
            local_id,
            peers,
            peer_conns,
            raft: RaftMessageHandler::new(raft_handle),
            executor,
            cluster_registry,
            task_state_view,
            chunk_storage,
            phi,
            events,
            inner: DefaultMessageHandler::new(),
        })
    }
}

#[async_trait]
impl MessageHandler for ComposedKeyHandler {
    /// Peer'ın istediği parçayı local ChunkManager'dan verir.
    ///
    /// `ChunkPush`'ın yazdığı deponun okuma yüzü. Parçanın burada olmaması
    /// beklenen bir durum (shard'lar düğümlere dağılmış), o yüzden hata
    /// değil `Ok(None)` dönüyor — çağıran sıradaki peer'a geçsin.
    async fn fetch_chunk(
        &self,
        key: zenith_core::ChunkKey,
    ) -> zenith_core::Result<Option<Vec<u8>>> {
        let Some(storage) = &self.chunk_storage else {
            return Ok(None);
        };
        match storage.get(key).await {
            Ok(bytes) => {
                tracing::debug!(%key, "parça peer'a veriliyor");
                Ok(Some(bytes.to_vec()))
            }
            Err(_) => Ok(None),
        }
    }

    /// Sorulan parçalardan bu node'da bulunanları döner.
    ///
    /// Veriyi okumaz, yalnızca varlığa bakar. Dosya sağlığı göstergesi bunun
    /// üstüne kuruluyor: "9 parçadan kaçı kümede yaşıyor" sorusunun cevabı
    /// tahmin değil, gerçek sayım olmalı.
    async fn have_chunks(
        &self,
        keys: Vec<zenith_core::ChunkKey>,
    ) -> zenith_core::Result<Vec<zenith_core::ChunkKey>> {
        let Some(storage) = &self.chunk_storage else {
            return Ok(Vec::new());
        };
        let mut present = Vec::new();
        for key in keys {
            if storage.has(key).await {
                present.push(key);
            }
        }
        Ok(present)
    }

    /// Peer'ın ilettiği KV yazmasını raft'a propose eder.
    ///
    /// Bu node lider değilse `Ok(None)` — çağıran sıradaki peer'ı dener.
    ///
    /// Komut önce çözülerek doğrulanır. Taşıma katmanı payload'ı opaque
    /// gördüğü için bu tek kontrol noktası: doğrulamadan propose etseydik
    /// bir peer raft log'una istediği baytı yazdırabilirdi.
    async fn forward_kv(&self, command: Vec<u8>) -> zenith_core::Result<Option<u64>> {
        if zenith_system::KvCommand::decode(&command).is_none() {
            return Err(zenith_core::ZenithError::Network(
                zenith_core::NetworkError::Protocol("geçersiz kv komutu — propose edilmedi".into()),
            ));
        }

        let propose = self.raft.raft_handle().propose(command);
        match tokio::time::timeout(std::time::Duration::from_secs(5), propose).await {
            Ok(Ok(index)) => {
                tracing::info!(index, "peer'dan gelen kv yazması raft'a propose edildi");
                Ok(Some(index))
            }
            // Lider değiliz — beklenen durum.
            Ok(Err(zenith_consensus::ConsensusError::NotLeader { .. })) => Ok(None),
            Ok(Err(e)) => Err(zenith_core::ZenithError::Internal(format!(
                "kv forward propose: {e}"
            ))),
            Err(_elapsed) => Err(zenith_core::ZenithError::Internal(
                "kv forward propose zaman aşımı".into(),
            )),
        }
    }

    async fn handle(&self, peer: SocketAddr, message: WireMessage) -> zenith_core::Result<()> {
        // Mesaj alan peer'ın heartbeat'ini yenile — stale timeout'u sıfırla.
        let sender = match &message {
            WireMessage::RaftConsensus { from, .. } => Some(*from),
            WireMessage::KeyRequest { from } => Some(*from),
            WireMessage::KeyResponse { from, .. } => Some(*from),
            WireMessage::NodeLoadBroadcast { from, .. } => Some(*from),
            WireMessage::TaskAssign { from, .. } => Some(*from),
            WireMessage::TaskStateGossip { from, .. } => Some(*from),
            WireMessage::AntiEntropyDigest { from, .. } => Some(*from),
            WireMessage::AntiEntropySync { from, .. } => Some(*from),
            _ => None,
        };
        if let Some(node_id) = sender {
            self.peers.touch(node_id).await;
            // Phi accrual: her gelen mesaj heartbeat sinyalidir.
            if let Some(phi) = &self.phi {
                phi.write().await.heartbeat(node_id);
            }
        }

        match &message {
            WireMessage::RaftConsensus { .. } => self.raft.handle(peer, message).await,

            // Inbound handshake — gelen peer'ı kaydet ve PeerDiscovered yay.
            // PeerLost sonrası dönen node'un tek geri dönüş yolu bu (UDP
            // discovery'siz ortamda). Zaten kayıtlıysa upsert zararsızdır.
            WireMessage::Handshake { info, capability } => {
                if info.id == self.local_id {
                    return Ok(());
                }
                // listen_addr 0.0.0.0 ise gözlenen IP + bildirilen port kullan.
                let addr = if info.listen_addr.ip().is_unspecified() {
                    std::net::SocketAddr::new(peer.ip(), info.listen_addr.port())
                } else {
                    info.listen_addr
                };
                let remote_id = info.id;
                // Yetenek el sıkışmada geldiyse onunla kaydet. Bu bilgi
                // düşerse peer sonsuza dek learner sayılır ve quorum sessizce
                // 1'e iner — yani gerçek consensus olmaz.
                match capability {
                    Some(cap) => {
                        self.peers
                            .upsert_with_capability(info.clone(), addr, cap.clone())
                            .await;
                    }
                    None => {
                        self.peers.upsert(info.clone(), addr).await;
                    }
                }
                if let Some(events) = &self.events {
                    events
                        .publish_typed(zenith_core::NodeEvent::PeerDiscovered {
                            peer: zenith_core::PeerAddress {
                                node_id: remote_id,
                                addr,
                            },
                            at: zenith_core::now_epoch_millis(),
                        })
                        .ok();
                }
                debug!(%remote_id, %addr, "inbound handshake — peer kaydedildi");
                Ok(())
            }

            WireMessage::KeyRequest { from } => {
                let from = *from;
                let Some(key) = self.distributor.handle_key_request(from).await else {
                    warn!(%from, "key isteği karşılanamadı");
                    return Ok(());
                };
                let Some(addr) = self.peers.get_addr(from).await else {
                    warn!(%from, "peer adresi bulunamadı");
                    return Ok(());
                };
                let response = WireMessage::KeyResponse {
                    from: self.local_id,
                    key_bytes: key.to_vec(),
                };
                let pc = Arc::clone(&self.peer_conns);
                tokio::spawn(async move {
                    if let Err(e) = pc.send(addr, &response).await {
                        warn!(%from, error = %e, "key response gönderilemedi");
                        pc.evict(addr).await;
                    }
                });
                Ok(())
            }

            WireMessage::KeyResponse { from, key_bytes } => {
                let from = *from;
                match GridKey::from_vec(key_bytes.clone()) {
                    Ok(key) => {
                        self.store.receive_key(key).await;
                        info!(id = %self.local_id, %from, "grid key alındı");
                    }
                    Err(e) => warn!(%from, error = %e, "geçersiz key bytes"),
                }
                Ok(())
            }

            WireMessage::TaskAssign { .. } | WireMessage::TaskResultMsg { .. } => {
                self.executor.handle(peer, message).await
            }

            WireMessage::NodeLoadBroadcast { from, load } => {
                if let Some(reg) = &self.cluster_registry {
                    reg.update_load(*from, load.clone()).await;
                }
                Ok(())
            }

            WireMessage::TaskStateGossip {
                from,
                task_id,
                status,
                generation,
                assigned_to,
                at,
            } => {
                info!(
                    %from,
                    %task_id,
                    %status,
                    generation,
                    "gossip alındı"
                );
                // CRDT merge — cluster-wide task state view güncelle.
                if let Some(view) = &self.task_state_view {
                    view.merge_remote(
                        *task_id,
                        *generation,
                        status.clone(),
                        *assigned_to,
                        *at,
                        *from,
                    )
                    .await;
                }
                Ok(())
            }

            WireMessage::AntiEntropyDigest {
                from,
                digest,
                count,
            } => {
                if let Some(view) = &self.task_state_view {
                    let local_digest = view.compute_digest().await;
                    let local_count = view.count().await as u64;
                    if local_digest != *digest {
                        debug!(
                            %from,
                            remote_count = count,
                            local_count,
                            "anti-entropy digest mismatch — sending full sync"
                        );
                        // Tüm local state'leri gönder.
                        let tasks = view.list_all().await;
                        let sync_tasks: Vec<zenith_net::AntiEntropyTask> = tasks
                            .iter()
                            .map(|t| zenith_net::AntiEntropyTask {
                                task_id: t.task_id,
                                status: t.status.clone(),
                                generation: t.generation,
                                assigned_to: t.assigned_to,
                                updated_at: t.updated_at,
                                updated_by: t.updated_by,
                            })
                            .collect();
                        let msg = WireMessage::AntiEntropySync {
                            from: self.local_id,
                            tasks: sync_tasks,
                        };
                        if let Some(peer_entry) = self.peers.get(*from).await {
                            if let Err(e) = self.peer_conns.send(peer_entry.addr, &msg).await {
                                debug!(%from, error = %e, "anti-entropy sync gönderilemedi");
                                self.peer_conns.evict(peer_entry.addr).await;
                            }
                        }
                    }
                }
                Ok(())
            }

            WireMessage::AntiEntropySync { from, tasks } => {
                if let Some(view) = &self.task_state_view {
                    let mut merged = 0u32;
                    for t in tasks {
                        let changed = view
                            .merge_remote(
                                t.task_id,
                                t.generation,
                                t.status.clone(),
                                t.assigned_to,
                                t.updated_at,
                                t.updated_by,
                            )
                            .await;
                        if changed {
                            merged += 1;
                        }
                    }
                    if merged > 0 {
                        info!(%from, merged, total = tasks.len(), "anti-entropy sync tamamlandı");
                    }
                }
                Ok(())
            }

            WireMessage::ChunkPush { key, data, .. } => {
                // Gelen chunk'ı local storage'a yaz.
                // Öğrenme notu: Replicator başka node'dan ChunkPush gönderir,
                // bu handler onu diske kaydeder. Böylece download sırasında
                // local ChunkManager'dan getirilebilir.
                if let Some(storage) = &self.chunk_storage {
                    match storage.put(*key, bytes::Bytes::copy_from_slice(data)).await {
                        Ok(_) => {
                            tracing::info!(%key, "chunk storage'a yazıldı (replication)");
                        }
                        Err(_) => {
                            tracing::debug!(%key, "chunk zaten var (replication dedup) — atlandı");
                        }
                    }
                }
                Ok(())
            }
            _ => self.inner.handle(peer, message).await,
        }
    }
}
