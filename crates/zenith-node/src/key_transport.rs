//! Grid key dağıtım köprüsü.
//!
//! İki görev:
//!
//! **Leader tarafı** (`KeyRequestHandler`):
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
use zenith_core::{NodeId, NodeInfo};
use zenith_net::{
    send_wire_message, DefaultMessageHandler, MessageHandler, PeerRegistry, WireMessage,
    WireTransport,
};
use zenith_security::{GridKey, GridKeyStore, KeyDistributor};

use crate::consensus_transport::PeerRegistryExt;

// ---------------------------------------------------------------------------
// Leader tarafı — inbound handler
// ---------------------------------------------------------------------------

/// `KeyRequest` mesajlarını yakalar, key'i döner.
/// Diğer mesaj tiplerini `DefaultMessageHandler`'a devreder.
#[derive(Debug)]
pub struct KeyRequestHandler {
    distributor: Arc<KeyDistributor>,
    local_id: NodeId,
    node_info: NodeInfo,
    peers: Arc<PeerRegistry>,
    transport: WireTransport,
    inner: DefaultMessageHandler,
}

impl KeyRequestHandler {
    #[must_use]
    pub fn new(
        distributor: Arc<KeyDistributor>,
        local_id: NodeId,
        node_info: NodeInfo,
        peers: Arc<PeerRegistry>,
        transport: WireTransport,
    ) -> Self {
        Self {
            distributor,
            local_id,
            node_info,
            peers,
            transport,
            inner: DefaultMessageHandler::new(),
        }
    }

    pub fn into_arc(self) -> Arc<Self> {
        Arc::new(self)
    }
}

#[async_trait]
impl MessageHandler for KeyRequestHandler {
    async fn handle(&self, peer: SocketAddr, message: WireMessage) -> zenith_core::Result<()> {
        match message {
            WireMessage::KeyRequest { from } => {
                debug!(%peer, %from, "grid key isteği alındı");

                let Some(key) = self.distributor.handle_key_request(from).await else {
                    warn!(%peer, %from, "key isteği karşılanamadı — key henüz yok");
                    return Ok(());
                };

                // Hedef adresini bul.
                let Some(target_addr) = self.peers.get_addr(from).await else {
                    warn!(%peer, %from, "key requester peer registry'de yok");
                    return Ok(());
                };

                let response = WireMessage::KeyResponse {
                    from: self.local_id,
                    key_bytes: key.to_vec(),
                };

                let ni = self.node_info.clone();
                let transport = self.transport.clone();
                tokio::spawn(async move {
                    if let Err(e) = send_wire_message(target_addr, ni, response, &transport).await {
                        warn!(%from, error = %e, "key response gönderilemedi");
                    } else {
                        info!(%from, "grid key gönderildi");
                    }
                });

                Ok(())
            }

            WireMessage::KeyResponse { from, key_bytes: _ } => {
                // Bu handler leader'da çalışır; follower key_receiver'da handle eder.
                // Leader'a da KeyResponse gelebilir (restart senaryosu) — yok say.
                debug!(%peer, %from, "leader'a key response geldi (görmezden gelindi)");
                Ok(())
            }

            other => self.inner.handle(peer, other).await,
        }
    }
}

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
    node_info: NodeInfo,
    peers: Arc<PeerRegistry>,
    store: Arc<GridKeyStore>,
    transport: WireTransport,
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

        match send_wire_message(leader_addr, node_info.clone(), request.clone(), &transport).await {
            Ok(()) => {
                info!(%local_id, %leader_id, "grid key isteği gönderildi");
                // Response `KeyResponseHandler` tarafından yakalanır —
                // burada sadece isteği gönderiyoruz.
                return;
            }
            Err(e) => {
                warn!(%local_id, %leader_id, attempt, error = %e, "key isteği gönderilemedi");
                if attempt < 3 {
                    tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
                }
            }
        }
    }

    warn!(%local_id, %leader_id, "3 denemede key isteği başarısız");
}

// ---------------------------------------------------------------------------
// Inbound KeyResponse handler — follower tarafı
// ---------------------------------------------------------------------------

/// Gelen `KeyResponse`'u yakalar ve `GridKeyStore`'a yazar.
///
/// `KeyRequestHandler` ile birleştirilebilir ama ayrı tutmak
/// leader/follower sorumluluklarını net ayırır.
#[derive(Debug)]
pub struct KeyResponseHandler {
    store: Arc<GridKeyStore>,
    local_id: NodeId,
    inner: DefaultMessageHandler,
}

impl KeyResponseHandler {
    #[must_use]
    pub fn new(local_id: NodeId, store: Arc<GridKeyStore>) -> Arc<Self> {
        Arc::new(Self {
            store,
            local_id,
            inner: DefaultMessageHandler::new(),
        })
    }
}

#[async_trait]
impl MessageHandler for KeyResponseHandler {
    async fn handle(&self, peer: SocketAddr, message: WireMessage) -> zenith_core::Result<()> {
        match message {
            WireMessage::KeyResponse { from, key_bytes } => {
                match GridKey::from_vec(key_bytes) {
                    Ok(key) => {
                        self.store.receive_key(key).await;
                        info!(
                            id = %self.local_id,
                            %from,
                            "grid key alındı ve kaydedildi"
                        );
                    }
                    Err(e) => {
                        warn!(id = %self.local_id, %from, error = %e, "geçersiz key bytes");
                    }
                }
                Ok(())
            }
            other => self.inner.handle(peer, other).await,
        }
    }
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
    node_info: NodeInfo,
    peers: Arc<PeerRegistry>,
    transport: WireTransport,
    raft: RaftMessageHandler,
    executor: TaskExecutor,
    cluster_registry: Option<Arc<zenith_system::ClusterRegistry>>,
    task_state_view: Option<Arc<zenith_system::TaskStateView>>,
    /// Chunk storage — gelen ChunkPush mesajlarını diske yazar.
    chunk_storage: Option<Arc<zenith_storage::ChunkManager>>,
    inner: DefaultMessageHandler,
}

impl ComposedKeyHandler {
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        local_id: NodeId,
        node_info: NodeInfo,
        distributor: Arc<KeyDistributor>,
        store: Arc<GridKeyStore>,
        peers: Arc<PeerRegistry>,
        transport: WireTransport,
        raft_handle: zenith_consensus::RaftHandle,
        task_tracker: Option<Arc<zenith_system::TaskTracker>>,
        cluster_registry: Option<Arc<zenith_system::ClusterRegistry>>,
        task_registry: Option<Arc<crate::task_registry::TaskRegistry>>,
        task_state_view: Option<Arc<zenith_system::TaskStateView>>,
        plugin_manager: Option<Arc<zenith_system::PluginManager>>,
        chunk_storage: Option<Arc<zenith_storage::ChunkManager>>,
    ) -> Arc<Self> {
        let mut executor = TaskExecutor::new(
            local_id,
            node_info.clone(),
            Arc::clone(&peers),
            transport.clone(),
        );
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
            node_info,
            peers,
            transport,
            raft: RaftMessageHandler::new(raft_handle),
            executor,
            cluster_registry,
            task_state_view,
            chunk_storage,
            inner: DefaultMessageHandler::new(),
        })
    }
}

#[async_trait]
impl MessageHandler for ComposedKeyHandler {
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
        }

        match &message {
            WireMessage::RaftConsensus { .. } => self.raft.handle(peer, message).await,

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
                let ni = self.node_info.clone();
                let t = self.transport.clone();
                tokio::spawn(async move {
                    if let Err(e) = send_wire_message(addr, ni, response, &t).await {
                        warn!(%from, error = %e, "key response gönderilemedi");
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
                            let _ = zenith_net::send_wire_message(
                                peer_entry.addr,
                                self.node_info.clone(),
                                msg,
                                &self.transport,
                            )
                            .await;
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
