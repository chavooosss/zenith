//! Node lifecycle: start, run loop, graceful shutdown.

use std::sync::Arc;

use tokio::select;
use tokio::sync::{mpsc, watch};
use tracing::{debug, info, warn};
use zenith_api::{ApiConfig, ApiServer, ApiState};
use zenith_consensus::{ConsensusEvent, RaftMessage, RaftNode};
use zenith_core::{
    now_epoch_millis, NodeEvent, NodeId, NodeState, ResourceLimits, Result, ZenithError,
    ZenithEvent,
};
use zenith_net::{NetworkConfig, NetworkService, PeerConnManager, WireTransport};
use zenith_security::{try_build, GridKeyStore, KeyDistributor};
use zenith_storage::{local_manager, StorageConfig};
use zenith_system::{
    detect_capability, ClusterRegistry, MonitorConfig, ReputationStore, SystemRuntime, TaskQueue,
    TaskScheduler, TaskTracker,
};

use crate::cluster_watcher::watch_cluster_events;
use crate::heartbeat_monitor::run_heartbeat_monitor;
use crate::load_broadcaster::run_load_broadcaster;
use crate::seed_connector::spawn_seed_connector;
use crate::state_gossip::run_state_gossip;
use crate::task_dispatcher::run_task_dispatcher;
use crate::task_registry::{register_builtins, TaskRegistry};

use crate::consensus_transport::run_raft_sender;
use crate::context::{NodeContext, ShutdownReason};
use crate::key_transport::{request_grid_key, ComposedKeyHandler};
use crate::replicator::{ReplicationPolicy, Replicator};

/// Drives the node from initialization through shutdown.
#[derive(Debug)]
pub struct NodeOrchestrator {
    ctx: Arc<NodeContext>,
}

impl NodeOrchestrator {
    #[must_use]
    pub fn new(ctx: Arc<NodeContext>) -> Self {
        Self { ctx }
    }

    #[must_use]
    pub fn context(&self) -> Arc<NodeContext> {
        Arc::clone(&self.ctx)
    }

    /// Runs the node until shutdown (Ctrl+C or explicit request).
    pub async fn run(self) -> Result<()> {
        let node_id = self.ctx.node_id();
        let listen = self.ctx.config().listen_addr().to_string();

        self.ctx.publish_node_event(NodeEvent::Starting {
            node_id,
            at: now_epoch_millis(),
        })?;
        info!(%node_id, %listen, "zenith node starting");

        // Kalıcı veri dizinlerini oluştur — persistence'ın çalışması için şart.
        // Eskiden yollar koda gömülüydü (/data) ve Docker dışında dizin
        // bulunamadığından persistence sessizce in-memory'e düşüyordu.
        let data_dir = self.ctx.config().data_dir.clone();
        let raft_dir = self.ctx.config().raft_dir();
        if let Err(e) = std::fs::create_dir_all(&raft_dir) {
            warn!(dir = %raft_dir.display(), error = %e, "veri dizini oluşturulamadı — persistence devre dışı kalabilir");
        } else {
            info!(data_dir = %data_dir.display(), "kalıcı veri dizini hazır");
        }

        let limits = ResourceLimits::default();

        let (sys_shutdown_tx, sys_shutdown_rx) = watch::channel(false);
        let system = SystemRuntime::new(
            MonitorConfig {
                limits: limits.clone(),
                ..MonitorConfig::default()
            },
            node_id,
            self.ctx.subscribe_state(),
            self.ctx.started_at(),
        );
        let metrics = Arc::clone(&system.metrics);

        let storage = local_manager(
            StorageConfig::new(self.ctx.config().storage_dir(), limits.max_chunk_bytes),
            self.ctx.events().clone(),
            node_id,
            Some(Arc::clone(&metrics)),
        )
        .await?;

        // Depolama metrikleri yalnızca yazma/silmede güncelleniyor; açılışta
        // diskteki gerçek durumdan kurulmazsa yeniden başlatılan node
        // "0 parça, 0 bayt" bildirir ve panelde boş görünür.
        storage.refresh_metrics().await;

        let security = try_build(self.ctx.config().tls.clone())?.map(Arc::new);
        let tls_active = security.is_some();
        if let Some(ctx) = &security {
            info!(mode = ?ctx.config().mode, "tls enabled for peer transport");
        }

        // Taşıma seçimi: config'te transport="quic" ise tüm node-to-node
        // trafik QUIC üzerinden (UDP, her zaman şifreli, NAT-uyumlu);
        // varsayılan tcp'de eski davranış (Plain/Tls).
        let is_quic = self.ctx.config().transport == zenith_infra::TransportKind::Quic;
        let nat_traversal = is_quic && self.ctx.config().nat_traversal;
        let grid_secret = self.ctx.config().jwt_secret.clone();

        // GÜVENLİ VARSAYILAN KONTROLÜ.
        //
        // `jwt_secret` yalnızca API şifresi değil, grid üyeliğinin tanımıdır:
        // keşif anonsları onunla HMAC'lenir ve QUIC mTLS'in sertifika kökü
        // ondan türetilir. Secret yoksa bu iki koruma da SESSİZCE devre dışı
        // kalıyordu — ağa erişen herkes kümeye katılabilir, sahte anons
        // yollayabilir. Kullanıcıya hiçbir uyarı gitmiyordu.
        //
        // Localhost'ta bu kabul edilebilir (tek makine, dış erişim yok).
        // Dış arayüze açılırken değil.
        match check_security_posture(
            grid_secret.is_some(),
            self.ctx.config().bind_addr,
            self.ctx.config().allow_insecure,
        )? {
            SecurityPosture::Secured => {}
            SecurityPosture::LocalOnlyUnsecured => {
                warn!(
                    "jwt_secret ayarlanmamış — grid üyeliği doğrulaması ve mTLS devre dışı. \
                     Yalnızca localhost'a bağlanıldığı için başlatmaya izin verildi."
                );
            }
            SecurityPosture::ExposedUnsecured => {
                warn!(
                    bind = %self.ctx.config().bind_addr,
                    "GÜVENSİZ: jwt_secret yok ve node dış arayüze açık — grid üyeliği \
                     doğrulanmıyor (allow_insecure ile açıkça izin verildi)"
                );
            }
        }

        let mut prebuilt_quic_server = None;
        let mut discovered_public = None;

        let transport = if nat_traversal {
            // NAT traversal: STUN ile public adres keşfi + hole punching için
            // TEK endpoint (accept ve connect aynı UDP soketinden — aynı NAT
            // mapping). Endpoint hem serve_quic'e hem transport'a verilir.
            match zenith_net::make_server_endpoint_with_stun(
                self.ctx.config().listen_addr(),
                &self.ctx.config().tls,
                grid_secret.as_deref(),
                zenith_net::DEFAULT_STUN_SERVERS,
            ) {
                Ok((endpoint, public)) => {
                    if let Some(p) = public {
                        info!(%node_id, public = %p, "NAT traversal: public adres keşfedildi + advertise edilecek");
                    }
                    discovered_public = public;
                    prebuilt_quic_server = Some(endpoint.clone());
                    WireTransport::quic_with_endpoint(
                        endpoint,
                        &self.ctx.config().tls,
                        grid_secret.as_deref(),
                    )
                }
                Err(e) => {
                    warn!(error = %e, "STUN endpoint kurulamadı — normal QUIC'e düşülüyor");
                    WireTransport::quic(&self.ctx.config().tls, grid_secret.as_deref())?
                }
            }
        } else if is_quic {
            // jwt_secret grid üyeliğini tanımlar — QUIC mTLS için CA kökü
            // olarak kullanılır (secret'ı bilen = grid üyesi). Yoksa
            // doğrulamasız dev moduna düşer (LAN/tek-makine).
            let t = WireTransport::quic(&self.ctx.config().tls, grid_secret.as_deref())?;
            info!(%node_id, "quic transport aktif (comm_port UDP)");
            t
        } else {
            WireTransport::from_security(security.clone())
        };
        // PeerConnManager: TLS hazır olduktan sonra oluştur — doğru transport kullanılır.
        let peer_conns =
            PeerConnManager::new(self.ctx.node_info(), transport.clone(), security.clone());

        // --- Raft kurulumu ---
        // Outbound mesaj kanalı: RaftNode → run_raft_sender → TCP.
        let (raft_msg_tx, raft_msg_rx) = mpsc::channel::<(NodeId, RaftMessage)>(256);
        // Consensus event kanalı: BecameLeader, EntryCommitted, vb.
        let (raft_event_tx, raft_event_rx) = mpsc::channel::<ConsensusEvent>(64);
        // Raft alt görevleri için ortak shutdown sinyali.
        let (raft_shutdown_tx, raft_shutdown_rx) = watch::channel(false);

        // --- Grid key kurulumu ---
        let key_store = GridKeyStore::new();
        let key_distributor = Arc::new(KeyDistributor::new(node_id, Arc::clone(&key_store)));

        // Kalıcı Raft storage — term/vote/log restart'ı atlatır (çifte oy ve
        // log kaybı önlenir). Açılamazsa in-memory'ye düşer (eski davranış).
        let raft_storage: Box<dyn zenith_consensus::RaftStorage> =
            match zenith_consensus::FileRaftStorage::open(raft_dir.join("consensus")).await {
                Ok(s) => {
                    info!(%node_id, dir = %raft_dir.join("consensus").display(), "kalıcı raft storage açıldı");
                    Box::new(s)
                }
                Err(e) => {
                    warn!(error = %e, "kalıcı raft storage açılamadı — in-memory kullanılıyor");
                    Box::new(zenith_consensus::MemoryStorage::new())
                }
            };
        let (mut raft_node, raft_handle, raft_cmd_rx) =
            RaftNode::with_storage(node_id, vec![], raft_msg_tx, raft_event_tx, raft_storage);
        if let Err(e) = raft_node.restore_from_storage().await {
            warn!(error = %e, "raft state restore edilemedi — sıfırdan başlanıyor");
        }
        // Peer listesi seed/discovery ile sonradan dolar — grace period olmadan
        // her node açılışta kendini tek-node cluster sanıp lider seçer
        // (bootstrap split-brain, ZENITH-CONSENSUS-002).
        raft_node.set_bootstrap_grace(std::time::Duration::from_millis(
            zenith_consensus::BOOTSTRAP_GRACE_MS,
        ));

        // KV store — Raft'ın durum makinesi. Raft döngüsü başlamadan ÖNCE
        // kurulmalı: compaction sırasında fotoğrafı bu üretir ve çok geride
        // kalmış node'lara gönderilecek olan odur. Bağlanmazsa compaction hiç
        // çalışmaz (fotoğrafsız log kırpmak, geride kalanı kalıcı olarak
        // dışarıda bırakırdı).
        let kv_path = self.ctx.config().kv_db_path();
        let kv_store = if kv_path.parent().is_some_and(|p| p.exists()) {
            zenith_system::KvStore::open(&kv_path).unwrap_or_else(|e| {
                warn!(error = %e, "kv sqlite açılamadı, in-memory kullanılıyor");
                zenith_system::KvStore::new()
            })
        } else {
            zenith_system::KvStore::new()
        };
        raft_node.set_state_snapshot(crate::kv_snapshot::KvSnapshot::new(Arc::clone(&kv_store)));
        info!(%node_id, "kv durum makinesi raft fotoğraf arayüzüne bağlandı");

        // Gelen TCP mesajlarını Raft + Key + Task + Load handler'larına yönlendir.
        let shared_peers = Arc::new(zenith_net::PeerRegistry::new());

        // SQLite persistent storage — <data_dir>/raft-state/tasks.db
        let task_store = match zenith_system::TaskStore::open(&raft_dir.join("tasks.db")) {
            Ok(store) => {
                let store = Arc::new(store);
                info!(count = store.count(), "SQLite task store yüklendi");
                Some(store)
            }
            Err(e) => {
                warn!(error = %e, "SQLite task store açılamadı — in-memory mod");
                None
            }
        };

        let task_tracker = if let Some(store) = task_store {
            TaskTracker::with_store(store)
        } else {
            TaskTracker::new()
        };
        let task_queue = TaskQueue::new();
        let cluster_registry = ClusterRegistry::new();
        let task_registry = TaskRegistry::new();
        let task_state_view = zenith_system::TaskStateView::new();
        register_builtins(&task_registry).await;

        // Plugin manager — WASM plugin'lerini yönetir.
        let plugin_manager = zenith_system::PluginManager::new();

        // Phi accrual failure detector — gelen mesajlarla beslenir
        // (key_transport), heartbeat monitor phi eşiğini denetler.
        let phi_detector = Arc::new(tokio::sync::RwLock::new(zenith_system::PhiDetector::new()));

        let combined_handler: Arc<dyn zenith_net::MessageHandler> = ComposedKeyHandler::new(
            node_id,
            Arc::clone(&key_distributor),
            Arc::clone(&key_store),
            Arc::clone(&shared_peers),
            Arc::clone(&peer_conns),
            raft_handle.clone(),
            Some(Arc::clone(&task_tracker)),
            Some(Arc::clone(&cluster_registry)),
            Some(Arc::clone(&task_registry)),
            Some(Arc::clone(&task_state_view)),
            Some(Arc::clone(&plugin_manager)),
            Some(Arc::clone(&storage)),
            Some(Arc::clone(&phi_detector)),
            Some(self.ctx.events().clone()),
        );

        // Node capability'sini tespit et — discovery announce'a eklenecek.
        let mut capability = detect_capability();
        // Raft oy hakkı capability bayrağıyla duyurulur: peer'lar bu bayrağa
        // bakarak kimin voter kimin learner olduğunu ayırt eder.
        let is_voter = self.ctx.config().raft_voter;
        if is_voter {
            capability.features = capability
                .features
                .with(zenith_core::CapabilityFlags::CONSENSUS_VOTER);
        }
        raft_node.set_voter(is_voter);
        // Yeteneği el sıkışma katmanına duyur: peer'lar bu node'u seed/NAT
        // üzerinden tanıdığında da voter/learner ayrımını yapabilsin.
        zenith_net::set_local_capability(capability.clone());

        // Deney kipi: yapay ağ gecikmesi. Üretimde 0 (etkisiz).
        let sim_latency = self.ctx.config().simulated_latency_ms;
        if sim_latency > 0 {
            zenith_net::set_simulated_latency_ms(sim_latency);
            warn!(
                %node_id,
                latency_ms = sim_latency,
                "DENEY KİPİ: alınan her mesaja yapay gecikme ekleniyor — üretim kurulumu değildir"
            );
        }
        info!(
            %node_id,
            raft_voter = is_voter,
            "consensus rolü: {}",
            if is_voter { "voter (oy kullanır)" } else { "learner (replikasyon alır, oy kullanmaz)" }
        );
        info!(
            cpu_cores = capability.cpu_cores,
            ram_mb = capability.ram_mb,
            disk_mb = capability.disk_mb,
            os = %capability.os,
            arch = %capability.arch,
            "node capability tespit edildi"
        );

        // NetworkConfig: message_handler'ı ayrı ayarla (alan pub).
        let mut net_config = NetworkConfig::new(
            self.ctx.config().listen_addr(),
            self.ctx.config().discovery_port,
            self.ctx.node_info(),
            self.ctx.events().clone(),
            Some(Arc::clone(&metrics)),
            security,
        );
        net_config.message_handler = Some(Arc::clone(&combined_handler));
        net_config.capability = Some(capability.clone());
        // Discovery anonsları grid secret'la HMAC'lenir — secret'ı bilmeyenin
        // anonsu roster'a giremez (ZENITH-SEC-DISCOVERY düzeltmesi).
        net_config.grid_secret = grid_secret.clone();
        // QUIC seçildiyse NetworkService de QUIC accept döngüsünü kurmalı.
        if transport.is_quic() {
            net_config.wire_transport = Some(transport.clone());
        }
        // STUN ile public adres keşfedildiyse: peer'lara bu adresi advertise
        // et (handshake'te bu listen_addr gider) ve önceden kurulmuş endpoint'i
        // kullan — böylece STUN'un açtığı NAT mapping'i QUIC devralır.
        if let Some(endpoint) = prebuilt_quic_server {
            net_config.prebuilt_quic_server = Some(endpoint);
        }
        if let Some(public) = discovered_public {
            info!(%node_id, %public, "advertise adresi public endpoint olarak ayarlandı");
            net_config.node_info.listen_addr = public;
        }

        let net = NetworkService::new(net_config).with_peers(Arc::clone(&shared_peers));
        let net_handle = net.spawn();
        let peers = net_handle.service().peers();

        // Kendimizi ClusterRegistry'ye kaydet — capability bilgisiyle.
        cluster_registry
            .node_discovered(node_id, Some(capability))
            .await;

        // Dead node'ları periyodik temizle — 2 dakikadan fazla dead olanları sil.
        // Öğrenme notu: Chaos testinde total node sayısı şişiyordu.
        // Her 60 saniyede bir 2 dakikadan uzun dead olan node'ları registry'den çıkar.
        cluster_registry.spawn_cleanup(
            std::time::Duration::from_secs(60),
            2 * 60 * 1000, // 2 dakika ms cinsinden
            raft_shutdown_rx.clone(),
        );
        // Seed peer'lara bağlan (Docker/NAT ortamları için) — retry ile.
        spawn_seed_connector(
            self.ctx.config().seed_peers.clone(),
            self.ctx.node_info(),
            net_handle.service().peers(),
            transport.clone(),
            self.ctx.events().clone(),
            raft_shutdown_rx.clone(),
        );

        // Raft outbound sender: (NodeId, RaftMessage) → TCP WireMessage::RaftConsensus.
        tokio::spawn(run_raft_sender(
            node_id,
            raft_msg_rx,
            Arc::clone(&peers),
            self.ctx.node_info(),
            transport.clone(),
            Arc::clone(&peer_conns),
            raft_shutdown_rx.clone(),
        ));

        // Ana Raft döngüsü — election, heartbeat, log replication.
        tokio::spawn(raft_node.run(raft_cmd_rx, raft_shutdown_rx.clone()));

        // Consensus event watcher: BecameLeader → key üret / istek gönder.
        // Aynı zamanda EntryCommitted → kv_store'a apply edilecek
        // (KvStore aşağıda oluştuktan sonra ayrı bir consumer ile).
        // Bu yüzden mpsc → broadcast'e fan-out edilir.
        let (raft_event_broadcast, _) = tokio::sync::broadcast::channel::<ConsensusEvent>(64);
        let raft_event_broadcast_tx = raft_event_broadcast.clone();
        {
            let mut event_rx = raft_event_rx;
            let mut consensus_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        changed = consensus_shutdown.changed() => {
                            if changed.is_ok() && *consensus_shutdown.borrow() { break; }
                        }
                        event = event_rx.recv() => {
                            match event {
                                Some(ev) => {
                                    let _ = raft_event_broadcast_tx.send(ev);
                                }
                                None => break,
                            }
                        }
                    }
                }
            });
        }

        {
            let key_dist = Arc::clone(&key_distributor);
            let key_st = Arc::clone(&key_store);
            let peers_clone = Arc::clone(&peers);
            let key_peer_conns = Arc::clone(&peer_conns);
            let mut event_rx = raft_event_broadcast.subscribe();
            let mut consensus_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        changed = consensus_shutdown.changed() => {
                            if changed.is_ok() && *consensus_shutdown.borrow() { break; }
                        }
                        event = event_rx.recv() => {
                            match event {
                                Ok(ConsensusEvent::BecameLeader { term }) => {
                                    info!(term, "lider olundu — grid key üretiliyor");
                                    key_dist.on_became_leader().await;
                                }
                                Ok(ConsensusEvent::LostLeadership { term }) => {
                                    debug!(term, "liderlik kaybedildi");
                                }
                                Ok(ConsensusEvent::LeaderElected { leader_id, term }) => {
                                    if leader_id != node_id && !key_st.has_key().await {
                                        info!(%leader_id, term, "lider bulundu — key isteği gönderiliyor");
                                        let st = Arc::clone(&key_st);
                                        let pr = Arc::clone(&peers_clone);
                                        let pc = Arc::clone(&key_peer_conns);
                                        tokio::spawn(async move {
                                            request_grid_key(node_id, leader_id, pr, st, pc).await;
                                        });
                                    }
                                }
                                Ok(_) => {}
                                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                                // Closed'da çık — yoksa recv anında dönüp sıcak döngü olur.
                                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                            }
                        }
                    }
                }
            });
        }

        // Discovery olaylarını dinle → Raft üyeliğini dinamik güncelle.
        //
        // Peer'lar voter ve learner olarak ayrılır: `CONSENSUS_VOTER` bayrağını
        // duyuran node'lar quorum'a girer, geri kalanlar learner olur
        // (replikasyon alır, oy kullanmaz). Bayrağı henüz bilinmeyen peer
        // temkinli biçimde learner sayılır — capability geldiğinde periyodik
        // yeniden sınıflandırma onu voter'a taşır.
        {
            let raft_handle_peers = raft_handle.clone();
            let watcher_peers = Arc::clone(&shared_peers);
            let mut event_rx = self.ctx.events().subscribe();
            let mut peer_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(async move {
                let mut known_peers: Vec<NodeId> = vec![];
                let mut last_sent: Option<(Vec<NodeId>, Vec<NodeId>)> = None;
                let mut reclassify = tokio::time::interval(std::time::Duration::from_secs(5));

                loop {
                    tokio::select! {
                        biased;

                        changed = peer_shutdown.changed() => {
                            if changed.is_ok() && *peer_shutdown.borrow() {
                                debug!("raft peer watcher shutting down");
                                break;
                            }
                        }

                        _ = reclassify.tick() => {
                            push_membership(
                                &raft_handle_peers,
                                &watcher_peers,
                                &known_peers,
                                &mut last_sent,
                            )
                            .await;
                        }

                        result = event_rx.recv() => {
                            match result {
                                Ok(ZenithEvent::Node(NodeEvent::PeerDiscovered { peer, .. })) => {
                                    let pid = peer.node_id;
                                    if !known_peers.contains(&pid) {
                                        known_peers.push(pid);
                                        push_membership(
                                            &raft_handle_peers,
                                            &watcher_peers,
                                            &known_peers,
                                            &mut last_sent,
                                        )
                                        .await;
                                    }
                                }
                                Ok(ZenithEvent::Node(NodeEvent::PeerLost { node_id: pid, .. })) => {
                                    known_peers.retain(|id| *id != pid);
                                    push_membership(
                                        &raft_handle_peers,
                                        &watcher_peers,
                                        &known_peers,
                                        &mut last_sent,
                                    )
                                    .await;
                                }
                                // Diğer event tipleri — ilgilenmiyoruz.
                                Ok(_) => {}
                                // Lagged: bus taştı — watcher yaşamaya devam etmeli,
                                // yoksa Raft peer listesi bir daha hiç güncellenmez.
                                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                                    warn!(skipped = n, "raft peer watcher event bus'ta geride kaldı");
                                }
                                // Kanal kapandı — çık.
                                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                            }
                        }
                    }
                }
            });
        }

        // ClusterRegistry event watcher — PeerDiscovered/PeerLost dinler + task retry.
        {
            let reg = Arc::clone(&cluster_registry);
            let peers_for_cluster = net_handle.service().peers();
            let cluster_sub = self.ctx.events().subscribe();
            let cluster_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(watch_cluster_events(
                reg,
                peers_for_cluster,
                Some(Arc::clone(&task_tracker)),
                Some(Arc::clone(&task_queue)),
                zenith_core::EventSubscriber::new(cluster_sub),
                cluster_shutdown,
            ));
        }

        // Heartbeat Monitor — ölü peer'ları tespit edip PeerLost event'i yayar
        // (phi accrual adaptif tespit + 120sn sabit timeout fallback).
        {
            let hb_peers = net_handle.service().peers();
            let hb_phi = Arc::clone(&phi_detector);
            let hb_events = self.ctx.events().clone();
            let hb_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(run_heartbeat_monitor(
                hb_peers,
                hb_phi,
                hb_events,
                hb_shutdown,
            ));
        }

        // Load Broadcaster — her 5 saniyede yük bilgisi yayınlar.
        {
            let lb_peers = net_handle.service().peers();
            let lb_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(run_load_broadcaster(
                node_id,
                Arc::clone(&metrics),
                lb_peers,
                Arc::clone(&cluster_registry),
                Arc::clone(&peer_conns),
                self.ctx.started_at(),
                lb_shutdown,
            ));
        }

        // Replicator — chunk'ları peer'lara push eder.
        // ReputationStore: replication + task scheduling ikisi de kullanır.
        let reputation_store = ReputationStore::new();

        // Reactive State Gossip — task state değiştiğinde anında peer'lara push.
        {
            let sg_peers = net_handle.service().peers();
            let sg_shutdown = raft_shutdown_rx.clone();
            let sg_rx = task_tracker.subscribe_changes();
            tokio::spawn(run_state_gossip(
                node_id,
                sg_peers,
                Arc::clone(&peer_conns),
                Arc::clone(&task_state_view),
                sg_rx,
                sg_shutdown,
            ));
        }

        // Predictive scheduler — her 10 sn'de cluster registry'den yük örneği
        // toplar (360 örnek = 1 saat pencere), Holt smoothing ile 5 dk
        // sonrasını tahmin eder. TaskScheduler yeterli güvende (≥0.3, ~90 sn
        // veri) anlık yük yerine bu tahmini kullanır.
        let predictive = Arc::new(tokio::sync::RwLock::new(
            zenith_system::PredictiveScheduler::new(),
        ));
        {
            let pred_feed = Arc::clone(&predictive);
            let pred_registry = Arc::clone(&cluster_registry);
            let mut pred_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        changed = pred_shutdown.changed() => {
                            if changed.is_ok() && *pred_shutdown.borrow() { break; }
                        }
                        _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => {
                            let nodes = pred_registry.alive_nodes().await;
                            let mut pred = pred_feed.write().await;
                            for n in nodes {
                                pred.record_metrics(n.node_id, zenith_system::MetricSample {
                                    cpu_percent: f64::from(n.load.cpu_percent),
                                    ram_used_mb: n.load.ram_used_mb as f64,
                                    active_tasks: n.load.active_tasks,
                                    net_io_bps: 0.0,
                                    timestamp: std::time::Instant::now(),
                                });
                            }
                        }
                    }
                }
            });
        }

        // TaskScheduler — capability-aware dağıtık görev kuyruğu.
        let task_scheduler = Arc::new(
            TaskScheduler::new(
                Arc::clone(&cluster_registry),
                Arc::clone(&reputation_store),
                node_id,
            )
            .with_predictive(Arc::clone(&predictive)),
        );
        info!(%node_id, "task scheduler hazır (tahmine dayalı yerleşim aktif)");

        // Anti-entropy — periyodik digest karşılaştırma ile consistency.
        {
            let ae_peers = Arc::clone(&peers);
            let ae_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(crate::anti_entropy::run_anti_entropy(
                node_id,
                ae_peers,
                Arc::clone(&peer_conns),
                Arc::clone(&task_state_view),
                ae_shutdown,
            ));
        }

        // Task dispatcher — kuyruğu periyodik yoklayıp task'ları node'lara atar.
        {
            let disp_queue = Arc::clone(&task_queue);
            let disp_scheduler = Arc::clone(&task_scheduler);
            let disp_tracker = Arc::clone(&task_tracker);
            let disp_peers = net_handle.service().peers();
            let disp_handler = Arc::clone(&combined_handler);
            let disp_info = self.ctx.node_info();
            let disp_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(run_task_dispatcher(
                disp_queue,
                disp_scheduler,
                disp_tracker,
                disp_peers,
                disp_handler,
                disp_info,
                Arc::clone(&peer_conns),
                Arc::clone(&key_store),
                disp_shutdown,
            ));
        }

        let (repl_shutdown_tx, repl_shutdown_rx) = watch::channel(false);
        let replicator = Replicator::new(
            node_id,
            ReplicationPolicy,
            Arc::clone(&storage),
            net_handle.service().peers(),
            self.ctx.events().clone(),
            transport.clone(),
            self.ctx.node_info(),
        );
        tokio::spawn(replicator.run(repl_shutdown_rx));

        let sys_task = system.spawn(sys_shutdown_rx);

        let (api_shutdown_tx, api_shutdown_rx) = watch::channel(false);
        let ctx_shutdown = Arc::clone(&self.ctx);
        let api_addr = self.ctx.config().api_addr();
        let api_state = ApiState::new(
            self.ctx.node_info(),
            self.ctx.subscribe_state(),
            self.ctx.started_at(),
            metrics,
            limits,
            Some(storage),
            Arc::new(move || {
                ctx_shutdown.request_shutdown(ShutdownReason::Requested);
            }),
        );

        // Eksik shard'lar peer'lardan getirilirken replikasyonun kullandığı
        // taşımanın aynısı kullanılsın: TLS/QUIC yapılandırıldıysa bu çağrılar
        // da şifreli gider. Bağlanmazsa parça getirme tamamen devre dışı kalır.
        let api_state = api_state.with_wire_transport(transport);

        // JWT secret: config'de varsa kullan, yoksa otomatik üret.
        let jwt_secret = if let Some(secret) = self.ctx.config().jwt_secret.clone() {
            secret
        } else {
            // İki UUID birleştirerek 64 karakter secret üret.
            let secret = format!(
                "{}{}",
                zenith_core::NodeId::new(),
                zenith_core::NodeId::new()
            )
            .replace('-', "");
            info!("JWT secret otomatik üretildi (config'de jwt_secret tanımlayarak sabitleyebilirsiniz)");
            secret
        };
        let api_state = api_state.with_jwt_secret(jwt_secret.clone());

        // Başlangıç token'ı üret ve logla.
        match zenith_api::generate_token("admin", vec!["admin".into()], 86400, &jwt_secret) {
            Ok(token) => {
                info!(token = %token, "başlangıç JWT token (24h geçerli)");
                // Token dosyası veri dizinine yazılır. Eskiden "/tmp/zenith_token"
                // sabit yazılıydı: Windows'ta böyle bir dizin yok, dolayısıyla
                // yazma sessizce başarısız oluyordu. Veri dizini her platformda
                // mevcut ve konumu config'ten biliniyor — çok makineli
                // kurulumlarda token'ı her node'da aynı göreli yoldan okumak
                // için de gerekli.
                let token_path = self.ctx.config().data_dir.join("zenith_token");
                match std::fs::write(&token_path, &token) {
                    Ok(()) => {
                        restrict_token_file(&token_path);
                        info!(path = %token_path.display(), "token dosyaya yazıldı");
                    }
                    Err(e) => {
                        warn!(path = %token_path.display(), error = %e, "token dosyaya yazılamadı");
                    }
                }
            }
            Err(e) => {
                warn!(error = %e, "başlangıç token'ı üretilemedi");
            }
        }
        // Task queue ve tracker'ı API'ye bağla.
        let recovery_queue = Arc::clone(&task_queue);
        let recovery_tracker = Arc::clone(&task_tracker);
        let api_state = api_state.with_tasks(task_queue, task_tracker);
        // Load agent — yük eşiği aşılınca task'ları otomatik migrate eder.
        crate::load_agent::spawn_load_agent(
            node_id,
            Arc::clone(&recovery_tracker),
            Arc::clone(&recovery_queue),
            Arc::clone(&cluster_registry),
            raft_shutdown_rx.clone(),
        );
        // Cluster registry'yi API'ye bağla.
        let api_state = api_state.with_cluster(Arc::clone(&cluster_registry));
        let api_state = api_state.with_peers(Arc::clone(&peers));
        let api_state = api_state.with_state_view(Arc::clone(&task_state_view));

        let api_state = api_state.with_kv_store(Arc::clone(&kv_store));
        let api_state = api_state.with_raft_handle(raft_handle.clone());
        info!(%node_id, "kv store + raft handle hazır");

        // EntryCommitted → KV apply (Raft state machine).
        // Tüm node'lar (lider dahil) commit edilmiş entry'leri burada apply eder.
        // Bu sayede cluster genelinde KV state tutarlı kalır.
        {
            let kv = Arc::clone(&kv_store);
            let mut event_rx = raft_event_broadcast.subscribe();
            let mut consensus_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        changed = consensus_shutdown.changed() => {
                            if changed.is_ok() && *consensus_shutdown.borrow() { break; }
                        }
                        event = event_rx.recv() => {
                            if let Ok(ConsensusEvent::EntryCommitted { index, command }) = event {
                                apply_committed_entry(&kv, index, &command).await;
                            }
                        }
                    }
                }
            });
        }

        // Audit logger — enterprise feature.
        let audit_logger = zenith_enterprise::AuditLogger::new(1000);
        let api_state = api_state.with_audit_logger(Arc::clone(&audit_logger));
        info!(%node_id, "audit logger hazır");

        // Plugin manager.
        let api_state = api_state.with_plugin_manager(Arc::clone(&plugin_manager));
        info!(%node_id, "plugin manager hazır");

        // Distributed file store (100MB limit per file) — SQLite ile kalıcı.
        // Böylece dosya metadata'sı (+ origin node'da veri) restart'ı atlatır.
        let files_db = self.ctx.config().files_db_path();
        let file_store = match zenith_system::FileStore::open(&files_db, 100 * 1024 * 1024) {
            Ok(fs) => {
                info!(%node_id, path = %files_db.display(), "file store SQLite ile açıldı");
                fs
            }
            Err(e) => {
                warn!(error = %e, "file store SQLite açılamadı — in-memory kullanılıyor");
                zenith_system::FileStore::new(100 * 1024 * 1024)
            }
        };
        let api_state = api_state.with_file_store(Arc::clone(&file_store));
        info!(%node_id, "file store hazır");
        // Fonksiyon listesini API'ye bağla.
        let functions = task_registry.list_functions().await;
        let api_state = api_state.with_functions(functions);

        // Pipeline executor callback'i — TaskRegistry'ye doğrudan erişim.
        let reg = Arc::clone(&task_registry);
        let pipeline_exec: zenith_api::PipelineExecutor =
            Arc::new(move |name: String, input: Vec<u8>| {
                let reg = Arc::clone(&reg);
                Box::pin(async move { reg.execute(&name, input).await })
            });
        let api_state = api_state.with_pipeline_executor(pipeline_exec);
        let api_state = api_state.with_tls(tls_active);

        // İSTEMCİ API'SİNİN TAŞIMASI.
        //
        // Panel, CLI ve curl operator token'ını `Authorization` başlığında
        // taşır. Düz HTTP'de bu token ve dosya içeriği ağda açıkta gider —
        // node dış arayüze bağlıysa aynı ağdaki herkes okuyabilir.
        let api = ApiServer::new(ApiConfig::new(api_addr), api_state);
        let api = match decide_api_transport(self.ctx.config().bind_addr, grid_secret.is_some()) {
            ApiTransport::PlainLoopback => api,
            ApiTransport::Tls => {
                let secret = grid_secret
                    .as_deref()
                    .ok_or_else(|| ZenithError::Internal("api tls: secret yok".into()))?;
                let server_name = match self.ctx.config().tls.server_name.as_str() {
                    "" => "zenith.local",
                    name => name,
                };
                let tls = zenith_security::build_api_server_config(secret, server_name)?;
                info!(
                    %api_addr,
                    "istemci api'si TLS ile dinliyor — sertifika jwt_secret'tan türetildi"
                );
                api.with_tls(tls)
            }
            ApiTransport::PlainExposed => {
                warn!(
                    %api_addr,
                    "GÜVENSİZ: istemci api'si dış arayüzde ve şifresiz — operator token'ı \
                     ve dosya içeriği ağda açıkta gidiyor (jwt_secret yok, allow_insecure \
                     ile açıkça izin verildi)"
                );
                api
            }
        };
        let api_task = api.spawn(api_shutdown_rx);

        self.ctx.set_state(NodeState::Running);
        self.ctx.publish_node_event(NodeEvent::Started {
            node_id,
            listen_addr: listen.clone(),
            at: now_epoch_millis(),
        })?;
        info!(%node_id, %listen, %api_addr, "zenith node running");

        // Restart sonrası: SQLite'dan yüklenen pending task'ları kuyruğa geri ekle.
        {
            let pending = recovery_tracker.pending_for_requeue().await;
            if !pending.is_empty() {
                let count = pending.len();
                for task in pending {
                    recovery_queue.push(task).await;
                }
                info!(
                    count,
                    "pending task'lar kuyruğa geri eklendi (restart recovery)"
                );
            }
        }

        let reason = self.wait_shutdown().await;

        // Raft alt görevlerini durdur (sender, loop, peer watcher).
        let _ = raft_shutdown_tx.send(true);

        // Replicator'ı durdur.
        let _ = repl_shutdown_tx.send(true);

        let _ = api_shutdown_tx.send(true);
        match api_task.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => warn!(error = %e, "api task exited with error"),
            Err(e) => {
                return Err(ZenithError::Internal(format!("api task panicked: {e}")));
            }
        }

        let _ = sys_shutdown_tx.send(true);
        if let Err(e) = sys_task.await {
            return Err(ZenithError::Internal(format!("system task panicked: {e}")));
        }

        net_handle.stop();
        net_handle.wait().await?;

        self.shutdown(reason, recovery_tracker).await
    }

    async fn wait_shutdown(&self) -> ShutdownReason {
        let mut shutdown_rx = self.ctx.subscribe_shutdown();

        select! {
            res = tokio::signal::ctrl_c() => {
                match res {
                    Ok(()) => ShutdownReason::CtrlC,
                    Err(e) => {
                        warn!(error = %e, "failed to listen for ctrl-c");
                        ShutdownReason::CtrlC
                    }
                }
            }
            () = async {
                loop {
                    if shutdown_rx.changed().await.is_err() {
                        break;
                    }
                    if shutdown_rx.borrow().is_some() {
                        break;
                    }
                }
            } => {
                shutdown_rx.borrow().unwrap_or(ShutdownReason::Requested)
            }
        }
    }

    async fn shutdown(self, reason: ShutdownReason, tracker: Arc<TaskTracker>) -> Result<()> {
        let node_id = self.ctx.node_id();
        let drain_ms = self.ctx.config().drain_timeout_ms;
        info!(%node_id, ?reason, drain_ms, "zenith node shutting down — graceful drain starting");

        self.ctx.set_state(NodeState::Draining);
        self.ctx.publish_node_event(NodeEvent::Stopping {
            node_id,
            at: now_epoch_millis(),
        })?;

        // 1. Aktif task'ların tamamlanmasını bekle (drain_timeout kadar).
        let drain_deadline =
            tokio::time::Instant::now() + std::time::Duration::from_millis(drain_ms);

        loop {
            let active = tracker.active().await;
            let in_flight = active.len();

            if in_flight == 0 {
                // Task kalmasa bile minimum drain süresi kadar bekle.
                let remaining =
                    drain_deadline.saturating_duration_since(tokio::time::Instant::now());
                if !remaining.is_zero() {
                    info!(%node_id, "all tasks completed — waiting remaining drain time");
                    tokio::time::sleep(remaining).await;
                }
                info!(%node_id, "drain complete — no in-flight tasks");
                break;
            }

            if tokio::time::Instant::now() >= drain_deadline {
                warn!(
                    %node_id,
                    in_flight,
                    "drain timeout — re-queuing remaining tasks"
                );

                // 2. Tamamlanmamış task'ları pending'e çevir → diğer node'lar alacak.
                let pending = tracker.pending_for_requeue().await;
                if !pending.is_empty() {
                    info!(
                        %node_id,
                        count = pending.len(),
                        "tasks returned to pending for redistribution"
                    );
                }
                break;
            }

            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }

        // 3. Cluster'dan ayrıl.
        info!(%node_id, "leaving cluster");

        self.ctx.set_state(NodeState::Stopped);
        self.ctx.publish_node_event(NodeEvent::Stopped {
            node_id,
            at: now_epoch_millis(),
        })?;
        info!(%node_id, "zenith node stopped — graceful drain complete");
        Ok(())
    }
}

/// Açılıştaki güvenlik duruşu.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SecurityPosture {
    /// Grid secret var — keşif HMAC'li, mTLS kökü türetilebilir.
    Secured,
    /// Secret yok ama yalnızca localhost dinleniyor — dış erişim yok.
    LocalOnlyUnsecured,
    /// Secret yok, dışa açık; kullanıcı riski açıkça kabul etmiş.
    ExposedUnsecured,
}

/// Güvenli varsayılan denetimi.
///
/// `jwt_secret` yalnızca API şifresi değil, **grid üyeliğinin tanımıdır**:
/// keşif anonsları onunla HMAC'lenir ve QUIC mTLS'in sertifika kökü ondan
/// türetilir. Secret yoksa bu iki koruma da sessizce devre dışı kalır — ağa
/// erişen herkes kümeye katılabilir, sahte anons yollayabilir. Eskiden bu
/// durumda hiçbir uyarı verilmiyordu.
///
/// Localhost'ta secret'sız çalışmak kabul edilebilir (dış erişim yok).
/// Dış arayüze açılırken değil: bu durumda ya secret verilmeli ya da risk
/// `allow_insecure` ile açıkça kabul edilmeli.
fn check_security_posture(
    has_secret: bool,
    bind: std::net::IpAddr,
    allow_insecure: bool,
) -> Result<SecurityPosture> {
    if has_secret {
        return Ok(SecurityPosture::Secured);
    }
    if bind.is_loopback() {
        return Ok(SecurityPosture::LocalOnlyUnsecured);
    }
    if allow_insecure {
        return Ok(SecurityPosture::ExposedUnsecured);
    }
    Err(ZenithError::Internal(format!(
        "güvensiz kurulum reddedildi: jwt_secret ayarlanmamış ve node dış arayüze \
         bağlanıyor ({bind}).\n\
         jwt_secret grid üyeliğini tanımlar — o olmadan keşif anonsları doğrulanmaz \
         ve QUIC mTLS devre dışı kalır; ağa erişen herkes kümeye katılabilir.\n\
         Çözüm: config'e jwt_secret ekleyin (en az 32 karakter).\n\
         Riski bilerek kabul ediyorsanız: allow_insecure = true"
    )))
}

/// İstemci API'sinin (panel, CLI, curl) hangi taşımayla dinleyeceği.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ApiTransport {
    /// Loopback — düz HTTP. Trafik makineden hiç çıkmadığı için şifrelemenin
    /// kazancı yok; buna karşılık self-signed sertifika tarayıcıda "bağlantınız
    /// gizli değil" ekranı açar ve çift tıkla-panel-açılsın akışını bozar.
    PlainLoopback,
    /// Dış arayüz + grid secret var — TLS, sertifika secret'tan türetilir.
    Tls,
    /// Dış arayüz ama secret yok. Buraya yalnızca `allow_insecure = true`
    /// ile gelinir; `check_security_posture` aksi hâlde başlatmayı reddeder.
    PlainExposed,
}

impl ApiTransport {
    /// İstemcinin kullanması gereken URL şeması.
    pub(crate) const fn scheme(self) -> &'static str {
        match self {
            Self::Tls => "https",
            Self::PlainLoopback | Self::PlainExposed => "http",
        }
    }
}

/// API taşımasını bind adresine ve grid secret'ının varlığına göre seçer.
///
/// Kural tek cümle: **node dış arayüze açıksa istemci API'si şifrelidir.**
/// Sertifika `jwt_secret`'tan türetildiği için kullanıcıdan dosya ya da
/// ayar istemeye gerek kalmaz — secret zaten grid üyeliğinin tanımı.
pub(crate) const fn decide_api_transport(bind: std::net::IpAddr, has_secret: bool) -> ApiTransport {
    if bind.is_loopback() {
        ApiTransport::PlainLoopback
    } else if has_secret {
        ApiTransport::Tls
    } else {
        ApiTransport::PlainExposed
    }
}

/// Token dosyasını yalnızca sahibinin okuyabileceği hâle getirir.
///
/// Dosya 24 saat geçerli bir admin token'ı içerir; ortak kullanılan
/// makinelerde diğer kullanıcıların okuyabilmesi cluster'ın tamamına erişim
/// demektir. Windows'ta dosya veri dizininin ACL'lerini devralır.
fn restrict_token_file(path: &std::path::Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Err(e) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)) {
            warn!(error = %e, "token dosyası izinleri kısıtlanamadı");
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

/// Bilinen peer'ları voter/learner olarak ayırır ve değişiklik varsa Raft'a bildirir.
///
/// Voter = discovery anonsunda `CONSENSUS_VOTER` bayrağını taşıyan peer.
/// Capability'si henüz bilinmeyen peer temkinli biçimde **learner** sayılır:
/// quorum'u bilinmeyen bir node ile şişirmek, onu birkaç saniye geç eklemekten
/// çok daha risklidir. Periyodik yeniden sınıflandırma capability geldiğinde
/// node'u voter'a taşır.
async fn push_membership(
    raft: &zenith_consensus::RaftHandle,
    peers: &Arc<zenith_net::PeerRegistry>,
    known: &[NodeId],
    last_sent: &mut Option<(Vec<NodeId>, Vec<NodeId>)>,
) {
    let entries = peers.list().await;

    let mut voters = Vec::new();
    let mut learners = Vec::new();
    for &id in known {
        let is_voter = entries
            .iter()
            .find(|e| e.info.id == id)
            .and_then(|e| e.capability.as_ref())
            .is_some_and(|c| {
                c.features
                    .contains(zenith_core::CapabilityFlags::CONSENSUS_VOTER)
            });
        if is_voter {
            voters.push(id);
        } else {
            learners.push(id);
        }
    }

    // Deterministik sıra — gereksiz güncelleme göndermemek için.
    voters.sort_unstable_by_key(|id| *id.as_uuid());
    learners.sort_unstable_by_key(|id| *id.as_uuid());

    if last_sent.as_ref() == Some(&(voters.clone(), learners.clone())) {
        return;
    }

    // Raft 3-7 üye için tasarlanmıştır; fazlası quorum'u ve dolayısıyla
    // seçim/commit gecikmesini büyütür. Operatörü erkenden uyar.
    let voter_count = voters.len() + 1; // + kendisi
    if voter_count > 7 {
        warn!(
            voters = voter_count,
            "Raft voter sayısı 7'yi aştı — seçim ve commit gecikmesi belirgin şekilde artar. \
             Fazladan makinelerde config'te `raft_voter = false` yapın (learner olurlar: \
             veriyi ve görevleri almaya devam ederler, sadece oy kullanmazlar)."
        );
    }

    match raft
        .update_membership(voters.clone(), learners.clone())
        .await
    {
        Ok(()) => {
            info!(
                voters = voter_count,
                learners = learners.len(),
                "raft üyeliği güncellendi"
            );
            *last_sent = Some((voters, learners));
        }
        Err(e) => warn!(error = %e, "raft update_membership başarısız"),
    }
}

/// Raft tarafından commit edilmiş bir log entry'sini apply eder.
///
/// Wire format: [tag][payload]
///   tag = 0x01 → KvCommand (JSON encoded)
///
/// Bilinmeyen tag'ler sessizce yok sayılır (ileri uyumluluk).
async fn apply_committed_entry(
    kv_store: &std::sync::Arc<zenith_system::KvStore>,
    index: u64,
    command: &[u8],
) {
    if command.is_empty() {
        return;
    }

    // Format zenith-system'de tek yerde tanımlı (KvCommand::encode/decode).
    match zenith_system::KvCommand::decode(command) {
        Some(cmd) => {
            kv_store.apply(&cmd, index).await;
            tracing::debug!(index, "kv command applied via raft");
        }
        None => {
            tracing::debug!(
                tag = command[0],
                index,
                "kv komutu değil ya da çözülemedi — atlandı"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::IpAddr;

    fn ip(s: &str) -> IpAddr {
        s.parse().expect("geçerli IP")
    }

    #[test]
    fn secret_present_is_always_secured() {
        for addr in ["127.0.0.1", "0.0.0.0", "192.168.1.10", "::1"] {
            assert_eq!(
                check_security_posture(true, ip(addr), false).unwrap(),
                SecurityPosture::Secured,
                "secret varken {addr} güvenli sayılmalı"
            );
        }
    }

    #[test]
    fn no_secret_on_loopback_is_allowed() {
        for addr in ["127.0.0.1", "::1"] {
            assert_eq!(
                check_security_posture(false, ip(addr), false).unwrap(),
                SecurityPosture::LocalOnlyUnsecured,
                "{addr} localhost — dış erişim yok, başlatmaya izin verilmeli"
            );
        }
    }

    #[test]
    fn no_secret_exposed_is_refused() {
        // Asıl koruma: secret'sız dış arayüze açılmak sessizce geçmemeli.
        for addr in ["0.0.0.0", "192.168.1.10", "10.0.0.5"] {
            let err = check_security_posture(false, ip(addr), false)
                .expect_err("{addr} için başlatma reddedilmeliydi");
            let msg = err.to_string();
            assert!(
                msg.contains("jwt_secret"),
                "hata mesajı çözümü söylemeli: {msg}"
            );
            assert!(
                msg.contains("allow_insecure"),
                "hata mesajı bilinçli geçiş yolunu söylemeli: {msg}"
            );
        }
    }

    #[test]
    fn no_secret_exposed_allowed_when_opted_in() {
        assert_eq!(
            check_security_posture(false, ip("0.0.0.0"), true).unwrap(),
            SecurityPosture::ExposedUnsecured,
            "risk açıkça kabul edildiyse başlatılmalı"
        );
    }

    // --- istemci api taşıması ---

    #[test]
    fn loopback_api_stays_plain_http() {
        // Secret olsa bile: loopback'te TLS'in kazancı yok ama self-signed
        // sertifika paneli tarayıcının uyarı ekranına düşürürdü.
        for addr in ["127.0.0.1", "::1"] {
            assert_eq!(
                decide_api_transport(ip(addr), true),
                ApiTransport::PlainLoopback,
                "{addr} loopback sayılmalı"
            );
        }
    }

    #[test]
    fn exposed_api_requires_tls() {
        for addr in ["0.0.0.0", "192.168.1.5", "10.0.0.5"] {
            assert_eq!(
                decide_api_transport(ip(addr), true),
                ApiTransport::Tls,
                "{addr} dış arayüz — token açıkta gitmemeli"
            );
        }
    }

    #[test]
    fn exposed_api_without_secret_falls_back_to_plain() {
        // Sertifika secret'tan türetiliyor; secret yoksa TLS kurulamaz.
        // Bu yola ancak allow_insecure ile girilir, orchestrator uyarır.
        assert_eq!(
            decide_api_transport(ip("0.0.0.0"), false),
            ApiTransport::PlainExposed
        );
    }
}
