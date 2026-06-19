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
use zenith_net::{NetworkConfig, NetworkService, WireTransport};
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
            StorageConfig::new("data/storage", limits.max_chunk_bytes),
            self.ctx.events().clone(),
            node_id,
            Some(Arc::clone(&metrics)),
        )
        .await?;

        let security = try_build(self.ctx.config().tls.clone())?.map(Arc::new);
        let tls_active = security.is_some();
        if let Some(ctx) = &security {
            info!(mode = ?ctx.config().mode, "tls enabled for peer transport");
        }

        let transport = WireTransport::from_security(security.clone());

        // --- Raft kurulumu ---
        let (raft_msg_tx, raft_msg_rx) = mpsc::channel::<(NodeId, RaftMessage)>(256);
        let (raft_event_tx, raft_event_rx) = mpsc::channel::<ConsensusEvent>(64);
        let (raft_shutdown_tx, raft_shutdown_rx) = watch::channel(false);

        // --- Grid key kurulumu ---
        let key_store = GridKeyStore::new();
        let key_distributor = Arc::new(KeyDistributor::new(node_id, Arc::clone(&key_store)));

        let (raft_node, raft_handle, raft_cmd_rx) =
            RaftNode::new(node_id, vec![], raft_msg_tx, raft_event_tx);

        let shared_peers = Arc::new(zenith_net::PeerRegistry::new());

        let task_store =
            match zenith_system::TaskStore::open(std::path::Path::new("/data/raft-state/tasks.db"))
            {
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

        let plugin_manager = zenith_system::PluginManager::new();

        let combined_handler: Arc<dyn zenith_net::MessageHandler> = ComposedKeyHandler::new(
            node_id,
            self.ctx.node_info(),
            Arc::clone(&key_distributor),
            Arc::clone(&key_store),
            Arc::clone(&shared_peers),
            transport.clone(),
            raft_handle.clone(),
            Some(Arc::clone(&task_tracker)),
            Some(Arc::clone(&cluster_registry)),
            Some(Arc::clone(&task_registry)),
            Some(Arc::clone(&task_state_view)),
            Some(Arc::clone(&plugin_manager)),
        );

        let capability = detect_capability();
        info!(
            cpu_cores = capability.cpu_cores,
            ram_mb = capability.ram_mb,
            disk_mb = capability.disk_mb,
            os = %capability.os,
            arch = %capability.arch,
            "node capability tespit edildi"
        );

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

        let net = NetworkService::new(net_config).with_peers(Arc::clone(&shared_peers));
        let net_handle = net.spawn();
        let peers = net_handle.service().peers();

        cluster_registry
            .node_discovered(node_id, Some(capability))
            .await;

        spawn_seed_connector(
            self.ctx.config().seed_peers.clone(),
            self.ctx.node_info(),
            net_handle.service().peers(),
            raft_shutdown_rx.clone(),
        );

        tokio::spawn(run_raft_sender(
            node_id,
            raft_msg_rx,
            Arc::clone(&peers),
            self.ctx.node_info(),
            transport.clone(),
            Arc::clone(self.ctx.peer_conns()),
            raft_shutdown_rx.clone(),
        ));

        tokio::spawn(raft_node.run(raft_cmd_rx, raft_shutdown_rx.clone()));

        // --- Broadcast fan-out ---
        // KV store'u ÖNCE kur, SONRA subscriber'ları ekle, SONRA Raft event'lerini yönlendir.
        // Bu sıra kritik: broadcast channel'a geç subscribe olan receiver mesajları kaçırır.

        // Broadcast channel — kapasitesi büyük tutuldu (burst tolere etmek için).
        let (raft_event_broadcast, _guard) =
            tokio::sync::broadcast::channel::<ConsensusEvent>(256);

        // KV store — subscriber'dan ÖNCE kur.
        let kv_path = std::path::PathBuf::from("/data/kv.db");
        let kv_store = if kv_path.parent().is_some_and(|p| p.exists()) {
            zenith_system::KvStore::open(&kv_path).unwrap_or_else(|e| {
                tracing::warn!(error = %e, "kv sqlite açılamadı, in-memory kullanılıyor");
                zenith_system::KvStore::new()
            })
        } else {
            zenith_system::KvStore::new()
        };
        info!(%node_id, "kv store hazır");

        // KV apply subscriber — broadcast channel'a İLK subscribe olan bu olmalı.
        // Raft event fan-out task'ından ÖNCE spawn edilmeli ki hiçbir mesaj kaçmasın.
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
                            match event {
                                Ok(ConsensusEvent::EntryCommitted { index, command }) => {
                                    apply_committed_entry(&kv, index, &command).await;
                                }
                                Ok(_) => {}
                                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                                    // Broadcast buffer doldu — bazı entry'ler kaçırıldı.
                                    // Bu kritik bir durum: KV store tutarsız olabilir.
                                    tracing::error!(
                                        missed = n,
                                        "KV apply subscriber broadcast lag! \
                                        Bazı EntryCommitted mesajları kaçırıldı. \
                                        Broadcast buffer kapasitesi artırılmalı."
                                    );
                                }
                                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                            }
                        }
                    }
                }
            });
        }

        // Key/leadership subscriber — ikinci subscriber.
        {
            let key_dist = Arc::clone(&key_distributor);
            let key_st = Arc::clone(&key_store);
            let peers_clone = Arc::clone(&peers);
            let node_info = self.ctx.node_info();
            let transport_clone = transport.clone();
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
                                        let pc = Arc::clone(&peers_clone);
                                        let ni = node_info.clone();
                                        let tc = transport_clone.clone();
                                        tokio::spawn(async move {
                                            request_grid_key(node_id, leader_id, ni, pc, st, tc).await;
                                        });
                                    }
                                }
                                Ok(_) => {}
                                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                                    tracing::warn!(missed = n, "key subscriber broadcast lag");
                                }
                                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                            }
                        }
                    }
                }
            });
        }

        // Fan-out task — mpsc'den alıp broadcast'e gönder.
        // Subscriber'lar kurulduktan SONRA başlatılır — mesaj kaybı önlenir.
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

        // Discovery olaylarını dinle → Raft peer listesini dinamik güncelle.
        {
            let raft_handle_peers = raft_handle.clone();
            let mut event_rx = self.ctx.events().subscribe();
            let mut peer_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(async move {
                let mut known_peers: Vec<NodeId> = vec![];
                loop {
                    tokio::select! {
                        biased;

                        changed = peer_shutdown.changed() => {
                            if changed.is_ok() && *peer_shutdown.borrow() {
                                debug!("raft peer watcher shutting down");
                                break;
                            }
                        }

                        result = event_rx.recv() => {
                            match result {
                                Ok(ZenithEvent::Node(NodeEvent::PeerDiscovered { peer, .. })) => {
                                    let pid = peer.node_id;
                                    if !known_peers.contains(&pid) {
                                        known_peers.push(pid);
                                        if let Err(e) =
                                            raft_handle_peers.update_peers(known_peers.clone()).await
                                        {
                                            warn!(%pid, error = %e, "raft update_peers başarısız");
                                        } else {
                                            debug!(%pid, peers = known_peers.len(), "raft peer eklendi");
                                        }
                                    }
                                }
                                Ok(ZenithEvent::Node(NodeEvent::PeerLost { node_id: pid, .. })) => {
                                    known_peers.retain(|id| *id != pid);
                                    if let Err(e) =
                                        raft_handle_peers.update_peers(known_peers.clone()).await
                                    {
                                        warn!(%pid, error = %e, "raft update_peers başarısız");
                                    } else {
                                        debug!(%pid, peers = known_peers.len(), "raft peer çıkarıldı");
                                    }
                                }
                                Ok(_) => {}
                                Err(_) => break,
                            }
                        }
                    }
                }
            });
        }

        // ClusterRegistry event watcher.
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

        // Heartbeat Monitor.
        {
            let hb_peers = net_handle.service().peers();
            let hb_events = self.ctx.events().clone();
            let hb_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(run_heartbeat_monitor(hb_peers, hb_events, hb_shutdown));
        }

        // Load Broadcaster.
        {
            let lb_peers = net_handle.service().peers();
            let lb_info = self.ctx.node_info();
            let lb_transport = transport.clone();
            let lb_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(run_load_broadcaster(
                node_id,
                lb_info,
                Arc::clone(&metrics),
                lb_peers,
                Arc::clone(&cluster_registry),
                lb_transport,
                lb_shutdown,
            ));
        }

        let reputation_store = ReputationStore::new();

        // Reactive State Gossip.
        {
            let sg_peers = net_handle.service().peers();
            let sg_info = self.ctx.node_info();
            let sg_transport = transport.clone();
            let sg_shutdown = raft_shutdown_rx.clone();
            let sg_rx = task_tracker.subscribe_changes();
            tokio::spawn(run_state_gossip(
                node_id,
                sg_info,
                sg_peers,
                sg_transport,
                Arc::clone(&task_state_view),
                sg_rx,
                sg_shutdown,
            ));
        }

        let task_scheduler = Arc::new(TaskScheduler::new(
            Arc::clone(&cluster_registry),
            Arc::clone(&reputation_store),
            node_id,
        ));
        info!(%node_id, "task scheduler hazır");

        // Anti-entropy.
        {
            let ae_peers = Arc::clone(&peers);
            let ae_info = self.ctx.node_info();
            let ae_transport = transport.clone();
            let ae_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(crate::anti_entropy::run_anti_entropy(
                node_id,
                ae_info,
                ae_peers,
                ae_transport,
                Arc::clone(&task_state_view),
                ae_shutdown,
            ));
        }

        // Task dispatcher.
        {
            let disp_queue = Arc::clone(&task_queue);
            let disp_scheduler = Arc::clone(&task_scheduler);
            let disp_tracker = Arc::clone(&task_tracker);
            let disp_peers = net_handle.service().peers();
            let disp_handler = Arc::clone(&combined_handler);
            let disp_info = self.ctx.node_info();
            let disp_transport = transport.clone();
            let disp_shutdown = raft_shutdown_rx.clone();
            tokio::spawn(run_task_dispatcher(
                disp_queue,
                disp_scheduler,
                disp_tracker,
                disp_peers,
                disp_handler,
                disp_info,
                disp_transport,
                Arc::clone(&key_store),
                disp_shutdown,
            ));
        }

        let (repl_shutdown_tx, repl_shutdown_rx) = watch::channel(false);
        let replicator = Replicator::new(
            node_id,
            ReplicationPolicy::default(),
            Arc::clone(&storage),
            net_handle.service().peers(),
            self.ctx.events().clone(),
            transport,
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

        let jwt_secret = if let Some(secret) = self.ctx.config().jwt_secret.clone() {
            secret
        } else {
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

        match zenith_api::generate_token("admin", vec!["admin".into()], 86400, &jwt_secret) {
            Ok(token) => {
                info!(token = %token, "başlangıç JWT token (24h geçerli)");
            }
            Err(e) => {
                warn!(error = %e, "başlangıç token'ı üretilemedi");
            }
        }

        let recovery_queue = Arc::clone(&task_queue);
        let recovery_tracker = Arc::clone(&task_tracker);
        let api_state = api_state.with_tasks(task_queue, task_tracker);
        let api_state = api_state.with_cluster(Arc::clone(&cluster_registry));
        let api_state = api_state.with_peers(Arc::clone(&peers));
        let api_state = api_state.with_state_view(Arc::clone(&task_state_view));
        let api_state = api_state.with_kv_store(Arc::clone(&kv_store));
        let api_state = api_state.with_raft_handle(raft_handle.clone());
        info!(%node_id, "kv store + raft handle api state'e bağlandı");

        let audit_logger = zenith_enterprise::AuditLogger::new(1000);
        let api_state = api_state.with_audit_logger(Arc::clone(&audit_logger));
        info!(%node_id, "audit logger hazır");

        let api_state = api_state.with_plugin_manager(Arc::clone(&plugin_manager));
        info!(%node_id, "plugin manager hazır");

        let file_store = zenith_system::FileStore::new(100 * 1024 * 1024);
        let api_state = api_state.with_file_store(Arc::clone(&file_store));
        info!(%node_id, "file store hazır");

        let functions = task_registry.list_functions().await;
        let api_state = api_state.with_functions(functions);

        let reg = Arc::clone(&task_registry);
        let pipeline_exec: zenith_api::PipelineExecutor =
            Arc::new(move |name: String, input: Vec<u8>| {
                let reg = Arc::clone(&reg);
                Box::pin(async move { reg.execute(&name, input).await })
            });
        let api_state = api_state.with_pipeline_executor(pipeline_exec);
        let api_state = api_state.with_tls(tls_active);

        let api = ApiServer::new(ApiConfig::new(api_addr), api_state);
        let api_task = api.spawn(api_shutdown_rx);

        self.ctx.set_state(NodeState::Running);
        self.ctx.publish_node_event(NodeEvent::Started {
            node_id,
            listen_addr: listen.clone(),
            at: now_epoch_millis(),
        })?;
        info!(%node_id, %listen, %api_addr, "zenith node running");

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

        // _guard burada drop olur — tüm subscriber'lar kurulu olduğu için güvenli.
        drop(_guard);

        let reason = self.wait_shutdown().await;

        let _ = raft_shutdown_tx.send(true);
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

        let drain_deadline =
            tokio::time::Instant::now() + std::time::Duration::from_millis(drain_ms);

        loop {
            let active = tracker.active().await;
            let in_flight = active.len();

            if in_flight == 0 {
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

    let tag = command[0];
    let payload = &command[1..];

    match tag {
        0x01 => {
            match serde_json::from_slice::<zenith_system::KvCommand>(payload) {
                Ok(cmd) => {
                    kv_store.apply(&cmd, index).await;
                    tracing::debug!(index, "kv command applied via raft");
                }
                Err(e) => {
                    tracing::warn!(error = %e, index, "kv command deserialize başarısız");
                }
            }
        }
        other => {
            tracing::debug!(tag = other, index, "bilinmeyen komut tag — atlandı");
        }
    }
}