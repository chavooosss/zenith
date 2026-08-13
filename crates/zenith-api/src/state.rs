//! Shared handler state (injected dependencies, no globals).

use std::sync::Arc;
use std::time::Instant;

use tokio::sync::watch;
use zenith_core::{HealthStatus, NodeId, NodeInfo, NodeState, ResourceLimits};
use zenith_storage::ChunkManager;
use zenith_system::{
    ClusterRegistry, HealthEvaluator, HealthReport, SystemMetrics, TaskQueue, TaskStateView,
    TaskTracker,
};

/// Pipeline step executor callback type.
/// (function_name, input_bytes) → Result<output_bytes>
pub type PipelineExecutor = Arc<
    dyn Fn(
            String,
            Vec<u8>,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send>>
        + Send
        + Sync,
>;

/// Callback invoked for graceful shutdown requests.
pub type ShutdownHook = Arc<dyn Fn() + Send + Sync>;

/// Per-request API state.
#[derive(Clone)]
pub struct ApiState {
    pub node_info: NodeInfo,
    state_rx: watch::Receiver<NodeState>,
    started_at: Instant,
    metrics: Arc<SystemMetrics>,
    limits: ResourceLimits,
    chunks: Option<Arc<ChunkManager>>,
    shutdown: ShutdownHook,
    /// JWT imzalama secret'ı. `None` = auth devre dışı (dev modu).
    jwt_secret: Option<String>,
    /// Görev kuyruğu — API'den task submit edilir.
    task_queue: Option<Arc<TaskQueue>>,
    /// Görev takipçisi — task durumu ve sonuçları.
    task_tracker: Option<Arc<TaskTracker>>,
    /// Cluster durumu — tüm node'ların anlık görünümü.
    cluster_registry: Option<Arc<ClusterRegistry>>,
    peer_registry: Option<Arc<zenith_net::PeerRegistry>>,
    kv_store: Option<Arc<zenith_system::KvStore>>,
    audit_logger: Option<Arc<zenith_enterprise::AuditLogger>>,
    plugin_manager: Option<Arc<zenith_system::PluginManager>>,
    file_store: Option<Arc<zenith_system::FileStore>>,
    /// Raft handle — KV/file/plugin değişikliklerini cluster'a propose etmek için.
    raft_handle: Option<zenith_consensus::RaftHandle>,
    pipeline_executor: Option<PipelineExecutor>,
    tls_enabled: bool,
    /// Kayıtlı task fonksiyon isimleri.
    functions: Vec<String>,
    /// Cluster-wide CRDT task state görünümü.
    task_state_view: Option<Arc<TaskStateView>>,
    /// Peer'lara giden node-to-node çağrılar için şifreli taşıma.
    ///
    /// `None` = taşıma bağlanmamış; parça peer'lardan getirilemez. Bilerek
    /// böyle: sessizce düz HTTP'ye düşmektense parça bulunamamış sayılır.
    wire_transport: Option<zenith_net::WireTransport>,
}

impl ApiState {
    #[must_use]
    pub fn new(
        node_info: NodeInfo,
        state_rx: watch::Receiver<NodeState>,
        started_at: Instant,
        metrics: Arc<SystemMetrics>,
        limits: ResourceLimits,
        chunks: Option<Arc<ChunkManager>>,
        shutdown: ShutdownHook,
    ) -> Self {
        Self {
            node_info,
            state_rx,
            started_at,
            metrics,
            limits,
            chunks,
            shutdown,
            jwt_secret: None,
            task_queue: None,
            task_tracker: None,
            cluster_registry: None,
            peer_registry: None,
            kv_store: None,
            audit_logger: None,
            plugin_manager: None,
            file_store: None,
            raft_handle: None,
            pipeline_executor: None,
            tls_enabled: false,
            functions: vec![],
            task_state_view: None,
            wire_transport: None,
        }
    }

    /// Node-to-node çağrılar için şifreli taşımayı bağlar.
    #[must_use]
    pub fn with_wire_transport(mut self, transport: zenith_net::WireTransport) -> Self {
        self.wire_transport = Some(transport);
        self
    }

    /// Peer çağrıları için taşıma (bağlanmadıysa `None`).
    #[must_use]
    pub fn wire_transport(&self) -> Option<&zenith_net::WireTransport> {
        self.wire_transport.as_ref()
    }

    /// JWT secret'ı ayarlar. Çağrılmazsa auth devre dışı kalır.
    #[must_use]
    pub fn with_jwt_secret(mut self, secret: impl Into<String>) -> Self {
        self.jwt_secret = Some(secret.into());
        self
    }

    /// Task queue ve tracker'ı ayarlar.
    #[must_use]
    pub fn with_tasks(mut self, queue: Arc<TaskQueue>, tracker: Arc<TaskTracker>) -> Self {
        self.task_queue = Some(queue);
        self.task_tracker = Some(tracker);
        self
    }

    /// Cluster registry'yi ayarlar.
    #[must_use]
    pub fn with_cluster(mut self, registry: Arc<ClusterRegistry>) -> Self {
        self.cluster_registry = Some(registry);
        self
    }

    /// Peer registry'yi ayarlar (dynamic membership için).
    #[must_use]
    pub fn with_peers(mut self, peers: Arc<zenith_net::PeerRegistry>) -> Self {
        self.peer_registry = Some(peers);
        self
    }

    /// Pipeline executor callback'ini ayarlar.
    #[must_use]
    pub fn with_pipeline_executor(mut self, executor: PipelineExecutor) -> Self {
        self.pipeline_executor = Some(executor);
        self
    }

    /// TLS durumunu ayarlar.
    #[must_use]
    pub fn with_tls(mut self, enabled: bool) -> Self {
        self.tls_enabled = enabled;
        self
    }

    /// Kayıtlı fonksiyon isimlerini ayarlar.
    #[must_use]
    pub fn with_functions(mut self, functions: Vec<String>) -> Self {
        self.functions = functions;
        self
    }

    /// CRDT task state view ayarlar.
    #[must_use]
    pub fn with_state_view(mut self, view: Arc<TaskStateView>) -> Self {
        self.task_state_view = Some(view);
        self
    }

    /// JWT secret'ı döner. `None` = dev modu (auth bypass).
    #[must_use]
    pub fn jwt_secret(&self) -> Option<String> {
        self.jwt_secret.clone()
    }

    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.node_info.id
    }

    #[must_use]
    pub fn node_state(&self) -> NodeState {
        *self.state_rx.borrow()
    }

    #[must_use]
    pub fn uptime_secs(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    #[must_use]
    pub fn health_report(&self) -> HealthReport {
        let evaluator = HealthEvaluator::new(self.node_info.id, self.limits.clone());
        evaluator.evaluate(
            self.node_state(),
            self.uptime_secs(),
            self.metrics.snapshot(),
        )
    }

    #[must_use]
    pub fn health_status(&self) -> HealthStatus {
        self.health_report().status
    }

    pub fn request_shutdown(&self) {
        (self.shutdown)();
    }

    #[must_use]
    pub fn chunks(&self) -> Option<Arc<ChunkManager>> {
        self.chunks.clone()
    }

    #[must_use]
    pub fn max_chunk_bytes(&self) -> u64 {
        self.limits.max_chunk_bytes
    }

    #[must_use]
    pub fn metrics_snapshot(&self) -> zenith_system::MetricsSnapshot {
        self.metrics.snapshot()
    }

    #[must_use]
    pub fn task_queue(&self) -> Option<Arc<TaskQueue>> {
        self.task_queue.clone()
    }

    #[must_use]
    pub fn task_tracker(&self) -> Option<Arc<TaskTracker>> {
        self.task_tracker.clone()
    }

    #[must_use]
    pub fn cluster_registry(&self) -> Option<Arc<ClusterRegistry>> {
        self.cluster_registry.clone()
    }

    pub fn peer_registry(&self) -> Option<Arc<zenith_net::PeerRegistry>> {
        self.peer_registry.clone()
    }

    #[must_use]
    pub fn with_kv_store(mut self, store: Arc<zenith_system::KvStore>) -> Self {
        self.kv_store = Some(store);
        self
    }

    pub fn kv_store(&self) -> Option<Arc<zenith_system::KvStore>> {
        self.kv_store.clone()
    }

    /// Raft handle ekle — KV/file/plugin değişikliklerini cluster'a propose etmek için.
    #[must_use]
    pub fn with_raft_handle(mut self, handle: zenith_consensus::RaftHandle) -> Self {
        self.raft_handle = Some(handle);
        self
    }

    pub fn raft_handle(&self) -> Option<&zenith_consensus::RaftHandle> {
        self.raft_handle.as_ref()
    }

    #[must_use]
    pub fn with_audit_logger(mut self, logger: Arc<zenith_enterprise::AuditLogger>) -> Self {
        self.audit_logger = Some(logger);
        self
    }

    pub fn audit_logger(&self) -> Option<Arc<zenith_enterprise::AuditLogger>> {
        self.audit_logger.clone()
    }

    #[must_use]
    pub fn with_plugin_manager(mut self, pm: Arc<zenith_system::PluginManager>) -> Self {
        self.plugin_manager = Some(pm);
        self
    }

    pub fn plugin_manager(&self) -> Option<Arc<zenith_system::PluginManager>> {
        self.plugin_manager.clone()
    }

    #[must_use]
    pub fn with_file_store(mut self, fs: Arc<zenith_system::FileStore>) -> Self {
        self.file_store = Some(fs);
        self
    }

    pub fn file_store(&self) -> Option<Arc<zenith_system::FileStore>> {
        self.file_store.clone()
    }

    pub fn pipeline_executor(&self) -> Option<&PipelineExecutor> {
        self.pipeline_executor.as_ref()
    }

    pub fn tls_enabled(&self) -> bool {
        self.tls_enabled
    }

    #[must_use]
    pub fn functions(&self) -> &[String] {
        &self.functions
    }

    #[must_use]
    pub fn task_state_view(&self) -> Option<Arc<TaskStateView>> {
        self.task_state_view.clone()
    }
}

impl std::fmt::Debug for ApiState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiState")
            .field("node_id", &self.node_info.id)
            .finish_non_exhaustive()
    }
}
