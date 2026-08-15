//! HTTP route handlers.

use std::collections::HashMap;

use axum::body::{Body, Bytes};
use axum::extract::DefaultBodyLimit;
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Serialize;
use tracing::{info, warn};
use zenith_core::{
    ChunkKey, HealthStatus, NodeInfo, NodeState, Task, TaskId, TaskPriority, ZenithError,
};
use zenith_system::HealthReport;

use crate::error::json_error;
use crate::state::ApiState;

#[derive(Serialize)]
struct HealthResponse {
    health: HealthStatus,
}

#[derive(Serialize)]
struct StatusResponse {
    node: NodeInfo,
    health: HealthStatus,
    report: HealthReport,
}

#[derive(Serialize)]
struct ChunksResponse {
    chunks: Vec<zenith_core::ChunkMetadata>,
}

#[derive(Serialize)]
struct ShutdownResponse {
    accepted: bool,
    message: &'static str,
}

fn storage_unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(serde_json::json!({"error": "storage not configured"})),
    )
        .into_response()
}

fn not_running() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(serde_json::json!({"error": "node is not running"})),
    )
        .into_response()
}

pub async fn health(State(state): State<ApiState>) -> impl IntoResponse {
    Json(HealthResponse {
        health: state.health_status(),
    })
}

pub async fn node_info(State(state): State<ApiState>) -> impl IntoResponse {
    Json(state.node_info.clone())
}

pub async fn status(State(state): State<ApiState>) -> impl IntoResponse {
    let report = state.health_report();
    Json(StatusResponse {
        node: state.node_info.clone(),
        health: report.status.clone(),
        report,
    })
}

/// Prometheus text formatında metrikler döner.
pub async fn metrics(State(state): State<ApiState>) -> impl IntoResponse {
    let snap = state.metrics_snapshot();
    let node_id = state.node_id();
    let uptime = state.uptime_secs();

    let mut body = format!(
        "# HELP zenith_active_connections Current number of active peer connections\n\
         # TYPE zenith_active_connections gauge\n\
         zenith_active_connections{{node_id=\"{node_id}\"}} {}\n\
         # HELP zenith_open_tasks Current number of open tasks\n\
         # TYPE zenith_open_tasks gauge\n\
         zenith_open_tasks{{node_id=\"{node_id}\"}} {}\n\
         # HELP zenith_chunks_stored Total number of stored chunks\n\
         # TYPE zenith_chunks_stored gauge\n\
         zenith_chunks_stored{{node_id=\"{node_id}\"}} {}\n\
         # HELP zenith_bytes_stored Total bytes stored\n\
         # TYPE zenith_bytes_stored gauge\n\
         zenith_bytes_stored{{node_id=\"{node_id}\"}} {}\n\
         # HELP zenith_discovery_peers Number of discovered peers\n\
         # TYPE zenith_discovery_peers gauge\n\
         zenith_discovery_peers{{node_id=\"{node_id}\"}} {}\n\
         # HELP zenith_transfer_in_flight Bytes currently being transferred\n\
         # TYPE zenith_transfer_in_flight gauge\n\
         zenith_transfer_in_flight{{node_id=\"{node_id}\"}} {}\n\
         # HELP zenith_uptime_seconds Node uptime in seconds\n\
         # TYPE zenith_uptime_seconds counter\n\
         zenith_uptime_seconds{{node_id=\"{node_id}\"}} {}\n",
        snap.active_connections,
        snap.open_tasks,
        snap.chunks_stored,
        snap.bytes_stored,
        snap.discovery_peers,
        snap.transfer_in_flight,
        uptime,
    );

    // Wire trafiği — node-to-node mesaj sayaçları.
    // Ölçek testinde "cihaz sayısı arttıkça trafik nasıl büyüyor" sorusunun
    // ölçülebilir karşılığı. TCP ve QUIC aynı framing katmanını kullandığı
    // için sayaçlar taşımadan bağımsızdır.
    let wire = zenith_net::wire_counters();
    body.push_str(&format!(
        "# HELP zenith_wire_frames_sent Total frames sent to peers\n\
         # TYPE zenith_wire_frames_sent counter\n\
         zenith_wire_frames_sent{{node_id=\"{node_id}\"}} {}\n\
         # HELP zenith_wire_frames_received Total frames received from peers\n\
         # TYPE zenith_wire_frames_received counter\n\
         zenith_wire_frames_received{{node_id=\"{node_id}\"}} {}\n\
         # HELP zenith_wire_bytes_sent Total bytes sent to peers\n\
         # TYPE zenith_wire_bytes_sent counter\n\
         zenith_wire_bytes_sent{{node_id=\"{node_id}\"}} {}\n\
         # HELP zenith_wire_bytes_received Total bytes received from peers\n\
         # TYPE zenith_wire_bytes_received counter\n\
         zenith_wire_bytes_received{{node_id=\"{node_id}\"}} {}\n",
        wire.frames_sent, wire.frames_received, wire.bytes_sent, wire.bytes_received,
    ));

    // Cluster metrics.
    if let Some(reg) = state.cluster_registry() {
        let (alive, total) = reg.node_counts().await;
        body.push_str(&format!(
            "# HELP zenith_cluster_nodes_alive Number of alive nodes\n\
             # TYPE zenith_cluster_nodes_alive gauge\n\
             zenith_cluster_nodes_alive{{node_id=\"{node_id}\"}} {alive}\n\
             # HELP zenith_cluster_nodes_total Total known nodes\n\
             # TYPE zenith_cluster_nodes_total gauge\n\
             zenith_cluster_nodes_total{{node_id=\"{node_id}\"}} {total}\n"
        ));
    }

    // CRDT task state metrics.
    if let Some(view) = state.task_state_view() {
        let total = view.count().await;
        let completed = view.count_by_phase(3).await;
        let failed = view.count_by_phase(4).await;
        body.push_str(&format!(
            "# HELP zenith_crdt_tasks_total Total tasks tracked via CRDT gossip\n\
             # TYPE zenith_crdt_tasks_total gauge\n\
             zenith_crdt_tasks_total{{node_id=\"{node_id}\"}} {total}\n\
             # HELP zenith_crdt_tasks_completed Tasks completed cluster-wide\n\
             # TYPE zenith_crdt_tasks_completed gauge\n\
             zenith_crdt_tasks_completed{{node_id=\"{node_id}\"}} {completed}\n\
             # HELP zenith_crdt_tasks_failed Tasks failed cluster-wide\n\
             # TYPE zenith_crdt_tasks_failed gauge\n\
             zenith_crdt_tasks_failed{{node_id=\"{node_id}\"}} {failed}\n"
        ));
    }

    // TLS durumu.
    let tls_val = if state.tls_enabled() { 1 } else { 0 };
    body.push_str(&format!(
        "# HELP zenith_tls_enabled Whether TLS is enabled for peer transport\n\
         # TYPE zenith_tls_enabled gauge\n\
         zenith_tls_enabled{{node_id=\"{node_id}\"}} {tls_val}\n"
    ));

    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}

pub async fn list_chunks(State(state): State<ApiState>) -> impl IntoResponse {
    let Some(manager) = state.chunks() else {
        return storage_unavailable();
    };
    match manager.list().await {
        Ok(chunks) => Json(ChunksResponse { chunks }).into_response(),
        Err(e) => json_error(e).into_response(),
    }
}

pub async fn upload_chunk(State(state): State<ApiState>, body: Bytes) -> impl IntoResponse {
    if state.node_state() != NodeState::Running {
        return not_running();
    }
    let Some(manager) = state.chunks() else {
        return storage_unavailable();
    };
    if body.len() as u64 > state.max_chunk_bytes() {
        return json_error(ZenithError::Storage(
            zenith_core::StorageError::ChunkTooLarge {
                actual: body.len() as u64,
                limit: state.max_chunk_bytes(),
            },
        ))
        .into_response();
    }
    match manager.store(body).await {
        Ok(meta) => (StatusCode::CREATED, Json(meta)).into_response(),
        Err(e) => json_error(e).into_response(),
    }
}

pub async fn get_chunk(
    State(state): State<ApiState>,
    axum::extract::Path(key): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(manager) = state.chunks() else {
        return storage_unavailable();
    };
    let Ok(key) = key.parse::<ChunkKey>() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid chunk key"})),
        )
            .into_response();
    };
    match manager.metadata(key).await {
        Ok(meta) => Json(meta).into_response(),
        Err(e) => json_error(e).into_response(),
    }
}

pub async fn get_chunk_data(
    State(state): State<ApiState>,
    axum::extract::Path(key): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(manager) = state.chunks() else {
        return storage_unavailable();
    };
    let Ok(key) = key.parse::<ChunkKey>() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid chunk key"})),
        )
            .into_response();
    };
    match manager.get(key).await {
        Ok(data) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .body(Body::from(data))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()),
        Err(e) => json_error(e).into_response(),
    }
}

pub async fn delete_chunk(
    State(state): State<ApiState>,
    axum::extract::Path(key): axum::extract::Path<String>,
) -> impl IntoResponse {
    if state.node_state() != NodeState::Running {
        return not_running();
    }
    let Some(manager) = state.chunks() else {
        return storage_unavailable();
    };
    let Ok(key) = key.parse::<ChunkKey>() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid chunk key"})),
        )
            .into_response();
    };
    match manager.delete(key).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => json_error(e).into_response(),
    }
}

// ---------------------------------------------------------------------------
// Task handlers
// ---------------------------------------------------------------------------

#[derive(serde::Deserialize)]
pub struct SubmitTaskRequest {
    /// Task komutu — UTF-8 string.
    pub command: String,
    /// Komut girdisi — command'dan sonra eklenir.
    #[serde(default)]
    pub input: String,
    /// İnsan okunabilir açıklama.
    #[serde(default = "default_description")]
    pub description: String,
    /// Öncelik: "low", "normal", "high", "critical".
    #[serde(default)]
    pub priority: TaskPriority,
    /// Timeout (ms). 0 = varsayılan (30s).
    #[serde(default)]
    pub timeout_ms: u64,
}

fn default_description() -> String {
    "api-submitted".to_string()
}

#[derive(Serialize)]
struct SubmitTaskResponse {
    task_id: TaskId,
    status: String,
}

pub async fn submit_task(
    State(state): State<ApiState>,
    Json(req): Json<SubmitTaskRequest>,
) -> impl IntoResponse {
    if state.node_state() != NodeState::Running {
        return not_running();
    }

    let Some(queue) = state.task_queue() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "task queue not configured"})),
        )
            .into_response();
    };

    let Some(tracker) = state.task_tracker() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "task tracker not configured"})),
        )
            .into_response();
    };

    let full_command = if req.input.is_empty() {
        req.command.clone()
    } else {
        format!("{} {}", req.command, req.input)
    };

    let mut task = Task::new(
        state.node_id(),
        full_command.into_bytes(),
        req.description,
        req.priority,
    );

    if req.timeout_ms > 0 {
        task = task.with_timeout(req.timeout_ms);
    }

    let task_id = task.id;

    // Tracker'a kaydet, kuyruğa ekle.
    tracker.track(&task).await;
    queue.push(task).await;

    // Audit log.
    if let Some(audit) = state.audit_logger() {
        audit
            .log(
                zenith_enterprise::AuditAction::TaskSubmit {
                    task_id: task_id.to_string(),
                    command: req.command.clone(),
                },
                "api",
                Some("authenticated-user"),
                "POST /v1/tasks",
                202,
            )
            .await;
    }

    (
        StatusCode::ACCEPTED,
        Json(SubmitTaskResponse {
            task_id,
            status: "pending".to_string(),
        }),
    )
        .into_response()
}

pub async fn get_task(
    State(state): State<ApiState>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(tracker) = state.task_tracker() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "task tracker not configured"})),
        )
            .into_response();
    };

    let task_id: TaskId = match serde_json::from_value(serde_json::json!(id)) {
        Ok(tid) => tid,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "invalid task id"})),
            )
                .into_response();
        }
    };

    match tracker.get(task_id).await {
        Some(tracked) => Json(tracked).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "task not found"})),
        )
            .into_response(),
    }
}

pub async fn list_tasks(State(state): State<ApiState>) -> impl IntoResponse {
    let Some(tracker) = state.task_tracker() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "task tracker not configured"})),
        )
            .into_response();
    };

    Json(tracker.list().await).into_response()
}

// ---------------------------------------------------------------------------
// Dashboard handler
// ---------------------------------------------------------------------------

pub async fn dashboard() -> impl IntoResponse {
    axum::response::Html(include_str!("dashboard.html"))
}

/// `GET /dashboard/session` — panel için oturum token'ı.
///
/// Panel node'un KENDİSİ tarafından sunuluyor; kullanıcının kendi
/// makinesindeki paneli açıp elle JWT yapıştırması gereksiz bir engel.
/// Bu uç, token'ı otomatik verir.
///
/// GÜVENLİK: yalnızca LOOPBACK'ten gelen isteğe cevap verilir. Aksi hâlde
/// porta erişen herkes tam yetkili olurdu — daha önce ağ geçidinde
/// kapatılan açığın aynısı. Uzaktan bağlanan panel token'ı elle ister.
pub async fn dashboard_session(
    State(state): State<ApiState>,
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<std::net::SocketAddr>,
) -> impl IntoResponse {
    if !peer.ip().is_loopback() {
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({
                "error": "oturum token'ı yalnızca yerel bağlantıya verilir",
                "hint": "uzaktan bağlanırken panelden token girin"
            })),
        )
            .into_response();
    }

    let Some(secret) = state.jwt_secret() else {
        // Auth kapalıysa token da gerekmiyor.
        return Json(serde_json::json!({"token": "", "auth_disabled": true})).into_response();
    };

    match crate::auth::generate_token("dashboard", vec!["admin".into()], 43_200, &secret) {
        Ok(token) => Json(serde_json::json!({"token": token})).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": format!("token üretilemedi: {e}")})),
        )
            .into_response(),
    }
}

// ---------------------------------------------------------------------------
// Functions handler
// ---------------------------------------------------------------------------

pub async fn list_functions(State(state): State<ApiState>) -> impl IntoResponse {
    let mut fns: Vec<&str> = state.functions().iter().map(|s| s.as_str()).collect();
    fns.sort();
    Json(serde_json::json!({
        "functions": fns,
        "count": fns.len(),
    }))
    .into_response()
}

// ---------------------------------------------------------------------------
// Cluster status handler
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct ClusterNodeInfo {
    node_id: zenith_core::NodeId,
    alive: bool,
    capability: Option<zenith_core::NodeCapability>,
    load: zenith_core::NodeLoad,
    last_updated: u64,
    /// Makinenin okunabilir adı — peer kaydından gelir, bilinmiyorsa `None`.
    name: Option<String>,
    /// Node-to-node adresi.
    addr: Option<String>,
    /// Raft lideri bu makine mi?
    leader: bool,
}

pub async fn cluster_status(State(state): State<ApiState>) -> impl IntoResponse {
    let Some(registry) = state.cluster_registry() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "cluster registry not configured"})),
        )
            .into_response();
    };

    // Ad ve adres peer kaydında duruyor; küme kaydında yok. Arayüz makineyi
    // UUID yerine adıyla gösterebilsin diye birleştiriliyor.
    let mut names: HashMap<zenith_core::NodeId, (String, String)> = HashMap::new();
    if let Some(peers) = state.peer_registry() {
        for p in peers.list().await {
            names.insert(p.info.id, (p.info.name.to_string(), p.addr.to_string()));
        }
    }
    // Bu makinenin kendi adı/adresi peer listesinde yok.
    names.insert(
        state.node_id(),
        (
            state.node_info.name.to_string(),
            state.node_info.listen_addr.to_string(),
        ),
    );

    // Lider HERHANGİ bir node'dan sorulabilmeli: follower'lar da lideri bilir.
    let leader = match state.raft_handle() {
        Some(raft) => raft.leader().await,
        None => None,
    };

    let nodes = registry.snapshot().await;
    let cluster: Vec<ClusterNodeInfo> = nodes
        .into_iter()
        .map(|n| {
            let (name, addr) = names
                .get(&n.node_id)
                .cloned()
                .map_or((None, None), |(nm, ad)| (Some(nm), Some(ad)));
            ClusterNodeInfo {
                leader: leader == Some(n.node_id),
                node_id: n.node_id,
                alive: n.alive,
                capability: n.capability,
                load: n.load,
                last_updated: n.last_updated,
                name,
                addr,
            }
        })
        .collect();

    Json(serde_json::json!({
        "local_node": state.node_id().to_string(),
        "total_nodes": cluster.len(),
        "alive_nodes": cluster.iter().filter(|n| n.alive).count(),
        "nodes": cluster,
    }))
    .into_response()
}

pub async fn shutdown_node(State(state): State<ApiState>) -> impl IntoResponse {
    state.request_shutdown();
    Json(ShutdownResponse {
        accepted: true,
        message: "shutdown requested",
    })
}

/// GET /v1/cluster/tasks — cluster-wide CRDT task state görünümü.
/// Herhangi bir node'dan tüm cluster'daki task durumları sorgulanabilir.
pub async fn cluster_tasks(State(state): State<ApiState>) -> impl IntoResponse {
    let Some(view) = state.task_state_view() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "task state view not configured"})),
        )
            .into_response();
    };

    let tasks = view.list_all().await;
    let completed = tasks.iter().filter(|t| t.phase_ord() >= 3).count();
    let active = tasks.iter().filter(|t| t.phase_ord() < 3).count();

    Json(serde_json::json!({
        "total": tasks.len(),
        "active": active,
        "completed": completed,
        "tasks": tasks,
    }))
    .into_response()
}

// ---------------------------------------------------------------------------
// Dynamic cluster membership
// ---------------------------------------------------------------------------

/// `POST /v1/cluster/join` — Yeni node'u cluster'a ekle.
pub async fn cluster_join(
    State(state): State<ApiState>,
    Json(body): Json<serde_json::Value>,
) -> impl IntoResponse {
    let Some(node_id_str) = body.get("node_id").and_then(|v| v.as_str()) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "node_id required"})),
        )
            .into_response();
    };
    let Some(addr_str) = body.get("addr").and_then(|v| v.as_str()) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "addr required"})),
        )
            .into_response();
    };
    let Ok(node_id) = node_id_str.parse::<zenith_core::NodeId>() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid node_id"})),
        )
            .into_response();
    };
    let Ok(addr) = addr_str.parse::<std::net::SocketAddr>() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid addr"})),
        )
            .into_response();
    };

    if let Some(reg) = state.cluster_registry() {
        reg.node_discovered(node_id, None).await;
    }
    if let Some(peers) = state.peer_registry() {
        let info = zenith_core::NodeInfo {
            id: node_id,
            name: format!("node-{}", &node_id_str[..node_id_str.len().min(8)]),
            listen_addr: addr,
            api_port: 8080,
            protocol_version: 1,
        };
        peers.upsert(info, addr).await;
    }

    info!(%node_id, %addr, "node joined cluster via API");
    Json(serde_json::json!({"status": "joined", "node_id": node_id_str})).into_response()
}

/// `POST /v1/cluster/leave` — Node'u cluster'dan çıkar.
pub async fn cluster_leave(
    State(state): State<ApiState>,
    Json(body): Json<serde_json::Value>,
) -> impl IntoResponse {
    let Some(node_id_str) = body.get("node_id").and_then(|v| v.as_str()) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "node_id required"})),
        )
            .into_response();
    };
    let Ok(node_id) = node_id_str.parse::<zenith_core::NodeId>() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid node_id"})),
        )
            .into_response();
    };

    if let Some(reg) = state.cluster_registry() {
        reg.node_lost(node_id).await;
    }
    if let Some(peers) = state.peer_registry() {
        peers.remove(node_id).await;
    }

    info!(%node_id, "node left cluster via API");
    Json(serde_json::json!({"status": "removed", "node_id": node_id_str})).into_response()
}

// ---------------------------------------------------------------------------
// KV store
// ---------------------------------------------------------------------------

/// `GET /v1/kv/{key}` — Key'e göre değer oku.
pub async fn kv_get(
    State(state): State<ApiState>,
    axum::extract::Path(key): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(store) = state.kv_store() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "kv store not configured"})),
        )
            .into_response();
    };
    match store.get(&key).await {
        Some(entry) => Json(serde_json::json!({
            "key": entry.key,
            "value": String::from_utf8_lossy(&entry.value),
            "revision": entry.revision,
            "created_at": entry.created_at,
        }))
        .into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "key not found"})),
        )
            .into_response(),
    }
}

/// `PUT /v1/kv/{key}` — Key-value yaz (Raft-replicated).
pub async fn kv_put(
    State(state): State<ApiState>,
    axum::extract::Path(key): axum::extract::Path<String>,
    body: Bytes,
) -> impl IntoResponse {
    let Some(store) = state.kv_store() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "kv store not configured"})),
        )
            .into_response();
    };

    // Validasyon — key ve value kontrol et.
    if let Err(e) = zenith_system::KvStore::validate(&key, &body) {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": e})),
        )
            .into_response();
    }

    let cmd = zenith_system::KvCommand::Put {
        key: key.clone(),
        value: body.to_vec(),
    };

    // Raft varsa cluster'a propose et — yoksa local apply (single-node mod).
    let outcome = if let Some(raft) = state.raft_handle() {
        propose_kv_command(raft, &cmd).await
    } else {
        // Single-node fallback — Raft yok, lokal apply.
        store.apply(&cmd, 0).await;
        Ok(0u64)
    };

    match outcome {
        Ok(_index) => {
            // Audit log.
            if let Some(audit) = state.audit_logger() {
                audit
                    .log(
                        zenith_enterprise::AuditAction::KvPut { key: key.clone() },
                        "api",
                        Some("authenticated-user"),
                        &format!("PUT /v1/kv/{}", key),
                        200,
                    )
                    .await;
            }
            Json(serde_json::json!({"status": "ok", "key": key, "replicated": state.raft_handle().is_some()})).into_response()
        }
        Err(KvProposeError::NotLeader) => {
            // Lider değiliz — komutu şifreli kanaldan lidere ilet.
            //
            // Döngü koruması artık gerekmiyor: forward'ı alan node komutu
            // doğrudan raft'a propose eder, HTTP handler'ına geri girmez.
            // Eskiden bu yol HTTP olduğu için guard header'ı şarttı.
            if forward_kv_to_peers(&state, &cmd).await.is_some() {
                return Json(serde_json::json!({
                    "status": "ok",
                    "key": key,
                    "replicated": true,
                    "forwarded": true
                }))
                .into_response();
            }
            not_leader_response(&state).await
        }
        Err(KvProposeError::Timeout) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "error": "raft propose timed out — cluster may be under load",
                "hint": "retry after a moment"
            })),
        )
            .into_response(),
        Err(KvProposeError::Internal(msg)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": format!("raft propose failed: {msg}")})),
        )
            .into_response(),
    }
}

/// `DELETE /v1/kv/{key}` — Key sil.
pub async fn kv_delete(
    State(state): State<ApiState>,
    axum::extract::Path(key): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(store) = state.kv_store() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "kv store not configured"})),
        )
            .into_response();
    };

    let cmd = zenith_system::KvCommand::Delete { key: key.clone() };

    let outcome = if let Some(raft) = state.raft_handle() {
        propose_kv_command(raft, &cmd).await
    } else {
        store.apply(&cmd, 0).await;
        Ok(0u64)
    };

    match outcome {
        Ok(_index) => {
            if let Some(audit) = state.audit_logger() {
                audit
                    .log(
                        zenith_enterprise::AuditAction::KvDelete { key: key.clone() },
                        "api",
                        Some("authenticated-user"),
                        &format!("DELETE /v1/kv/{}", key),
                        200,
                    )
                    .await;
            }
            Json(serde_json::json!({"status": "ok", "deleted": key})).into_response()
        }
        Err(KvProposeError::NotLeader) => {
            if forward_kv_to_peers(&state, &cmd).await.is_some() {
                return Json(serde_json::json!({
                    "status": "ok",
                    "deleted": key,
                    "forwarded": true
                }))
                .into_response();
            }
            not_leader_response(&state).await
        }
        Err(KvProposeError::Timeout) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "error": "raft propose timed out — cluster may be under load",
                "hint": "retry after a moment"
            })),
        )
            .into_response(),
        Err(KvProposeError::Internal(msg)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": format!("raft propose failed: {msg}")})),
        )
            .into_response(),
    }
}

/// Raft propose hatası.
#[derive(Debug)]
enum KvProposeError {
    NotLeader,
    Timeout,
    Internal(String),
}

// KV_FORWARD_GUARD kaldırıldı: forward artık HTTP değil, node-to-node wire
// mesajı. Forward'ı alan node komutu doğrudan raft'a propose eder ve HTTP
// handler'ına geri girmez, dolayısıyla döngü oluşamaz.

/// Yazma isteği lidere ulaşmadığında doğru yönlendirmeyi veren yanıt.
///
/// İki farklı durum aynı hatayla karışıyordu:
///
///   1. Küme henüz açılıyor, HİÇ lider seçilmemiş. Bu durumda "lideri bul"
///      demek kullanıcıyı olmayan bir şeyin peşine düşürür. Node'lar açılışta
///      peer beklemek için ~10 sn bekler (bootstrap grace); tek node'lu bir
///      kurulumda ilk yazma bu yüzden ~12 sn boyunca reddedilir. İlk kez
///      deneyen biri tam burada "bozuk" deyip bırakıyordu.
///   2. Lider var ama biz değiliz — burada gerçekten lidere yönlendirmek doğru.
///
/// Term 0 birinci durumun işaretidir: hiç seçim yapılmamış.
async fn not_leader_response(state: &ApiState) -> Response {
    let term = match state.raft_handle() {
        Some(h) => h.term().await,
        None => 0,
    };

    if term == 0 {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "error": "cluster is still starting up — no leader has been elected yet",
                "hint": "nodes wait ~10s at startup before electing (bootstrap grace); \
                         retry in a few seconds"
            })),
        )
            .into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "error": "not the leader — retry against the cluster leader",
                "hint": "use GET /v1/cluster to find the current leader"
            })),
        )
            .into_response()
    }
}

/// NotLeader durumunda KV komutunu peer'lara şifreli kanaldan forward eder.
///
/// Sırayla her peer denenir; lider olmayanlar "lider değil" der, lider komutu
/// raft'a propose eder ve log index'ini döner.
///
/// Eskiden bu, peer'ların `/v1/kv/{key}` HTTP endpoint'ine giden bir
/// broadcast'ti: her peer'a `operator` yetkili bir JWT açıkça gönderiliyordu
/// ve yazılan değer de düz metin akıyordu. Artık parça aktarımıyla aynı
/// node-to-node kanalı kullanılıyor; token hiç üretilmiyor.
///
/// Taşıma bağlı değilse forward yapılmaz — sessizce HTTP'ye düşmek yerine
/// çağrı başarısız sayılır.
async fn forward_kv_to_peers(state: &ApiState, cmd: &zenith_system::KvCommand) -> Option<u64> {
    let peers = state.peer_registry()?;
    let transport = state.wire_transport()?;
    let command = cmd.encode();

    for peer in peers.list().await {
        match zenith_net::forward_kv(
            peer.addr,
            command.clone(),
            state.node_info.clone(),
            transport,
        )
        .await
        {
            Ok(Some(index)) => {
                tracing::info!(peer = %peer.addr, index, "kv komutu lidere forward edildi");
                return Some(index);
            }
            // Bu peer lider değil — sıradakine geç.
            Ok(None) => continue,
            Err(e) => {
                tracing::debug!(peer = %peer.addr, error = %e, "kv forward başarısız");
                continue;
            }
        }
    }
    None
}

/// KvCommand'i Raft'a propose et — wire format: [tag][bincode payload].
///
/// Tag = 1 byte komut tipi:
///   0x01 = KvCommand
///
/// Bu sayede ileride farklı komut tipleri de aynı log'da olabilir.
async fn propose_kv_command(
    raft: &zenith_consensus::RaftHandle,
    cmd: &zenith_system::KvCommand,
) -> Result<u64, KvProposeError> {
    // Format zenith-system'de tek yerde tanımlı (KvCommand::encode) — apply
    // tarafı aynı tanımın decode'unu kullanır, ikisi ayrışamaz.
    let wire = cmd.encode();

    match tokio::time::timeout(std::time::Duration::from_secs(5), raft.propose(wire)).await {
        Ok(Ok(index)) => Ok(index),
        Ok(Err(zenith_consensus::ConsensusError::NotLeader { .. })) => {
            Err(KvProposeError::NotLeader)
        }
        Ok(Err(e)) => Err(KvProposeError::Internal(e.to_string())),
        Err(_elapsed) => Err(KvProposeError::Timeout),
    }
}

/// `GET /v1/kv` — Tüm key'leri listele (opsiyonel ?prefix= filtre).
pub async fn kv_list(
    State(state): State<ApiState>,
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
) -> impl IntoResponse {
    let Some(store) = state.kv_store() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "kv store not configured"})),
        )
            .into_response();
    };
    let prefix = params.get("prefix").map(|s| s.as_str());
    let entries = store.list(prefix).await;
    let items: Vec<_> = entries
        .iter()
        .map(|e| {
            serde_json::json!({
                "key": e.key,
                "value": String::from_utf8_lossy(&e.value),
                "revision": e.revision,
            })
        })
        .collect();
    Json(serde_json::json!({"count": items.len(), "entries": items})).into_response()
}

// ---------------------------------------------------------------------------
// Distributed File System
// ---------------------------------------------------------------------------

/// `PUT /v1/files/{path}` — Dosya yükle.
/// Body: raw bytes (dosya içeriği).
pub async fn upload_file(
    State(state): State<ApiState>,
    axum::extract::Path(path): axum::extract::Path<String>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let Some(fs) = state.file_store() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "file store not configured"})),
        )
            .into_response();
    };

    let content_type = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream");

    match fs.upload(&path, &body, content_type).await {
        Ok(result) => {
            // Dosyayı RS(6,3) ile 9 shard'a böl, her shard'ı ayrı chunk olarak
            // sakla. Replicator her shard için ChunkStored event'ini yakalar ve
            // peer'lara push eder — shard'lar cluster'a dağılır. İndirmede
            // herhangi 6 shard yeterli: 3 shard'a kadar kayıp tolere edilir.
            let erasure_info = if let Some(chunks) = state.chunks() {
                match zenith_storage::ErasureEncoder::new().encode(&body) {
                    Ok(set) => {
                        let mut shard_keys: Vec<String> = Vec::with_capacity(set.shards.len());
                        for shard in &set.shards {
                            match chunks.store(shard.clone()).await {
                                Ok(meta) => shard_keys.push(meta.key.to_string()),
                                Err(e) => {
                                    tracing::warn!(path = %path, error = %e, "shard chunk yazılamadı");
                                    break;
                                }
                            }
                        }
                        if shard_keys.len() == set.shards.len() {
                            tracing::info!(
                                path = %path,
                                shards = shard_keys.len(),
                                shard_size = set.shard_size,
                                "dosya RS(6,3) shard'larına bölündü"
                            );
                            Some((shard_keys, set.shard_size, set.original_size))
                        } else {
                            None
                        }
                    }
                    Err(e) => {
                        tracing::warn!(path = %path, error = %e, "erasure encode başarısız");
                        None
                    }
                }
            } else {
                None
            };

            // Metadata KV store'a yaz — Raft ile tüm node'lara replicate olur.
            // shard_keys de metadata'ya eklenir — download sırasında shard'ları
            // lokal store'dan veya peer'lardan toplamak için.
            // Öğrenme notu: Sadece Raft lideri KV'ye yazabilir.
            // Bu node lider değilse, peer'lara sırayla dene — biri liderdir.
            if let Some(raft) = state.raft_handle() {
                let meta_key = format!("__file_meta__:{}", path);
                let mut meta_val = serde_json::to_value(&result).unwrap_or_else(|e| {
                    tracing::warn!(path = %path, error = %e, "metadata serialize hatası");
                    serde_json::Value::Object(Default::default())
                });
                if let (Some((keys, shard_size, original_size)), Some(obj)) =
                    (erasure_info.as_ref(), meta_val.as_object_mut())
                {
                    obj.insert("shard_keys".to_string(), serde_json::json!(keys));
                    obj.insert("shard_size".to_string(), serde_json::json!(shard_size));
                    obj.insert(
                        "original_size".to_string(),
                        serde_json::json!(original_size),
                    );
                }
                let meta_json = serde_json::to_vec(&meta_val).unwrap_or_else(|e| {
                    tracing::warn!(path = %path, error = %e, "metadata vec serialize hatası");
                    vec![]
                });
                let cmd = zenith_system::KvCommand::Put {
                    key: meta_key.clone(),
                    value: meta_json.clone(),
                };
                match propose_kv_command(raft, &cmd).await {
                    Ok(idx) => {
                        tracing::info!(path = %path, idx, "file metadata KV'ye yazıldı");
                    }
                    Err(KvProposeError::NotLeader) => {
                        tracing::warn!(path = %path, "bu node lider degil, peer'lara denenecek");
                        // Aynı forward yolu: burada eskiden forward_kv_to_peers'ın
                        // satır içi bir kopyası vardı (kendi HTTP client'ı, kendi
                        // token üretimi). İki kopya ayrı ayrı bakım gerektiriyordu.
                        match forward_kv_to_peers(&state, &cmd).await {
                            Some(idx) => {
                                tracing::info!(path = %path, idx, "file metadata peer uzerinden KV'ye yazildi");
                            }
                            None => {
                                tracing::warn!(path = %path, "hicbir peer lider degil — metadata yazilamadi");
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!(path = %path, error = ?e, "file metadata KV yazılamadı");
                    }
                }
            }
            Json(serde_json::json!(result)).into_response()
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

/// `GET /v1/files/{path}` — Dosya metadata'sı al.
pub async fn get_file(
    State(state): State<ApiState>,
    axum::extract::Path(path): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(fs) = state.file_store() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "file store not configured"})),
        )
            .into_response();
    };

    match fs.get_metadata(&path).await {
        Ok(meta) => Json(serde_json::json!(meta)).into_response(),
        Err(_) => {
            // Local'de yok — KV store'dan metadata bak (başka node yüklemiş olabilir).
            if let Some(kv) = state.kv_store() {
                let meta_key = format!("__file_meta__:{}", path);
                if let Some(entry) = kv.get(&meta_key).await {
                    // KV'de metadata var — JSON olarak dön.
                    return Json(serde_json::json!({
                        "path": path,
                        "source": "replicated_metadata",
                        "metadata": String::from_utf8_lossy(&entry.value),
                    }))
                    .into_response();
                }
            }
            (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({"error": format!("file '{}' not found", path)})),
            )
                .into_response()
        }
    }
}

/// Chunk'ı peer'lardan şifreli node-to-node kanaldan getirmeyi dener.
///
/// Lokal chunk store'da olmayan shard'lar için kullanılır — sırayla her peer'a
/// `ChunkRequest` gönderilir, ilk başarılı yanıt döner.
///
/// Eskiden bu çağrı peer'ların `/v1/chunks/{key}/data` HTTP endpoint'ine
/// gidiyordu: hem parça verisi hem de onunla giden token açık ağdan akıyordu.
/// Artık replikasyonun (ChunkPush) kullandığı taşımanın aynısını kullanıyor,
/// dolayısıyla TLS/QUIC yapılandırıldığında şifreli ve karşılıklı doğrulanmış.
/// Taşıma bağlı değilse parça getirilmez — sessizce düz HTTP'ye düşmek yerine
/// bulunamamış sayılır.
async fn fetch_chunk_from_peers(state: &ApiState, key: &str) -> Option<Vec<u8>> {
    let peers = state.peer_registry()?;
    let transport = state.wire_transport()?;
    let chunk_key = key.parse::<zenith_core::ChunkKey>().ok()?;

    let peer_list = peers.list().await;
    if peer_list.is_empty() {
        return None;
    }

    for peer in &peer_list {
        match zenith_net::fetch_chunk(peer.addr, chunk_key, state.node_info.clone(), transport)
            .await
        {
            Ok(Some(data)) => {
                tracing::debug!(%key, peer = %peer.addr, "chunk peer'dan getirildi");
                return Some(data);
            }
            // Peer'da yok — sıradakine geç.
            Ok(None) => continue,
            Err(e) => {
                tracing::debug!(%key, peer = %peer.addr, error = %e, "peer'dan parça alınamadı");
                continue;
            }
        }
    }
    None
}

/// KV metadata'sındaki shard_keys ile dosyayı RS(6,3) decode ederek kurtarır.
///
/// Her shard önce lokal chunk store'dan, yoksa peer'lardan getirilir.
/// En az `DATA_SHARDS` (6) shard toplanırsa dosya geri birleştirilir ve
/// checksum doğrulanır.
async fn reconstruct_from_shards(
    state: &ApiState,
    chunks: &std::sync::Arc<zenith_storage::ChunkManager>,
    meta_val: &serde_json::Value,
    path: &str,
) -> Option<Vec<u8>> {
    let shard_keys: Vec<String> = meta_val
        .get("shard_keys")?
        .as_array()?
        .iter()
        .filter_map(|v| v.as_str().map(String::from))
        .collect();
    let shard_size = meta_val.get("shard_size")?.as_u64()? as usize;
    let original_size = meta_val.get("original_size")?.as_u64()? as usize;

    if shard_keys.len() != zenith_storage::TOTAL_SHARDS {
        tracing::warn!(path, keys = shard_keys.len(), "beklenmeyen shard sayısı");
        return None;
    }

    let mut shards: Vec<Option<bytes::Bytes>> = Vec::with_capacity(shard_keys.len());
    let mut found = 0usize;
    for key_str in &shard_keys {
        // Yeterli shard toplandıysa kalanı için ağa çıkma — decode 6 ile çalışır.
        let need_more = found < zenith_storage::DATA_SHARDS;

        let local = match key_str.parse::<zenith_core::ChunkKey>() {
            Ok(k) => chunks.get(k).await.ok(),
            Err(_) => None,
        };
        let data = match (local, need_more) {
            (Some(b), _) => Some(b),
            (None, true) => fetch_chunk_from_peers(state, key_str)
                .await
                .map(bytes::Bytes::from),
            (None, false) => None,
        };

        if data.is_some() {
            found += 1;
        }
        shards.push(data);
    }

    if found < zenith_storage::DATA_SHARDS {
        tracing::warn!(
            path,
            found,
            need = zenith_storage::DATA_SHARDS,
            "yeterli shard toplanamadı"
        );
        return None;
    }

    match zenith_storage::ErasureDecoder::decode(shards, original_size, shard_size) {
        Ok(bytes) => {
            // Bütünlük: decode edilen veri metadata'daki checksum ile doğrulanır.
            if let Some(expected) = meta_val.get("checksum").and_then(|c| c.as_str()) {
                use sha2::{Digest, Sha256};
                let actual = format!("{:x}", Sha256::digest(&bytes));
                if actual != expected {
                    tracing::warn!(path, "decode sonrası checksum uyuşmuyor — veri bozuk");
                    return None;
                }
            }
            tracing::info!(
                path,
                found,
                "dosya shard'lardan geri birleştirildi (RS 6,3)"
            );
            Some(bytes.to_vec())
        }
        Err(e) => {
            tracing::warn!(path, error = %e, "erasure decode başarısız");
            None
        }
    }
}

/// `GET /v1/files/{path}/download` — Dosya indir (gerçek veri).
pub async fn download_file(
    State(state): State<ApiState>,
    axum::extract::Path(path): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(fs) = state.file_store() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "file store not configured"})),
        )
            .into_response();
    };

    // Metadata al (content-type için) — önce local, yoksa KV'den.
    let content_type = match fs.get_metadata(&path).await {
        Ok(meta) => meta.content_type,
        Err(_) => {
            // Local'de yok — KV'den content_type al.
            if let Some(kv) = state.kv_store() {
                let meta_key = format!("__file_meta__:{}", path);
                if let Some(entry) = kv.get(&meta_key).await {
                    if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&entry.value) {
                        v.get("content_type")
                            .and_then(|c| c.as_str())
                            .unwrap_or("application/octet-stream")
                            .to_string()
                    } else {
                        return (
                            StatusCode::NOT_FOUND,
                            Json(
                                serde_json::json!({"error": format!("file '{}' not found", path)}),
                            ),
                        )
                            .into_response();
                    }
                } else {
                    return (
                        StatusCode::NOT_FOUND,
                        Json(serde_json::json!({"error": format!("file '{}' not found", path)})),
                    )
                        .into_response();
                }
            } else {
                return (
                    StatusCode::NOT_FOUND,
                    Json(serde_json::json!({"error": format!("file '{}' not found", path)})),
                )
                    .into_response();
            }
        }
    };

    // Gerçek veriyi al — önce local FileStore, yoksa shard'lardan geri birleştir.
    let data = match fs.download(&path).await {
        Ok(d) => Some(d),
        Err(_) => {
            // Local'de yok — KV metadata'sından shard_keys'i al, shard'ları
            // lokal chunk store'dan (yoksa peer'lardan) topla ve RS(6,3) ile
            // decode et. En az 6/9 shard yeterli.
            if let (Some(chunks), Some(kv)) = (state.chunks(), state.kv_store()) {
                let meta_key = format!("__file_meta__:{}", path);
                if let Some(entry) = kv.get(&meta_key).await {
                    if let Ok(meta_val) = serde_json::from_slice::<serde_json::Value>(&entry.value)
                    {
                        reconstruct_from_shards(&state, &chunks, &meta_val, &path).await
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            }
        }
    };

    match data {
        Some(bytes) => {
            let headers = [
                (axum::http::header::CONTENT_TYPE, content_type),
                (
                    axum::http::header::CONTENT_DISPOSITION,
                    format!(
                        "attachment; filename=\"{}\"",
                        path.rsplit('/').next().unwrap_or(&path)
                    ),
                ),
            ];
            (headers, bytes).into_response()
        }
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": format!("file '{}' not found", path)})),
        )
            .into_response(),
    }
}

/// `DELETE /v1/files/{path}` — Dosya sil.
pub async fn delete_file(
    State(state): State<ApiState>,
    axum::extract::Path(path): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(fs) = state.file_store() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "file store not configured"})),
        )
            .into_response();
    };

    match fs.delete(&path).await {
        Ok(_) => Json(serde_json::json!({"status": "ok", "deleted": path})).into_response(),
        Err(e) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

/// `GET /v1/files` — Dosya listesi.
pub async fn list_files(
    State(state): State<ApiState>,
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
) -> impl IntoResponse {
    let Some(fs) = state.file_store() else {
        return Json(serde_json::json!({"files": [], "count": 0})).into_response();
    };

    let files = if let Some(prefix) = params.get("prefix") {
        fs.list_prefix(prefix).await
    } else {
        fs.list().await
    };

    let total_size = fs.total_size().await;

    // Her dosya için parça sağlığı: kaç parçası şu an kümede erişilebilir.
    //
    // Bu sayı arayüzün en iddialı göstergesi ("9 parçadan 8'i yaşıyor,
    // 2 kayıp daha tolere edilir"), dolayısıyla TAHMİN EDİLMEMELİ.
    // "9 eksi çevrimdışı node sayısı" gibi bir kestirim yanlış olurdu:
    // parçalar tutarlı karma ile dağıldığı için çevrimdışı bir makine o
    // dosyanın hiç parçasını da tutuyor olabilir, altısını da.
    let alive = shard_liveness(&state, &files).await;

    let files_json: Vec<serde_json::Value> = files
        .iter()
        .map(|f| {
            let mut v = serde_json::json!(f);
            if let (Some(obj), Some(placement)) = (v.as_object_mut(), alive.get(&f.path)) {
                let live = placement.iter().filter(|s| s.alive).count();
                obj.insert("shards_alive".into(), serde_json::json!(live));
                obj.insert("shards_total".into(), serde_json::json!(placement.len()));
                obj.insert("shards".into(), serde_json::json!(placement));
            }
            v
        })
        .collect();

    Json(serde_json::json!({
        "files": files_json,
        "count": files.len(),
        "total_size_bytes": total_size,
    }))
    .into_response()
}

/// Bir parçanın kümedeki yeri.
///
/// `node_id` = parçayı elinde tutan makine; `None` ise parça hiçbir
/// erişilebilir makinede bulunamadı (kayıp ya da sahibi çevrimdışı).
#[derive(Serialize)]
struct ShardPlacement {
    /// Dosyanın parça listesindeki sıra — 0..K-1 veri, K..N-1 eşlik.
    index: usize,
    key: String,
    /// Parçanın bulunduğu makine (bulunamadıysa `None`).
    node_id: Option<String>,
    alive: bool,
    /// Eşlik (parity) parçası mı? İlk `DATA_SHARDS` tanesi veri.
    parity: bool,
}

/// Dosya başına parça yerleşimi ve canlılığı.
///
/// Peer başına TEK sorgu yapılır: tüm dosyaların parça anahtarları birleştirilip
/// bir kerede sorulur. Dosya başına ya da parça başına sormak, 9 parçalı 100
/// dosyada 900 istek ederdi.
///
/// Peer'lar eşzamanlı sorgulanır; cevap vermeyen biri diğerlerini bekletmez
/// (wire çağrılarının kendi zaman aşımı var).
async fn shard_liveness(
    state: &ApiState,
    files: &[zenith_system::FileMetadata],
) -> HashMap<String, Vec<ShardPlacement>> {
    use std::collections::HashSet;

    let mut result = HashMap::new();
    if files.is_empty() {
        return result;
    }

    // DİKKAT — doğru kaynak KV metadata'sındaki `shard_keys`.
    //
    // `FileMetadata.chunk_keys` kullanılmaz: dosya deposu orada 9 adet
    // rastgele UUID üretiyor ama o anahtarlarla hiçbir yere parça yazmıyor
    // (tüm blok SQLite'ta tek parça duruyor). Alanın dokümanı "erasure
    // coding parçalarının ID'leri" dese de öyle değil; oradan sayarsak
    // her dosya "0/9 parça yaşıyor" görünürdü.
    //
    // Gerçek RS(6,3) shard'ları yükleme sırasında chunk store'a yazılıp
    // anahtarları KV'ye `__file_meta__:{path}` altında saklanıyor —
    // indirmede kurtarma da bu listeyi kullanıyor.
    let mut per_file: HashMap<String, Vec<ChunkKey>> = HashMap::new();
    if let Some(kv) = state.kv_store() {
        for f in files {
            let meta_key = format!("__file_meta__:{}", f.path);
            let Some(entry) = kv.get(&meta_key).await else {
                continue;
            };
            let Ok(val) = serde_json::from_slice::<serde_json::Value>(&entry.value) else {
                continue;
            };
            let keys: Vec<ChunkKey> = val
                .get("shard_keys")
                .and_then(|v| v.as_array())
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str())
                        .filter_map(|s| s.parse::<ChunkKey>().ok())
                        .collect()
                })
                .unwrap_or_default();
            if !keys.is_empty() {
                per_file.insert(f.path.clone(), keys);
            }
        }
    }
    if per_file.is_empty() {
        return result;
    }

    // Tüm dosyaların parça anahtarlarını tekilleştir.
    let mut all_keys: HashSet<ChunkKey> = HashSet::new();
    for keys in per_file.values() {
        all_keys.extend(keys.iter().copied());
    }
    let key_list: Vec<ChunkKey> = all_keys.into_iter().collect();

    // Anahtar -> parçayı tutan makine. Yerleşim TAHMİN EDİLMEZ: her makineye
    // gerçekten sorulur. (Arayüz eskiden dosya yolunu hash'leyip sırayla
    // dağıtarak "hangi parça hangi makinede" haritası çiziyordu; Zenith
    // parçaları dosya yoluna göre değil chunk anahtarına göre dağıttığı için
    // o harita hayalîydi.)
    let mut owner: HashMap<ChunkKey, String> = HashMap::new();

    // Yerelde bulunanlar.
    if let Some(chunks) = state.chunks() {
        let me = state.node_id().to_string();
        for key in &key_list {
            if chunks.has(*key).await {
                owner.insert(*key, me.clone());
            }
        }
    }

    // Peer'lara tek seferde sor — hangi peer'ın hangi anahtarı verdiğini koru.
    if let (Some(peers), Some(transport)) = (state.peer_registry(), state.wire_transport()) {
        let mut set = tokio::task::JoinSet::new();
        for peer in peers.list().await {
            let keys = key_list.clone();
            let info = state.node_info.clone();
            let tr = transport.clone();
            let pid = peer.info.id.to_string();
            set.spawn(async move {
                (
                    pid,
                    zenith_net::have_chunks(peer.addr, keys, info, &tr).await,
                )
            });
        }
        while let Some(joined) = set.join_next().await {
            match joined {
                Ok((pid, Ok(present))) => {
                    for k in present {
                        // Yerel kopya önceliklidir; tek-sahip modelinde zaten
                        // çakışma beklenmez ama ilk cevap kazanır.
                        owner.entry(k).or_insert_with(|| pid.clone());
                    }
                }
                Ok((_, Err(e))) => {
                    tracing::debug!(error = %e, "peer parça varlık sorgusu başarısız");
                }
                Err(e) => tracing::debug!(error = %e, "parça varlık görevi düştü"),
            }
        }
    }

    for (path, keys) in per_file {
        let placement: Vec<ShardPlacement> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| {
                let node_id = owner.get(k).cloned();
                ShardPlacement {
                    index: i,
                    key: k.to_string(),
                    alive: node_id.is_some(),
                    node_id,
                    parity: i >= zenith_storage::DATA_SHARDS,
                }
            })
            .collect();
        result.insert(path, placement);
    }
    result
}

// ---------------------------------------------------------------------------
// Plugin Management
// ---------------------------------------------------------------------------

/// `POST /v1/plugins` — Yeni WASM plugin yükle.
pub async fn upload_plugin(
    State(state): State<ApiState>,
    Json(req): Json<UploadPluginRequest>,
) -> impl IntoResponse {
    let Some(pm) = state.plugin_manager() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "plugin manager not configured"})),
        )
            .into_response();
    };

    match pm.load(&req.name, &req.description, &req.wasm_base64).await {
        Ok(result) => Json(serde_json::json!(result)).into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

/// `GET /v1/plugins` — Yüklü plugin listesi.
pub async fn list_plugins(State(state): State<ApiState>) -> impl IntoResponse {
    let Some(pm) = state.plugin_manager() else {
        return Json(serde_json::json!({"plugins": [], "count": 0})).into_response();
    };

    let plugins = pm.list().await;
    Json(serde_json::json!({
        "plugins": plugins,
        "count": plugins.len(),
    }))
    .into_response()
}

/// `DELETE /v1/plugins/{name}` — Plugin sil.
pub async fn delete_plugin(
    State(state): State<ApiState>,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(pm) = state.plugin_manager() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "plugin manager not configured"})),
        )
            .into_response();
    };

    match pm.unload(&name).await {
        Ok(()) => Json(serde_json::json!({"status": "ok", "removed": name})).into_response(),
        Err(e) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

#[derive(serde::Deserialize)]
pub struct UploadPluginRequest {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub wasm_base64: String,
}

// ---------------------------------------------------------------------------
// Token üretimi (Admin only)
// ---------------------------------------------------------------------------

/// `POST /v1/auth/token` — Yeni JWT token üret (admin only).
///
/// Admin bu endpoint ile operator veya viewer token'ları üretebilir.
/// Öğrenme notu: RBAC'ın çalışması için farklı roller farklı token'lara
/// ihtiyaç duyar. Admin token'ı ile bu endpoint'i çağırarak
/// kısıtlı scope'lu token'lar üretilebilir.
///
/// Request body:
/// ```json
/// {
///   "subject": "my-service",
///   "scopes": ["operator"],
///   "expires_in_secs": 3600
/// }
/// ```
pub async fn generate_token_handler(
    State(state): State<ApiState>,
    // Auth kapalıyken (jwt_secret yok) middleware çalışmaz ve bu `None` olur;
    // o durumda zaten aşağıda "auth not configured" dönülüyor.
    caller: Option<axum::Extension<crate::auth::Claims>>,
    Json(body): Json<serde_json::Value>,
) -> impl IntoResponse {
    let Some(secret) = state.jwt_secret() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "auth not configured"})),
        )
            .into_response();
    };

    let subject = match body.get("subject").and_then(|v| v.as_str()) {
        Some(s) => s.to_string(),
        None => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "missing 'subject' field"})),
            )
                .into_response();
        }
    };

    let scopes: Vec<String> = match body.get("scopes") {
        Some(serde_json::Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| v.as_str().map(String::from))
            .collect(),
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "missing or invalid 'scopes' array"})),
            )
                .into_response();
        }
    };

    let valid_scopes = ["admin", "operator", "viewer"];
    let invalid: Vec<&str> = scopes
        .iter()
        .map(|s| s.as_str())
        .filter(|s| !valid_scopes.contains(s))
        .collect();

    if !invalid.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": format!("invalid scopes: {:?}", invalid),
                "valid_scopes": valid_scopes,
            })),
        )
            .into_response();
    }

    // YETKİ YÜKSELTME KORUMASI.
    //
    // Kural: kimse sahip OLMADIĞI bir yetkiyi veren token üretemez.
    //
    // Burada eskiden şu yorum vardı: "admin scope'u olan token sadece admin
    // üretebilir, bu zaten RBAC middleware tarafından kontrol ediliyor."
    // Kontrol EDİLMİYORDU: RBAC katmanı POST isteklerini `Write` sayar ve
    // operator de `Write` yetkisine sahiptir. Sonuç olarak operator tek
    // istekle kendine admin token üretebiliyordu (issue #19).
    //
    // Güvenliği başka bir katmana devretmek yerine çağıranın kimliğine
    // burada bakılıyor.
    if let Some(axum::Extension(caller)) = &caller {
        let caller_role = zenith_enterprise::highest_role(&caller.scope);
        let requested_role = zenith_enterprise::highest_role(&scopes);

        // İstenen rolü verebilmek için çağıranın o rolün gerektirdiği izne
        // sahip olması gerekir (Admin→Manage, Operator→Write, Viewer→Read).
        let required = match requested_role {
            zenith_enterprise::Role::Admin => zenith_enterprise::Permission::Manage,
            zenith_enterprise::Role::Operator => zenith_enterprise::Permission::Write,
            zenith_enterprise::Role::Viewer => zenith_enterprise::Permission::Read,
        };

        if !caller_role.has_permission(required) {
            warn!(
                caller = %caller.sub,
                caller_role = caller_role.as_str(),
                requested_role = requested_role.as_str(),
                "yetki yükseltme denemesi reddedildi"
            );
            return (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({
                    "error": "cannot issue a token with higher privileges than your own",
                    "your_role": caller_role.as_str(),
                    "requested_role": requested_role.as_str(),
                })),
            )
                .into_response();
        }
    }

    let expires_in_secs = body
        .get("expires_in_secs")
        .and_then(|v| v.as_u64())
        .unwrap_or(86400); // default: 24 saat

    // Max 30 gün
    let expires_in_secs = expires_in_secs.min(30 * 24 * 3600);

    match crate::auth::generate_token(&subject, scopes.clone(), expires_in_secs, &secret) {
        Ok(token) => {
            // Audit log.
            if let Some(audit) = state.audit_logger() {
                audit
                    .log(
                        zenith_enterprise::AuditAction::TokenGenerated {
                            subject: subject.clone(),
                            scopes: scopes.clone(),
                        },
                        "api",
                        Some("authenticated-user"),
                        "POST /v1/auth/token",
                        200,
                    )
                    .await;
            }
            Json(serde_json::json!({
                "token": token,
                "subject": subject,
                "scopes": scopes,
                "expires_in_secs": expires_in_secs,
            }))
            .into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": format!("token generation failed: {e}")})),
        )
            .into_response(),
    }
}

// ---------------------------------------------------------------------------
// Audit logging (Enterprise)
// ---------------------------------------------------------------------------

/// `GET /v1/audit` — Son audit log kayıtları.
pub async fn audit_logs(
    State(state): State<ApiState>,
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
) -> impl IntoResponse {
    let Some(logger) = state.audit_logger() else {
        return Json(serde_json::json!({"error": "audit logging not enabled"})).into_response();
    };

    let limit: usize = params
        .get("limit")
        .and_then(|s| s.parse().ok())
        .unwrap_or(50);

    let user_filter = params.get("user");
    let action_filter = params.get("action");

    let entries = logger
        .get_entries(
            Some(limit),
            user_filter.map(|s| s.as_str()),
            action_filter.map(|s| s.as_str()),
        )
        .await;

    Json(serde_json::json!({
        "count": entries.len(),
        "entries": entries,
    }))
    .into_response()
}

// ---------------------------------------------------------------------------
// Pipelines
// ---------------------------------------------------------------------------

/// Pipeline request: sıralı fonksiyon zincirleme.
/// Her adımın çıktısı sonraki adımın girdisi olur.
pub async fn submit_pipeline(
    State(state): State<ApiState>,
    Json(body): Json<serde_json::Value>,
) -> impl IntoResponse {
    let Some(executor) = state.pipeline_executor() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "pipeline executor not configured"})),
        )
            .into_response();
    };
    let executor = executor.clone();

    // steps: ["sha256 hello", "base64", "len"]
    let steps: Vec<String> = match body.get("steps") {
        Some(serde_json::Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| v.as_str().map(String::from))
            .collect(),
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "missing 'steps' array"})),
            )
                .into_response();
        }
    };

    if steps.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "empty pipeline"})),
        )
            .into_response();
    }

    if steps.len() > 10 {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "max 10 steps per pipeline"})),
        )
            .into_response();
    }

    let start = std::time::Instant::now();
    let mut current_input: Vec<u8> = Vec::new();
    let mut results: Vec<serde_json::Value> = Vec::new();

    for (i, step) in steps.iter().enumerate() {
        // Parse: "function_name arg1 arg2" → (name, input)
        let (func_name, explicit_input) = match step.split_once(' ') {
            Some((name, rest)) => (name.to_string(), rest.as_bytes().to_vec()),
            None => (step.clone(), Vec::new()),
        };

        // İlk adım: explicit input kullan.
        // Sonraki adımlar: önceki adımın çıktısını input olarak al.
        // Eğer explicit input varsa, önceki output'un sonuna ekle.
        let input = if i == 0 {
            explicit_input
        } else if explicit_input.is_empty() {
            current_input.clone()
        } else {
            // Önceki çıktı + explicit input birleştir.
            let mut combined = current_input.clone();
            if !combined.is_empty() {
                combined.push(b' ');
            }
            combined.extend_from_slice(&explicit_input);
            combined
        };

        match executor(func_name.clone(), input).await {
            Ok(output) => {
                let output_text = String::from_utf8_lossy(&output).trim().to_string();
                results.push(serde_json::json!({
                    "step": i,
                    "function": func_name,
                    "status": "ok",
                    "output": output_text,
                }));
                current_input = output_text.into_bytes();
            }
            Err(e) => {
                results.push(serde_json::json!({
                    "step": i,
                    "function": func_name,
                    "status": "error",
                    "error": e,
                }));
                let elapsed = start.elapsed().as_millis();
                return Json(serde_json::json!({
                    "status": "failed",
                    "failed_at_step": i,
                    "duration_ms": elapsed,
                    "steps": results,
                }))
                .into_response();
            }
        }
    }

    let elapsed = start.elapsed().as_millis();
    let final_output = results
        .last()
        .and_then(|r| r["output"].as_str())
        .unwrap_or("")
        .to_string();

    Json(serde_json::json!({
        "status": "completed",
        "final_output": final_output,
        "duration_ms": elapsed,
        "steps": results,
    }))
    .into_response()
}

pub fn router(state: ApiState) -> Router {
    // Public: auth gerektirmeyen endpoint'ler.
    let public = Router::new()
        .route("/health", get(health))
        .route("/metrics", get(metrics))
        .route("/dashboard", get(dashboard))
        // Yalnızca loopback'e token verir; kendi içinde kontrol eder.
        .route("/dashboard/session", get(dashboard_session));

    // Protected: JWT gerekli + rate limited.
    let protected = Router::new()
        .route("/v1/node", get(node_info))
        .route("/v1/status", get(status))
        .route("/v1/chunks", get(list_chunks).post(upload_chunk))
        .route("/v1/chunks/{key}", get(get_chunk).delete(delete_chunk))
        .route("/v1/chunks/{key}/data", get(get_chunk_data))
        .route("/v1/tasks", get(list_tasks).post(submit_task))
        .route("/v1/tasks/{id}", get(get_task))
        .route("/v1/cluster", get(cluster_status))
        .route("/v1/cluster/tasks", get(cluster_tasks))
        .route("/v1/cluster/join", post(cluster_join))
        .route("/v1/cluster/leave", post(cluster_leave))
        .route("/v1/functions", get(list_functions))
        .route("/v1/pipelines", post(submit_pipeline))
        .route("/v1/kv", get(kv_list))
        .route("/v1/kv/{key}", get(kv_get).put(kv_put).delete(kv_delete))
        .route("/v1/auth/token", post(generate_token_handler))
        .route("/v1/audit", get(audit_logs))
        .route("/v1/plugins", get(list_plugins).post(upload_plugin))
        .route("/v1/plugins/{name}", axum::routing::delete(delete_plugin))
        .route("/v1/files", get(list_files))
        .route("/v1/files/{path}/download", get(download_file))
        .route(
            "/v1/files/{path}",
            get(get_file).put(upload_file).delete(delete_file),
        )
        .route_layer(axum::extract::DefaultBodyLimit::max(100 * 1024 * 1024))
        .route("/v1/shutdown", post(shutdown_node))
        .layer(axum::middleware::from_fn(
            crate::rate_limit::rate_limit_middleware,
        ))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            crate::auth::require_auth,
        ));

    use tower_http::cors::{Any, CorsLayer};

    // SECURITY NOTE: Production'da allow_origin kısıtlanmalı.
    // Dashboard aynı origin'de serve edildiği için şimdilik Any.
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let rate_limiter =
        crate::rate_limit::RateLimiter::new(crate::rate_limit::RateLimitConfig::default());

    // Rate limiter cleanup — her 5 dakikada bir idle bucket'ları temizle (memory leak önlemi).
    {
        let rl_cleanup = rate_limiter.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(300));
            loop {
                interval.tick().await;
                rl_cleanup.cleanup().await;
            }
        });
    }

    Router::new()
        .merge(public)
        .merge(protected)
        .layer(DefaultBodyLimit::max(1024 * 1024)) // 1MB global limit; file upload kendi layer'ında 100MB
        .layer(cors)
        .layer(axum::Extension(rate_limiter))
        .with_state(state)
}
