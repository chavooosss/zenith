//! JWT auth middleware entegrasyon testleri.
//!
//! Gerçek bir axum sunucusu ayağa kaldırır, HTTP istekleri gönderir.

use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tokio::sync::watch;
use tower::ServiceExt;
use zenith_api::{generate_token, ApiConfig, ApiState};
use zenith_core::{NodeId, NodeInfo, ResourceLimits};
use zenith_system::SystemMetrics;

const SECRET: &str = "test-jwt-secret-minimum-32-bytes!!";

fn make_state(with_auth: bool) -> ApiState {
    let node_id = NodeId::new();
    let info = NodeInfo {
        id: node_id,
        name: "test-node".to_string(),
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        api_port: 0,
        protocol_version: 1,
    };
    let metrics = Arc::new(SystemMetrics::default());
    let limits = ResourceLimits::default();
    let (state_tx, state_rx) = watch::channel(zenith_core::NodeState::Running);
    drop(state_tx);

    let state = ApiState::new(
        info,
        state_rx,
        Instant::now(),
        metrics,
        limits,
        None,
        Arc::new(|| {}),
    );

    if with_auth {
        state.with_jwt_secret(SECRET)
    } else {
        state
    }
}

// ---------------------------------------------------------------------------
// Auth devre dışı — tüm istekler geçer
// ---------------------------------------------------------------------------

#[tokio::test]
async fn no_auth_mode_allows_all_requests() {
    let state = make_state(false);
    let app =
        zenith_api::ApiServer::new(ApiConfig::new("127.0.0.1:0".parse().unwrap()), state).router();

    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

// ---------------------------------------------------------------------------
// Auth aktif — token olmadan 401
// ---------------------------------------------------------------------------

#[tokio::test]
async fn auth_mode_rejects_missing_token() {
    let state = make_state(true);
    let app =
        zenith_api::ApiServer::new(ApiConfig::new("127.0.0.1:0".parse().unwrap()), state).router();

    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

// ---------------------------------------------------------------------------
// Auth aktif — geçerli token ile 200
// ---------------------------------------------------------------------------

#[tokio::test]
async fn auth_mode_accepts_valid_token() {
    let state = make_state(true);
    let app =
        zenith_api::ApiServer::new(ApiConfig::new("127.0.0.1:0".parse().unwrap()), state).router();

    let token = generate_token("test-node", vec!["read".into()], 3600, SECRET).unwrap();

    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/status")
                .header("Authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

// ---------------------------------------------------------------------------
// Auth aktif — yanlış secret ile üretilmiş token 401
// ---------------------------------------------------------------------------

#[tokio::test]
async fn auth_mode_rejects_wrong_secret_token() {
    let state = make_state(true);
    let app =
        zenith_api::ApiServer::new(ApiConfig::new("127.0.0.1:0".parse().unwrap()), state).router();

    let token = generate_token("node", vec!["read".into()], 3600, "wrong-secret").unwrap();

    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/status")
                .header("Authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

// ---------------------------------------------------------------------------
// Public endpoint'ler token olmadan çalışır
// ---------------------------------------------------------------------------

#[tokio::test]
async fn health_is_public_even_with_auth() {
    let state = make_state(true);
    let app =
        zenith_api::ApiServer::new(ApiConfig::new("127.0.0.1:0".parse().unwrap()), state).router();

    let response = app
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn metrics_is_public_even_with_auth() {
    let state = make_state(true);
    let app =
        zenith_api::ApiServer::new(ApiConfig::new("127.0.0.1:0".parse().unwrap()), state).router();

    let response = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}
