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

// ---------------------------------------------------------------------------
// Yetki yukseltme — issue #19
//
// Operator rolundeki bir kullanici KENDINE admin token uretebiliyordu.
// Tek istekle operator -> admin; RBAC'in tamami anlamsizlasiyordu.
//
// Kok sebep: `generate_token_handler` cagiranin scope'una hic bakmiyordu.
// Kodda "bu zaten RBAC middleware tarafindan kontrol ediliyor" yorumu vardi
// ama RBAC katmani POST isteklerini `Write` sayiyor ve operator de `Write`
// yetkisine sahip.
//
// Kural: kimse sahip OLMADIGI bir yetkiyi veren token uretemez.
// ---------------------------------------------------------------------------

/// Verilen scope'lara sahip bir token ile token uretme istegi atar.
async fn token_uret_istegi(cagiran_scopes: Vec<&str>, istenen_scopes: Vec<&str>) -> StatusCode {
    let state = make_state(true);
    let app =
        zenith_api::ApiServer::new(ApiConfig::new("127.0.0.1:0".parse().unwrap()), state).router();

    let cagiran = generate_token(
        "cagiran",
        cagiran_scopes.iter().map(|s| (*s).to_string()).collect(),
        3600,
        SECRET,
    )
    .unwrap();

    let govde = serde_json::json!({
        "subject": "yeni-token",
        "scopes": istenen_scopes,
        "expires_in_secs": 3600
    });

    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/auth/token")
                .header("Authorization", format!("Bearer {cagiran}"))
                .header("Content-Type", "application/json")
                .body(Body::from(serde_json::to_vec(&govde).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();

    resp.status()
}

#[tokio::test]
async fn operator_admin_token_uretemez() {
    let kod = token_uret_istegi(vec!["operator"], vec!["admin"]).await;
    assert_eq!(
        kod,
        StatusCode::FORBIDDEN,
        "operator kendine admin token uretebildi — yetki yukseltme"
    );
}

#[tokio::test]
async fn operator_hic_token_uretemez() {
    // README: "Token generation endpoint — admin can issue viewer/operator
    // tokens". Token uretmek yetki dagitmaktir, yonetim islemidir; operator
    // ASAGI dogru bile token uretememeli.
    let kod = token_uret_istegi(vec!["operator"], vec!["viewer"]).await;
    assert_eq!(
        kod,
        StatusCode::FORBIDDEN,
        "token uretimi yalnizca admin'e ait olmali"
    );
}

#[tokio::test]
async fn viewer_hicbir_token_uretemez() {
    // RBAC katmani zaten viewer'i POST'ta durduruyor; regresyon icin sabitlendi.
    let kod = token_uret_istegi(vec!["viewer"], vec!["viewer"]).await;
    assert_eq!(kod, StatusCode::FORBIDDEN, "viewer token uretememeli");
}

#[tokio::test]
async fn admin_her_turlu_token_uretebilir() {
    for istenen in [vec!["admin"], vec!["operator"], vec!["viewer"]] {
        let kod = token_uret_istegi(vec!["admin"], istenen.clone()).await;
        assert!(
            kod.is_success(),
            "admin {istenen:?} token uretebilmeli, alinan: {kod}"
        );
    }
}

#[tokio::test]
async fn karisik_scope_istekte_admin_kacamaz() {
    // "viewer + admin" gibi karisik istek, admin iceriyorsa reddedilmeli.
    let kod = token_uret_istegi(vec!["operator"], vec!["viewer", "admin"]).await;
    assert_eq!(
        kod,
        StatusCode::FORBIDDEN,
        "karisik scope icinde admin gizlenerek yetki yukseltilebildi"
    );
}
