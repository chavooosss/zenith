//! JWT authentication middleware.
//!
//! Korumalı route'lara gelen istekler `Authorization: Bearer <token>` header'ı
//! taşımalıdır. Token HS256 ile imzalanmış geçerli bir JWT olmalıdır.
//!
//! `ApiState::jwt_secret` `None` ise auth devre dışı bırakılır (dev/test modu).

use axum::body::Body;
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Json, Response};
use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::state::ApiState;

// ---------------------------------------------------------------------------
// Claims
// ---------------------------------------------------------------------------

/// JWT payload.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Claims {
    /// Subject — node_id veya kullanıcı tanımlayıcısı.
    pub sub: String,
    /// İzin verilen scope'lar (örn. `["read", "write"]`).
    pub scope: Vec<String>,
    /// Expiry — Unix timestamp (sn).
    pub exp: u64,
    /// Issued-at — Unix timestamp (sn).
    pub iat: u64,
}

impl Claims {
    /// Şu andan itibaren `ttl_secs` saniyelik geçerli token claim'i oluşturur.
    #[must_use]
    pub fn new(sub: impl Into<String>, scope: Vec<String>, ttl_secs: u64) -> Self {
        let now = now_unix_secs();
        Self {
            sub: sub.into(),
            scope,
            exp: now + ttl_secs,
            iat: now,
        }
    }

    /// `scope` listesinde verilen izin var mı?
    #[must_use]
    pub fn has_scope(&self, required: &str) -> bool {
        self.scope.iter().any(|s| s == required || s == "admin")
    }
}

fn now_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

// ---------------------------------------------------------------------------
// Token üretimi
// ---------------------------------------------------------------------------

/// Verilen secret ile yeni bir JWT üretir.
///
/// Hata: secret geçersiz ya da encoding başarısız.
pub fn generate_token(
    sub: impl Into<String>,
    scope: Vec<String>,
    ttl_secs: u64,
    secret: &str,
) -> Result<String, jsonwebtoken::errors::Error> {
    let claims = Claims::new(sub, scope, ttl_secs);
    let key = EncodingKey::from_secret(secret.as_bytes());
    encode(&Header::new(Algorithm::HS256), &claims, &key)
}

/// Token'ı doğrular ve `Claims`'i döner.
pub fn validate_token(token: &str, secret: &str) -> Result<Claims, jsonwebtoken::errors::Error> {
    let key = DecodingKey::from_secret(secret.as_bytes());
    let mut validation = Validation::new(Algorithm::HS256);
    validation.validate_exp = true;
    let data = decode::<Claims>(token, &key, &validation)?;
    Ok(data.claims)
}

// ---------------------------------------------------------------------------
// Axum middleware
// ---------------------------------------------------------------------------

/// `Authorization: Bearer <token>` header'ını doğrulayan axum middleware.
///
/// `ApiState::jwt_secret` `None` ise istekler doğrudan geçer (dev modu).
pub async fn require_auth(
    State(state): State<ApiState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    // Dev modu: auth devre dışı.
    let Some(secret) = state.jwt_secret() else {
        return next.run(request).await;
    };

    // Header'ı çıkar.
    let auth_header = request
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());

    let token = match auth_header {
        Some(h) if h.starts_with("Bearer ") => &h["Bearer ".len()..],
        _ => {
            warn!("missing or malformed Authorization header");
            return (
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({
                    "error": "missing or malformed Authorization header",
                    "hint": "Authorization: Bearer <token>"
                })),
            )
                .into_response();
        }
    };

    // Token'ı doğrula.
    match validate_token(token, &secret) {
        Ok(claims) => {
            // RBAC kontrolü — scope'tan rol belirle, endpoint'e erişim izni kontrol et.
            let role = zenith_enterprise::highest_role(&claims.scope);
            let method = request.method().as_str();
            let path = request.uri().path();

            match zenith_enterprise::check_access(role, method, path) {
                zenith_enterprise::AccessResult::Allowed => {
                    // Doğrulanmış kimliği handler'lara ilet.
                    //
                    // Bazı handler'lar ÇAĞIRANIN kim olduğunu bilmek zorunda:
                    // token üretimi kendinden yüksek yetki verilmesini
                    // engellemek için buna bakar. Eskiden Claims burada
                    // bırakılıyordu ve handler çağıranı göremediği için
                    // operator kendine admin token üretebiliyordu.
                    let mut request = request;
                    request.extensions_mut().insert(claims);
                    next.run(request).await
                }
                zenith_enterprise::AccessResult::Denied {
                    role,
                    required,
                    endpoint,
                } => {
                    warn!(
                        %role, ?required, %endpoint,
                        "RBAC erişim reddedildi"
                    );
                    (
                        StatusCode::FORBIDDEN,
                        Json(serde_json::json!({
                            "error": "access denied",
                            "role": role.as_str(),
                            "required": format!("{:?}", required),
                            "endpoint": endpoint
                        })),
                    )
                        .into_response()
                }
            }
        }
        Err(e) => {
            warn!(error = %e, "jwt validation failed");
            (
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({
                    "error": "invalid or expired token",
                    "detail": e.to_string()
                })),
            )
                .into_response()
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "test-secret-minimum-32-bytes-long!!";

    #[test]
    fn token_roundtrip() {
        let token = generate_token("node-1", vec!["read".into(), "write".into()], 3600, SECRET)
            .expect("token oluşturulmalı");
        let claims = validate_token(&token, SECRET).expect("token geçerli olmalı");
        assert_eq!(claims.sub, "node-1");
        assert!(claims.has_scope("read"));
        assert!(claims.has_scope("write"));
    }

    #[test]
    fn wrong_secret_fails() {
        let token = generate_token("node-1", vec!["read".into()], 3600, SECRET).unwrap();
        let result = validate_token(&token, "wrong-secret");
        assert!(result.is_err(), "yanlış secret ile token geçmemeli");
    }

    #[test]
    fn expired_token_fails() {
        // ttl_secs = 0 → exp = iat → zaten süresi dolmuş.
        let claims = Claims {
            sub: "node-1".into(),
            scope: vec!["read".into()],
            exp: 1, // 1970'te süresi dolmuş
            iat: 1,
        };
        let key = EncodingKey::from_secret(SECRET.as_bytes());
        let token = encode(&Header::new(Algorithm::HS256), &claims, &key).unwrap();
        let result = validate_token(&token, SECRET);
        assert!(result.is_err(), "süresi dolmuş token geçmemeli");
    }

    #[test]
    fn admin_scope_passes_any_check() {
        let claims = Claims::new("node-1", vec!["admin".into()], 3600);
        assert!(claims.has_scope("read"));
        assert!(claims.has_scope("write"));
        assert!(claims.has_scope("delete"));
    }

    #[test]
    fn missing_scope_fails() {
        let claims = Claims::new("node-1", vec!["read".into()], 3600);
        assert!(!claims.has_scope("write"));
    }
}
