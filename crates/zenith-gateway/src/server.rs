//! gRPC server implementation — backend node'lara HTTP forward yapar.

use anyhow::Result;
use tonic::{transport::Server, Request, Response, Status};
use tracing::info;

// Proto generated code
pub mod zenith_proto {
    tonic::include_proto!("zenith");
}

use zenith_proto::zenith_gateway_server::{ZenithGateway, ZenithGatewayServer};
use zenith_proto::*;

/// Backend node'ların beklediği JWT payload'ı (zenith-api::Claims ile aynı).
#[derive(serde::Serialize)]
struct GatewayClaims {
    sub: String,
    scope: Vec<String>,
    exp: u64,
    iat: u64,
}

// ---------------------------------------------------------------------------
// Gelen çağrıların kimlik doğrulaması
//
// Gateway backend'lere KENDİ admin token'ını üretip gönderiyor. Dolayısıyla
// gRPC portuna erişebilen herkes, giriş denetimi olmadan cluster üzerinde tam
// yetki kazanır (ZENITH-GW-AUTH). Aşağıdaki katman her çağrıdan önce arayanın
// kimliğini ve yetkisini doğrular.
// ---------------------------------------------------------------------------

/// Gelen token'dan okunan alanlar (imza doğrulandıktan sonra).
#[derive(serde::Deserialize)]
struct IncomingClaims {
    #[serde(default)]
    sub: String,
    #[serde(default)]
    scope: Vec<String>,
}

/// Bir gRPC metodunun gerektirdiği yetki seviyesi.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Access {
    /// Okuma — viewer dahil herkes.
    Read,
    /// Değiştirme — operator veya admin gerekir.
    Write,
}

/// Gateway gelen çağrıları nasıl doğrulayacak?
#[derive(Clone)]
enum GatewayAuth {
    /// JWT imzası bu secret ile doğrulanır (normal mod — rol denetimi yapılır).
    Jwt(String),
    /// Sabit token birebir karşılaştırılır (ZENITH_TOKEN fallback — rol yok).
    SharedToken(String),
}

// Secret'ların log'a sızmaması için Debug elle yazıldı.
impl std::fmt::Debug for GatewayAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Jwt(_) => f.write_str("Jwt(<redacted>)"),
            Self::SharedToken(_) => f.write_str("SharedToken(<redacted>)"),
        }
    }
}

/// Sabit zamanlı karşılaştırma — token uzunluğu/içeriği zamanlama ile sızmasın.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Scope listesi yazma yetkisi veriyor mu?
fn scopes_allow_write(scopes: &[String]) -> bool {
    scopes.iter().any(|s| {
        matches!(
            s.trim().to_ascii_lowercase().as_str(),
            "admin" | "operator" | "op" | "write"
        )
    })
}

/// Round-robin load balancer
#[derive(Debug, Clone)]
struct NodePool {
    nodes: Vec<String>,
    counter: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    client: reqwest::Client,
    jwt_secret: Option<String>,
    /// (token, exp) — jwt_secret'tan üretilen token'ın cache'i.
    token_cache: std::sync::Arc<std::sync::Mutex<Option<(String, u64)>>>,
    /// Gelen çağrıların doğrulama yöntemi.
    auth: GatewayAuth,
}

impl NodePool {
    fn new(nodes: Vec<String>, jwt_secret: Option<String>, auth: GatewayAuth) -> Self {
        // Node dış arayüze bağlıysa istemci API'si https konuşur ve
        // sertifikasını grid secret'tan türetir. Gateway'in `jwt_secret`'i
        // zaten o secret'tır, dolayısıyla aynı kökü türetip sunucuyu
        // gerçekten doğrulayabiliriz. Node'lar düz http'deyse bu ayarın
        // hiçbir etkisi olmaz.
        let mut builder = reqwest::Client::builder().timeout(std::time::Duration::from_secs(10));
        if let Some(secret) = jwt_secret.as_deref() {
            match zenith_security::build_api_client_config(secret) {
                Ok(tls) => builder = builder.use_preconfigured_tls((*tls).clone()),
                Err(e) => tracing::warn!(
                    error = %e,
                    "grid sertifika kökü türetilemedi — https node'lar doğrulanamayacak"
                ),
            }
        }

        Self {
            nodes,
            counter: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            client: builder.build().unwrap(),
            jwt_secret,
            token_cache: std::sync::Arc::new(std::sync::Mutex::new(None)),
            auth,
        }
    }

    /// Gelen çağrıyı doğrular. Her gRPC metodunun İLK satırı bu olmalıdır.
    ///
    /// `authorization: Bearer <token>` metadata'sı bekler.
    // `Status` 176 bayt — boyutu tonic tarafından belirleniyor ve tüm gRPC
    // metotları zaten onu döndürüyor. Box'lamak her çağrı yerinde açmayı
    // gerektirir, kazanç yok.
    #[allow(clippy::result_large_err)]
    fn authorize<T>(&self, req: &Request<T>, need: Access) -> Result<(), Status> {
        let raw = req
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| {
                Status::unauthenticated("authorization metadata eksik (Bearer <token> bekleniyor)")
            })?;

        let token = raw.strip_prefix("Bearer ").unwrap_or(raw).trim();
        if token.is_empty() {
            return Err(Status::unauthenticated("bearer token boş"));
        }

        match &self.auth {
            GatewayAuth::Jwt(secret) => {
                let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::HS256);
                validation.validate_exp = true;
                let data = jsonwebtoken::decode::<IncomingClaims>(
                    token,
                    &jsonwebtoken::DecodingKey::from_secret(secret.as_bytes()),
                    &validation,
                )
                .map_err(|e| {
                    tracing::warn!(error = %e, "gateway: token doğrulanamadı");
                    Status::unauthenticated("geçersiz veya süresi dolmuş token")
                })?;

                if need == Access::Write && !scopes_allow_write(&data.claims.scope) {
                    tracing::warn!(
                        subject = %data.claims.sub,
                        "gateway: yazma yetkisi olmayan çağrı reddedildi"
                    );
                    return Err(Status::permission_denied(
                        "bu işlem için operator veya admin yetkisi gerekir",
                    ));
                }
                Ok(())
            }
            GatewayAuth::SharedToken(expected) => {
                if constant_time_eq(token.as_bytes(), expected.as_bytes()) {
                    Ok(())
                } else {
                    Err(Status::unauthenticated("token eşleşmedi"))
                }
            }
        }
    }

    fn next(&self) -> &str {
        let idx = self
            .counter
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            % self.nodes.len();
        &self.nodes[idx]
    }

    fn token(&self) -> String {
        // Öncelik: --jwt-secret verildiyse gateway kendi admin token'ını üretir
        // (1 saat geçerli, son 60 saniyede yenilenir). Yoksa ZENITH_TOKEN env
        // fallback'i — hazır bir token'la çalıştırmak için.
        if let Some(secret) = &self.jwt_secret {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let mut cache = self.token_cache.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((tok, exp)) = cache.as_ref() {
                if now + 60 < *exp {
                    return tok.clone();
                }
            }
            let claims = GatewayClaims {
                sub: "gateway".to_string(),
                scope: vec!["admin".to_string()],
                exp: now + 3600,
                iat: now,
            };
            match jsonwebtoken::encode(
                &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
                &claims,
                &jsonwebtoken::EncodingKey::from_secret(secret.as_bytes()),
            ) {
                Ok(tok) => {
                    *cache = Some((tok.clone(), claims.exp));
                    return tok;
                }
                Err(e) => {
                    tracing::warn!(error = %e, "gateway token üretilemedi — ZENITH_TOKEN fallback");
                }
            }
        }
        std::env::var("ZENITH_TOKEN").unwrap_or_default()
    }

    async fn get(&self, path: &str) -> Result<serde_json::Value, Status> {
        let url = format!("{}{}", self.next(), path);
        let resp = self
            .client
            .get(&url)
            .bearer_auth(self.token())
            .send()
            .await
            .map_err(|e| Status::unavailable(format!("backend unreachable: {e}")))?;

        if !resp.status().is_success() {
            let code = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            return Err(Status::internal(format!("backend error {code}: {body}")));
        }

        resp.json()
            .await
            .map_err(|e| Status::internal(format!("json parse error: {e}")))
    }

    async fn put_bytes(
        &self,
        path: &str,
        data: Vec<u8>,
        content_type: &str,
    ) -> Result<serde_json::Value, Status> {
        let url = format!("{}{}", self.next(), path);
        let resp = self
            .client
            .put(&url)
            .bearer_auth(self.token())
            .header("content-type", content_type)
            .body(data)
            .send()
            .await
            .map_err(|e| Status::unavailable(format!("backend unreachable: {e}")))?;

        if !resp.status().is_success() {
            let code = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            return Err(Status::internal(format!("backend error {code}: {body}")));
        }

        resp.json()
            .await
            .map_err(|e| Status::internal(format!("json parse error: {e}")))
    }

    #[allow(dead_code)]
    async fn put_json(
        &self,
        path: &str,
        body: serde_json::Value,
    ) -> Result<serde_json::Value, Status> {
        let url = format!("{}{}", self.next(), path);
        let resp = self
            .client
            .put(&url)
            .bearer_auth(self.token())
            .json(&body)
            .send()
            .await
            .map_err(|e| Status::unavailable(format!("backend unreachable: {e}")))?;

        if !resp.status().is_success() {
            let code = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            return Err(Status::internal(format!("backend error {code}: {body}")));
        }

        resp.json()
            .await
            .map_err(|e| Status::internal(format!("json parse error: {e}")))
    }

    async fn delete(&self, path: &str) -> Result<serde_json::Value, Status> {
        let url = format!("{}{}", self.next(), path);
        let resp = self
            .client
            .delete(&url)
            .bearer_auth(self.token())
            .send()
            .await
            .map_err(|e| Status::unavailable(format!("backend unreachable: {e}")))?;

        resp.json()
            .await
            .map_err(|e| Status::internal(format!("json parse error: {e}")))
    }

    async fn get_bytes(&self, path: &str) -> Result<(Vec<u8>, String), Status> {
        let url = format!("{}{}", self.next(), path);
        let resp = self
            .client
            .get(&url)
            .bearer_auth(self.token())
            .send()
            .await
            .map_err(|e| Status::unavailable(format!("backend unreachable: {e}")))?;

        if !resp.status().is_success() {
            let code = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            return Err(Status::not_found(format!("backend error {code}: {body}")));
        }

        let ct = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("application/octet-stream")
            .to_string();

        let bytes = resp
            .bytes()
            .await
            .map_err(|e| Status::internal(format!("read error: {e}")))?;

        Ok((bytes.to_vec(), ct))
    }
}

#[tonic::async_trait]
impl ZenithGateway for NodePool {
    // ── Status ──────────────────────────────────────────
    async fn status(
        &self,
        req: Request<StatusRequest>,
    ) -> Result<Response<StatusResponse>, Status> {
        self.authorize(&req, Access::Read)?;
        let v = self.get("/v1/status").await?;
        Ok(Response::new(StatusResponse {
            node_id: v["node"]["id"].as_str().unwrap_or("").to_string(),
            node_name: v["node"]["name"].as_str().unwrap_or("").to_string(),
            state: v["health"].as_str().unwrap_or("unknown").to_string(),
            ready: v["report"]["ready"].as_bool().unwrap_or(false),
            uptime_secs: v["report"]["uptime_secs"].as_u64().unwrap_or(0),
            peers: v["report"]["connections"].as_u64().unwrap_or(0) as u32,
            chunks: v["report"]["chunks"].as_u64().unwrap_or(0) as u32,
        }))
    }

    async fn cluster_status(
        &self,
        req: Request<ClusterStatusRequest>,
    ) -> Result<Response<ClusterStatusResponse>, Status> {
        self.authorize(&req, Access::Read)?;
        let v = self.get("/v1/cluster").await?;
        let nodes = v["nodes"].as_array().cloned().unwrap_or_default();
        Ok(Response::new(ClusterStatusResponse {
            local_node: v["local_node"].as_str().unwrap_or("").to_string(),
            total_nodes: v["total_nodes"].as_u64().unwrap_or(0) as u32,
            alive_nodes: v["alive_nodes"].as_u64().unwrap_or(0) as u32,
            nodes: nodes
                .iter()
                .map(|n| ClusterNode {
                    node_id: n["node_id"].as_str().unwrap_or("").to_string(),
                    alive: n["alive"].as_bool().unwrap_or(false),
                    last_updated: n["last_updated"].as_u64().unwrap_or(0),
                })
                .collect(),
        }))
    }

    // ── KV ──────────────────────────────────────────────
    async fn kv_get(&self, req: Request<KvGetRequest>) -> Result<Response<KvGetResponse>, Status> {
        self.authorize(&req, Access::Read)?;
        let key = &req.into_inner().key;
        let v = self.get(&format!("/v1/kv/{key}")).await?;
        Ok(Response::new(KvGetResponse {
            key: v["key"].as_str().unwrap_or("").to_string(),
            value: v["value"].as_str().unwrap_or("").to_string(),
            revision: v["revision"].as_u64().unwrap_or(0),
        }))
    }

    async fn kv_put(&self, req: Request<KvPutRequest>) -> Result<Response<KvPutResponse>, Status> {
        self.authorize(&req, Access::Write)?;
        let inner = req.into_inner();
        let v = self
            .put_bytes(
                &format!("/v1/kv/{}", inner.key),
                inner.value,
                "application/octet-stream",
            )
            .await?;
        Ok(Response::new(KvPutResponse {
            status: v["status"].as_str().unwrap_or("ok").to_string(),
            replicated: v["replicated"].as_bool().unwrap_or(false),
        }))
    }

    async fn kv_delete(
        &self,
        req: Request<KvDeleteRequest>,
    ) -> Result<Response<KvDeleteResponse>, Status> {
        self.authorize(&req, Access::Write)?;
        let key = &req.into_inner().key;
        let v = self.delete(&format!("/v1/kv/{key}")).await?;
        Ok(Response::new(KvDeleteResponse {
            status: v["status"].as_str().unwrap_or("ok").to_string(),
            deleted: v["deleted"].as_str().unwrap_or("").to_string(),
        }))
    }

    async fn kv_list(
        &self,
        req: Request<KvListRequest>,
    ) -> Result<Response<KvListResponse>, Status> {
        self.authorize(&req, Access::Read)?;
        let prefix = req.into_inner().prefix;
        let path = if prefix.is_empty() {
            "/v1/kv".to_string()
        } else {
            format!("/v1/kv?prefix={prefix}")
        };
        let v = self.get(&path).await?;
        let entries = v["entries"].as_array().cloned().unwrap_or_default();
        Ok(Response::new(KvListResponse {
            count: entries.len() as u32,
            entries: entries
                .iter()
                .map(|e| KvEntry {
                    key: e["key"].as_str().unwrap_or("").to_string(),
                    value: e["value"].as_str().unwrap_or("").to_string(),
                    revision: e["revision"].as_u64().unwrap_or(0),
                })
                .collect(),
        }))
    }

    // ── Files ────────────────────────────────────────────
    async fn upload_file(
        &self,
        req: Request<UploadFileRequest>,
    ) -> Result<Response<UploadFileResponse>, Status> {
        self.authorize(&req, Access::Write)?;
        let inner = req.into_inner();
        let ct = if inner.content_type.is_empty() {
            "application/octet-stream"
        } else {
            &inner.content_type
        };
        let v = self
            .put_bytes(&format!("/v1/files/{}", inner.path), inner.data, ct)
            .await?;
        Ok(Response::new(UploadFileResponse {
            path: v["path"].as_str().unwrap_or("").to_string(),
            size: v["size"].as_u64().unwrap_or(0),
            checksum: v["checksum"].as_str().unwrap_or("").to_string(),
            chunks: v["chunks"].as_u64().unwrap_or(0) as u32,
        }))
    }

    async fn download_file(
        &self,
        req: Request<DownloadFileRequest>,
    ) -> Result<Response<DownloadFileResponse>, Status> {
        self.authorize(&req, Access::Read)?;
        let path = req.into_inner().path;
        let (data, content_type) = self
            .get_bytes(&format!("/v1/files/{path}/download"))
            .await?;
        Ok(Response::new(DownloadFileResponse { data, content_type }))
    }

    async fn list_files(
        &self,
        req: Request<ListFilesRequest>,
    ) -> Result<Response<ListFilesResponse>, Status> {
        self.authorize(&req, Access::Read)?;
        let prefix = req.into_inner().prefix;
        let path = if prefix.is_empty() {
            "/v1/files".to_string()
        } else {
            format!("/v1/files?prefix={prefix}")
        };
        let v = self.get(&path).await?;
        let files: Vec<String> = v["files"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|f| f.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        Ok(Response::new(ListFilesResponse {
            count: files.len() as u32,
            total_size_bytes: v["total_size_bytes"].as_u64().unwrap_or(0),
            files,
        }))
    }

    async fn delete_file(
        &self,
        req: Request<DeleteFileRequest>,
    ) -> Result<Response<DeleteFileResponse>, Status> {
        self.authorize(&req, Access::Write)?;
        let path = req.into_inner().path;
        let v = self.delete(&format!("/v1/files/{path}")).await?;
        Ok(Response::new(DeleteFileResponse {
            status: v["status"].as_str().unwrap_or("ok").to_string(),
            deleted: v["deleted"].as_str().unwrap_or("").to_string(),
        }))
    }

    // ── Chunks ───────────────────────────────────────────
    async fn list_chunks(
        &self,
        req: Request<ListChunksRequest>,
    ) -> Result<Response<ListChunksResponse>, Status> {
        self.authorize(&req, Access::Read)?;
        let v = self.get("/v1/chunks").await?;
        let chunks = v["chunks"].as_array().cloned().unwrap_or_default();
        Ok(Response::new(ListChunksResponse {
            chunks: chunks
                .iter()
                .map(|c| ChunkInfo {
                    key: c["key"].as_str().unwrap_or("").to_string(),
                    size: c["size"].as_u64().unwrap_or(0),
                    checksum: c["checksum"].as_str().unwrap_or("").to_string(),
                })
                .collect(),
        }))
    }
}

pub async fn run(nodes: Vec<String>, grpc_port: u16, jwt_secret: Option<String>) -> Result<()> {
    let env_token = std::env::var("ZENITH_TOKEN")
        .ok()
        .filter(|t| !t.trim().is_empty());

    // Gateway backend'lere kendi admin token'ını üretir. Giriş denetimi
    // olmadan açılırsa gRPC portuna erişen herkes cluster'da tam yetki kazanır.
    // Bu yüzden doğrulama yöntemi yoksa BAŞLAMAYI REDDEDİYORUZ.
    let auth = match (jwt_secret.as_ref(), env_token.as_ref()) {
        (Some(secret), _) => GatewayAuth::Jwt(secret.clone()),
        (None, Some(token)) => {
            tracing::warn!(
                "--jwt-secret verilmedi — gelen çağrılar ZENITH_TOKEN ile birebir \
                 karşılaştırılacak. Bu modda rol denetimi (viewer/operator) YAPILAMAZ; \
                 token'ı bilen herkes yazma işlemi yapabilir."
            );
            GatewayAuth::SharedToken(token.clone())
        }
        (None, None) => {
            anyhow::bail!(
                "gateway kimlik doğrulaması yapılandırılmadı — başlatma reddedildi.\n\
                 --jwt-secret (veya ZENITH_JWT_SECRET) ya da ZENITH_TOKEN verilmelidir.\n\
                 Gateway backend'lere admin yetkisiyle bağlandığı için, doğrulamasız \
                 çalıştırmak gRPC portuna erişen herkese cluster üzerinde tam yetki verir."
            );
        }
    };

    let addr = format!("0.0.0.0:{grpc_port}").parse()?;
    let pool = NodePool::new(nodes, jwt_secret, auth);

    info!(%addr, "gRPC gateway dinleniyor (gelen çağrılar kimlik doğrulamasına tabi)");

    Server::builder()
        .add_service(ZenithGatewayServer::new(pool))
        .serve(addr)
        .await?;

    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    const SECRET: &str = "gateway-test-secret-minimum-32-karakter!";

    fn pool_with(auth: GatewayAuth) -> NodePool {
        NodePool::new(vec!["http://127.0.0.1:8080".into()], None, auth)
    }

    fn token_with(scope: Vec<&str>, ttl_secs: i64) -> String {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let claims = GatewayClaims {
            sub: "test".into(),
            scope: scope.into_iter().map(String::from).collect(),
            exp: (now + ttl_secs).max(0) as u64,
            iat: now as u64,
        };
        jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
            &claims,
            &jsonwebtoken::EncodingKey::from_secret(SECRET.as_bytes()),
        )
        .expect("token üretilmeli")
    }

    /// Verilen authorization header'ı ile bir istek kurar.
    fn request_with_auth(header: Option<&str>) -> Request<()> {
        let mut req = Request::new(());
        if let Some(h) = header {
            req.metadata_mut()
                .insert("authorization", h.parse().expect("geçerli metadata"));
        }
        req
    }

    // --- Kimlik doğrulama yokluğu ---

    #[test]
    fn missing_authorization_is_rejected() {
        let pool = pool_with(GatewayAuth::Jwt(SECRET.into()));
        let err = pool
            .authorize(&request_with_auth(None), Access::Read)
            .expect_err("header'sız çağrı reddedilmeli");
        assert_eq!(err.code(), Code::Unauthenticated);
    }

    #[test]
    fn empty_bearer_is_rejected() {
        let pool = pool_with(GatewayAuth::Jwt(SECRET.into()));
        let err = pool
            .authorize(&request_with_auth(Some("Bearer ")), Access::Read)
            .expect_err("boş token reddedilmeli");
        assert_eq!(err.code(), Code::Unauthenticated);
    }

    // --- JWT modu ---

    #[test]
    fn valid_token_passes_read() {
        let pool = pool_with(GatewayAuth::Jwt(SECRET.into()));
        let header = format!("Bearer {}", token_with(vec!["viewer"], 3600));
        assert!(pool
            .authorize(&request_with_auth(Some(&header)), Access::Read)
            .is_ok());
    }

    #[test]
    fn viewer_cannot_write() {
        // Asıl regresyon: eskiden HİÇBİR kontrol yoktu, herkes yazabiliyordu.
        let pool = pool_with(GatewayAuth::Jwt(SECRET.into()));
        let header = format!("Bearer {}", token_with(vec!["viewer"], 3600));
        let err = pool
            .authorize(&request_with_auth(Some(&header)), Access::Write)
            .expect_err("viewer yazma yapamamalı");
        assert_eq!(err.code(), Code::PermissionDenied);
    }

    #[test]
    fn operator_can_write() {
        let pool = pool_with(GatewayAuth::Jwt(SECRET.into()));
        let header = format!("Bearer {}", token_with(vec!["operator"], 3600));
        assert!(pool
            .authorize(&request_with_auth(Some(&header)), Access::Write)
            .is_ok());
    }

    #[test]
    fn admin_can_write() {
        let pool = pool_with(GatewayAuth::Jwt(SECRET.into()));
        let header = format!("Bearer {}", token_with(vec!["admin"], 3600));
        assert!(pool
            .authorize(&request_with_auth(Some(&header)), Access::Write)
            .is_ok());
    }

    #[test]
    fn token_signed_with_other_secret_is_rejected() {
        let pool = pool_with(GatewayAuth::Jwt(
            "bambaska-bir-secret-32-karakterden-uzun".into(),
        ));
        let header = format!("Bearer {}", token_with(vec!["admin"], 3600));
        let err = pool
            .authorize(&request_with_auth(Some(&header)), Access::Read)
            .expect_err("yanlış secret ile imzalı token reddedilmeli");
        assert_eq!(err.code(), Code::Unauthenticated);
    }

    #[test]
    fn expired_token_is_rejected() {
        let pool = pool_with(GatewayAuth::Jwt(SECRET.into()));
        let header = format!("Bearer {}", token_with(vec!["admin"], -3600));
        let err = pool
            .authorize(&request_with_auth(Some(&header)), Access::Read)
            .expect_err("süresi dolmuş token reddedilmeli");
        assert_eq!(err.code(), Code::Unauthenticated);
    }

    #[test]
    fn garbage_token_is_rejected() {
        let pool = pool_with(GatewayAuth::Jwt(SECRET.into()));
        let err = pool
            .authorize(
                &request_with_auth(Some("Bearer bu-jwt-degil")),
                Access::Read,
            )
            .expect_err("bozuk token reddedilmeli");
        assert_eq!(err.code(), Code::Unauthenticated);
    }

    // --- Paylaşılan token modu ---

    #[test]
    fn shared_token_matches() {
        let pool = pool_with(GatewayAuth::SharedToken("gizli-token".into()));
        assert!(pool
            .authorize(
                &request_with_auth(Some("Bearer gizli-token")),
                Access::Write
            )
            .is_ok());
    }

    #[test]
    fn shared_token_mismatch_is_rejected() {
        let pool = pool_with(GatewayAuth::SharedToken("gizli-token".into()));
        let err = pool
            .authorize(
                &request_with_auth(Some("Bearer yanlis-token")),
                Access::Read,
            )
            .expect_err("eşleşmeyen token reddedilmeli");
        assert_eq!(err.code(), Code::Unauthenticated);
    }

    // --- Yardımcılar ---

    #[test]
    fn scope_write_permissions() {
        assert!(scopes_allow_write(&["admin".into()]));
        assert!(scopes_allow_write(&["operator".into()]));
        assert!(scopes_allow_write(&["OP".into()]));
        assert!(scopes_allow_write(&["viewer".into(), "write".into()]));
        assert!(!scopes_allow_write(&["viewer".into()]));
        assert!(!scopes_allow_write(&["read".into()]));
        assert!(!scopes_allow_write(&[]));
    }

    #[test]
    fn constant_time_eq_behaves_like_eq() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"abcd"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn auth_debug_does_not_leak_secret() {
        let d = format!("{:?}", GatewayAuth::Jwt("cok-gizli-secret".into()));
        assert!(
            !d.contains("cok-gizli"),
            "secret Debug çıktısına sızdı: {d}"
        );
        let d = format!("{:?}", GatewayAuth::SharedToken("cok-gizli-token".into()));
        assert!(!d.contains("cok-gizli"), "token Debug çıktısına sızdı: {d}");
    }
}
