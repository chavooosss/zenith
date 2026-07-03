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

/// Round-robin load balancer
#[derive(Debug, Clone)]
struct NodePool {
    nodes: Vec<String>,
    counter: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    client: reqwest::Client,
    jwt_secret: Option<String>,
    /// (token, exp) — jwt_secret'tan üretilen token'ın cache'i.
    token_cache: std::sync::Arc<std::sync::Mutex<Option<(String, u64)>>>,
}

impl NodePool {
    fn new(nodes: Vec<String>, jwt_secret: Option<String>) -> Self {
        Self {
            nodes,
            counter: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .unwrap(),
            jwt_secret,
            token_cache: std::sync::Arc::new(std::sync::Mutex::new(None)),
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
    async fn status(&self, _: Request<StatusRequest>) -> Result<Response<StatusResponse>, Status> {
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
        _: Request<ClusterStatusRequest>,
    ) -> Result<Response<ClusterStatusResponse>, Status> {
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
        let key = &req.into_inner().key;
        let v = self.get(&format!("/v1/kv/{key}")).await?;
        Ok(Response::new(KvGetResponse {
            key: v["key"].as_str().unwrap_or("").to_string(),
            value: v["value"].as_str().unwrap_or("").to_string(),
            revision: v["revision"].as_u64().unwrap_or(0),
        }))
    }

    async fn kv_put(&self, req: Request<KvPutRequest>) -> Result<Response<KvPutResponse>, Status> {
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
        _: Request<ListChunksRequest>,
    ) -> Result<Response<ListChunksResponse>, Status> {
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
    let addr = format!("0.0.0.0:{grpc_port}").parse()?;
    let pool = NodePool::new(nodes, jwt_secret);

    info!(%addr, "gRPC gateway dinleniyor");

    Server::builder()
        .add_service(ZenithGatewayServer::new(pool))
        .serve(addr)
        .await?;

    Ok(())
}
