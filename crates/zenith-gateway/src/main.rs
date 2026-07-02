//! Zenith Gateway — gRPC + HTTP proxy entry point.

mod server;

use anyhow::Result;
use clap::Parser;
use tracing::info;

#[derive(Parser, Debug)]
#[command(name = "zenith-gateway", about = "Zenith Grid OS gRPC/HTTP Gateway")]
struct Args {
    /// Backend node adresleri (virgülle ayrılmış)
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    nodes: String,

    /// gRPC listen port
    #[arg(long, default_value = "9090")]
    grpc_port: u16,

    /// JWT secret (node'larla aynı olmalı)
    #[arg(long, env = "ZENITH_JWT_SECRET")]
    jwt_secret: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "zenith_gateway=info,info".parse().unwrap()),
        )
        .init();

    let args = Args::parse();

    let nodes: Vec<String> = args
        .nodes
        .split(',')
        .map(|s| s.trim().to_string())
        .collect();

    info!(
        grpc_port = args.grpc_port,
        node_count = nodes.len(),
        "zenith gateway başlatılıyor"
    );

    if args.jwt_secret.is_none() && std::env::var("ZENITH_TOKEN").is_err() {
        tracing::warn!(
            "--jwt-secret (veya ZENITH_JWT_SECRET) ve ZENITH_TOKEN ikisi de yok — \
             backend istekleri 401 alacak"
        );
    }

    server::run(nodes, args.grpc_port, args.jwt_secret).await
}
