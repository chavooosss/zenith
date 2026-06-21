//! CLI command implementations.

use std::path::Path;
use std::sync::Arc;

use anyhow::Context as _;
use tracing::info;
use zenith_infra::bootstrap;

use crate::context::NodeContext;
use crate::orchestrator::NodeOrchestrator;

use super::repl;

/// Node ID'yi diske kaydeder / diskten okur.
/// İlk boot'ta yeni ID oluşturulur ve kaydedilir.
/// Sonraki boot'larda aynı ID kullanılır.
fn persist_node_id(config: &mut zenith_infra::NodeConfig) {
    let id_path = std::path::PathBuf::from("/data/raft-state/node-id");

    // Dizin yoksa oluştur.
    if let Some(parent) = id_path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }

    // Önce diskten oku.
    if let Ok(contents) = std::fs::read_to_string(&id_path) {
        if let Ok(id) = contents.trim().parse::<zenith_core::NodeId>() {
            info!(%id, "persistent node-id diskten okundu");
            config.node_id = id;
            return;
        }
    }

    // Yoksa mevcut ID'yi kaydet.
    let id = config.node_id;
    if let Err(e) = std::fs::write(&id_path, id.to_string()) {
        tracing::warn!(error = %e, "node-id diske yazılamadı");
    } else {
        info!(%id, "yeni node-id diske kaydedildi");
    }
}

pub async fn run_start(config_path: &Path, repl: bool) -> anyhow::Result<()> {
    let mut config = bootstrap(config_path).await?;
    persist_node_id(&mut config);
    let ctx = NodeContext::new(config);
    let orchestrator = NodeOrchestrator::new(Arc::clone(&ctx));

    if repl {
        let node = orchestrator.context();
        let orch = orchestrator.run();
        tokio::select! {
            res = orch => res.context("orchestrator exited with error"),
            res = repl::run(node) => res.context("repl exited with error"),
        }
    } else {
        orchestrator
            .run()
            .await
            .context("orchestrator exited with error")
    }
}

pub async fn run_status(config_path: &Path) -> anyhow::Result<()> {
    let config = bootstrap(config_path).await?;
    let ctx = NodeContext::new(config);
    print_status(&ctx);
    Ok(())
}

fn print_status(ctx: &NodeContext) {
    let info = ctx.node_info();
    let health = ctx.health();
    info!(
        node_id = %info.id,
        name = %info.name,
        listen = %info.listen_addr,
        api_port = info.api_port,
        discovery = %ctx.config().discovery_addr(),
        state = ?health.state,
        ready = health.ready,
        uptime_secs = health.uptime_secs,
        "node status"
    );
    println!("node_id:       {}", info.id);
    println!("name:          {}", info.name);
    println!("listen:        {}", info.listen_addr);
    println!("api:           {}", ctx.config().api_addr());
    println!("discovery:     {}", ctx.config().discovery_addr());
    println!("state:         {:?}", health.state);
    println!("ready:         {}", health.ready);
}
