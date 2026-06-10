//! CLI entrypoint and subcommands.

mod commands;
mod repl;

use std::path::PathBuf;

use anyhow::Context as _;
use clap::{Parser, Subcommand};
use commands::{run_start, run_status};

/// Zenith distributed node process.
#[derive(Debug, Parser)]
#[command(name = "zenith-node", version, about = "Zenith cluster node")]
pub struct Cli {
    /// Path to node configuration TOML.
    #[arg(long, global = true, default_value = "config/node.toml")]
    pub config: PathBuf,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Load config and run the node until shutdown.
    Start {
        /// Attach an interactive REPL while the node runs.
        #[arg(long)]
        repl: bool,
    },
    /// Print node configuration and health snapshot without starting services.
    Status,
}

impl Cli {
    pub async fn run(self) -> anyhow::Result<()> {
        match self.command {
            Command::Start { repl } => run_start(&self.config, repl).await.context("start failed"),
            Command::Status => run_status(&self.config).await.context("status failed"),
        }
    }
}
