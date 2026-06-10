use anyhow::Context as _;
use clap::Parser;
use zenith_node::cli::Cli;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    Cli::parse().run().await.context("zenith-node failed")
}
