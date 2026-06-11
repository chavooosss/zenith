//! HTTP control-plane API for Zenith nodes.

#![deny(missing_debug_implementations)]

pub mod auth;
mod config;
mod error;
mod handlers;
mod server;
mod state;

pub use auth::{generate_token, validate_token, Claims};
pub use config::ApiConfig;
pub use server::ApiServer;
pub use state::{ApiState, PipelineExecutor, ShutdownHook};
