//! HTTP control-plane API for Zenith nodes.

#![deny(missing_debug_implementations)]

pub mod auth;
mod config;
mod error;
mod handlers;
pub mod rate_limit;
mod server;
mod state;
mod tls_listener;

pub use auth::{generate_token, validate_token, Claims};
pub use config::ApiConfig;
pub use rate_limit::{RateLimitConfig, RateLimiter};
pub use server::ApiServer;
pub use state::{ApiState, PipelineExecutor, ShutdownHook};
