//! TLS and security primitives for Zenith nodes.

#![deny(missing_debug_implementations)]

mod config;
mod context;
pub mod grid_key;
mod identity;
mod tls;
mod traits;

pub use config::{TlsConfig, TlsMode};
pub use context::{try_build, SecurityContext};
pub use grid_key::{GridKey, GridKeyError, GridKeyStore, KeyDistributor};
pub use identity::{load_certs, load_private_key};
pub use tls::{build_client_config, build_server_config, install_crypto_provider, server_name};
pub use traits::{RustlsAcceptor, RustlsConnector, SecureAcceptor, SecureConnector};
