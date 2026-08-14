//! TLS and security primitives for Zenith nodes.

#![deny(missing_debug_implementations)]

mod config;
mod context;
pub mod discovery_auth;
pub mod grid_ca;
pub mod grid_key;
mod identity;
mod tls;
mod traits;

pub use config::{TlsConfig, TlsMode};
pub use context::{try_build, SecurityContext};
pub use discovery_auth::{discovery_tag, verify_discovery_tag};
pub use grid_ca::GridCa;
pub use grid_key::{GridKey, GridKeyError, GridKeyStore, KeyDistributor};
pub use identity::{load_certs, load_private_key};
pub use tls::{
    api_san_names, build_api_client_config, build_api_server_config, build_client_config,
    build_quic_client_config, build_quic_server_config, build_server_config,
    install_crypto_provider, server_name, QUIC_ALPN,
};
pub use traits::{RustlsAcceptor, RustlsConnector, SecureAcceptor, SecureConnector};
