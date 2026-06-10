//! Node configuration loading from TOML.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use serde::Deserialize;
use tokio::fs;
use zenith_core::{NodeId, NodeInfo, NodeName, Port, ProtocolVersion, Result, ZenithError};
use zenith_security::TlsConfig;

/// On-disk node configuration (`config/node.toml`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct NodeConfigFile {
    pub node_name: NodeName,
    pub api_port: Port,
    pub comm_port: Port,
    pub discovery_port: Port,
    #[serde(default)]
    pub node_id: Option<NodeId>,
    #[serde(default = "default_bind_addr")]
    pub bind_addr: IpAddr,
    #[serde(default = "default_protocol_version")]
    pub protocol_version: ProtocolVersion,
    #[serde(default)]
    pub tls: TlsConfig,
    #[serde(default = "default_drain_timeout_ms")]
    pub drain_timeout_ms: u64,
    /// JWT imzalama secret'ı. Ayarlanmazsa auth devre dışı (dev modu).
    #[serde(default)]
    pub jwt_secret: Option<String>,
    /// Seed peer adresleri — başlangıçta bağlanılacak node'lar.
    /// Docker gibi broadcast'ın çalışmadığı ortamlar için.
    #[serde(default)]
    pub seed_peers: Vec<String>,
}

fn default_bind_addr() -> IpAddr {
    IpAddr::V4(Ipv4Addr::LOCALHOST)
}

const fn default_protocol_version() -> ProtocolVersion {
    1
}

const fn default_drain_timeout_ms() -> u64 {
    500
}

/// Resolved runtime configuration for a Zenith node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeConfig {
    pub node_id: NodeId,
    pub node_name: NodeName,
    pub api_port: Port,
    pub comm_port: Port,
    pub discovery_port: Port,
    pub bind_addr: IpAddr,
    pub protocol_version: ProtocolVersion,
    pub tls: TlsConfig,
    pub drain_timeout_ms: u64,
    /// JWT secret. `None` = auth devre dışı.
    pub jwt_secret: Option<String>,
    /// Seed peer adresleri (host:port).
    pub seed_peers: Vec<SocketAddr>,
}

impl NodeConfig {
    #[must_use]
    pub fn listen_addr(&self) -> SocketAddr {
        SocketAddr::new(self.bind_addr, self.comm_port)
    }

    #[must_use]
    pub fn discovery_addr(&self) -> SocketAddr {
        SocketAddr::new(self.bind_addr, self.discovery_port)
    }

    #[must_use]
    pub fn api_addr(&self) -> SocketAddr {
        SocketAddr::new(self.bind_addr, self.api_port)
    }

    #[must_use]
    pub fn to_node_info(&self) -> NodeInfo {
        NodeInfo {
            id: self.node_id,
            name: self.node_name.clone(),
            listen_addr: self.listen_addr(),
            api_port: self.api_port,
            protocol_version: self.protocol_version,
        }
    }
}

impl TryFrom<NodeConfigFile> for NodeConfig {
    type Error = ZenithError;

    fn try_from(file: NodeConfigFile) -> Result<Self> {
        let node_id = file.node_id.unwrap_or_default();
        let seed_peers: Vec<SocketAddr> = file
            .seed_peers
            .iter()
            .filter_map(|s| s.parse().ok())
            .collect();
        Ok(Self {
            node_id,
            node_name: file.node_name,
            api_port: file.api_port,
            comm_port: file.comm_port,
            discovery_port: file.discovery_port,
            bind_addr: file.bind_addr,
            protocol_version: file.protocol_version,
            tls: file.tls,
            drain_timeout_ms: file.drain_timeout_ms,
            jwt_secret: file.jwt_secret,
            seed_peers,
        })
    }
}

/// Loads and resolves node configuration from a TOML file (async).
pub async fn load_config(path: impl AsRef<Path>) -> Result<NodeConfig> {
    let path = path.as_ref();
    let raw = fs::read_to_string(path)
        .await
        .map_err(|e| ZenithError::Config(format!("failed to read {}: {e}", path.display())))?;
    parse_config_str(&raw)
}

/// Loads node configuration from a TOML file (blocking).
pub fn load_config_blocking(path: impl AsRef<Path>) -> Result<NodeConfig> {
    let path = path.as_ref();
    let raw = std::fs::read_to_string(path)
        .map_err(|e| ZenithError::Config(format!("failed to read {}: {e}", path.display())))?;
    parse_config_str(&raw)
}

/// Parses node configuration from a TOML string.
pub fn parse_config_str(raw: &str) -> Result<NodeConfig> {
    let file: NodeConfigFile = toml::from_str(raw)
        .map_err(|e| ZenithError::Config(format!("invalid node config: {e}")))?;
    file.try_into()
}

/// Returns the default config path relative to the current working directory.
#[must_use]
pub fn default_config_path() -> PathBuf {
    PathBuf::from("config/node.toml")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_toml() -> &'static str {
        r#"
        node_name = "test-node"
        api_port = 8080
        comm_port = 7000
        discovery_port = 5005

        [tls]
        mode = "disabled"
        "#
    }

    #[test]
    fn parses_minimal_config() {
        let cfg = parse_config_str(base_toml()).expect("geçerli config parse edilmeli");
        assert_eq!(cfg.node_name, "test-node");
        assert_eq!(cfg.api_port, 8080);
        assert_eq!(cfg.comm_port, 7000);
        assert_eq!(cfg.discovery_port, 5005);
    }

    #[test]
    fn default_drain_timeout_is_applied() {
        let cfg = parse_config_str(base_toml()).expect("parse failed");
        assert_eq!(cfg.drain_timeout_ms, 500, "varsayılan drain 500ms olmalı");
    }

    #[test]
    fn custom_drain_timeout_is_respected() {
        let toml = r#"
        node_name = "test-node"
        api_port = 8080
        comm_port = 7000
        discovery_port = 5005
        drain_timeout_ms = 1234

        [tls]
        mode = "disabled"
        "#;
        let cfg = parse_config_str(toml).expect("parse failed");
        assert_eq!(cfg.drain_timeout_ms, 1234);
    }

    #[test]
    fn invalid_toml_returns_error() {
        let result = parse_config_str("bu geçerli toml değil !@#$");
        assert!(result.is_err(), "bozuk TOML hata vermeli");
    }

    #[test]
    fn listen_addr_combines_bind_and_comm_port() {
        let cfg = parse_config_str(base_toml()).expect("parse failed");
        assert_eq!(cfg.listen_addr().port(), 7000);
    }

    #[test]
    fn api_addr_combines_bind_and_api_port() {
        let cfg = parse_config_str(base_toml()).expect("parse failed");
        assert_eq!(cfg.api_addr().port(), 8080);
    }
}
