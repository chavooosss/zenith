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
    /// Peer'lara duyurulacak IP adresi.
    ///
    /// Docker/NAT gibi ortamlarda `bind_addr = "0.0.0.0"` tüm
    /// interface'leri dinler ama peer'lara bu adres söylenemez — kimse
    /// `0.0.0.0`'a route gönderemez. `advertise_addr` bu durumu çözer:
    /// node dinlemeye devam eder ama peer discovery'de gerçek IP'sini
    /// (örn. `172.20.0.10`) duyurur.
    ///
    /// Ayarlanmazsa `bind_addr` kullanılır (localhost/tek-node senaryoları
    /// için uygundur).
    ///
    /// `ZENITH_ADVERTISE_ADDR` env değişkeni config'i override eder.
    #[serde(default)]
    pub advertise_addr: Option<IpAddr>,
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
    /// Kalıcı veri kök dizini (chunk'lar, raft state, kv, dosya metadata).
    /// Ayarlanmazsa `data` (çalışma dizinine göreli). Docker'da `/data`.
    /// Önceden bu yollar koda gömülüydü (`/data/...`) ve Docker dışında
    /// dizin bulunamadığı için persistence sessizce devre dışı kalıyordu.
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    /// Node-to-node taşıma protokolü: `"tcp"` (varsayılan) veya `"quic"`.
    /// QUIC, UDP tabanlıdır ve NAT hole punching ile uyumludur; her zaman
    /// şifrelidir (tls.mode=disabled olsa bile self-signed cert kullanılır).
    #[serde(default)]
    pub transport: TransportKind,
    /// NAT traversal: startup'ta STUN ile public adres keşfi (yalnızca QUIC).
    /// Keşfedilen public adres peer'lara advertise edilir. Varsayılan false
    /// (LAN — dış STUN sorgusu gereksiz).
    #[serde(default)]
    pub nat_traversal: bool,
    /// Bu node Raft'ta oy kullanabilir mi? Varsayılan `true`.
    ///
    /// Raft 3-7 üye için tasarlanmıştır — quorum üye sayısıyla büyür ve
    /// seçim/commit gecikmesi artar. 7'den fazla makineli kurulumlarda
    /// yalnızca 3 ya da 5 makinede `true` bırakın; geri kalanında `false`
    /// yapın. `false` olan node'lar learner olur: veriyi ve görevleri alır,
    /// replikasyonla senkron kalır, ama oy kullanmaz ve lider olmaz.
    #[serde(default = "default_raft_voter")]
    pub raft_voter: bool,
    /// DENEY AYARI — alınan her mesaja eklenecek yapay gecikme (ms).
    ///
    /// Varsayılan 0 (kapalı). Ölçek testlerinde makineler tek bilgisayarda
    /// çalıştığında aralarında hiç ağ gecikmesi olmaz; bu ayar "ayrı
    /// makinelerdeymiş gibi" davranmalarını sağlar.
    ///
    /// Gerçek ağ simülasyonu DEĞİLDİR: paket kaybı, dalgalanma ve bant
    /// genişliği sınırı modellenmez. Üretimde 0 bırakın.
    #[serde(default)]
    pub simulated_latency_ms: u64,
    /// `jwt_secret` olmadan dış ağa açılmaya izin ver.
    ///
    /// `jwt_secret` yalnızca API kimlik doğrulaması değil, **grid üyeliğinin
    /// tanımıdır**: keşif anonsları onunla HMAC'lenir ve QUIC mTLS sertifika
    /// kökü ondan türetilir. Secret yoksa bu iki koruma da sessizce devre dışı
    /// kalır — ağa erişen herkes kümeye katılabilir.
    ///
    /// Bu yüzden secret'sız kurulum yalnızca localhost'a bağlanırken serbest.
    /// Dış arayüze (0.0.0.0 gibi) açılmak için ya `jwt_secret` verin ya da
    /// riski bilerek `allow_insecure = true` deyin.
    #[serde(default)]
    pub allow_insecure: bool,
}

const fn default_raft_voter() -> bool {
    true
}

/// Node-to-node taşıma protokolü seçimi.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TransportKind {
    #[default]
    Tcp,
    Quic,
}

fn default_data_dir() -> PathBuf {
    PathBuf::from("data")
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
    /// Peer'lara duyurulacak IP. `None` ise `bind_addr` kullanılır.
    pub advertise_addr: Option<IpAddr>,
    pub protocol_version: ProtocolVersion,
    pub tls: TlsConfig,
    pub drain_timeout_ms: u64,
    /// JWT secret. `None` = auth devre dışı.
    pub jwt_secret: Option<String>,
    /// Seed peer adresleri (host:port).
    pub seed_peers: Vec<SocketAddr>,
    /// Kalıcı veri kök dizini.
    pub data_dir: PathBuf,
    /// Node-to-node taşıma protokolü.
    pub transport: TransportKind,
    /// NAT traversal (STUN public adres keşfi) açık mı.
    pub nat_traversal: bool,
    /// Bu node Raft'ta oy kullanabilir mi (`false` = learner).
    pub raft_voter: bool,
    /// Deney ayarı: alınan mesajlara eklenecek yapay gecikme (ms). 0 = kapalı.
    pub simulated_latency_ms: u64,
    /// `jwt_secret` olmadan dış ağa açılmaya izin ver (bkz. dosya biçimi).
    pub allow_insecure: bool,
}

impl NodeConfig {
    /// Chunk storage kök dizini (`<data_dir>/storage`).
    #[must_use]
    pub fn storage_dir(&self) -> PathBuf {
        self.data_dir.join("storage")
    }

    /// Raft state dizini (`<data_dir>/raft-state`).
    #[must_use]
    pub fn raft_dir(&self) -> PathBuf {
        self.data_dir.join("raft-state")
    }

    /// KV store veritabanı yolu (`<data_dir>/kv.db`).
    #[must_use]
    pub fn kv_db_path(&self) -> PathBuf {
        self.data_dir.join("kv.db")
    }

    /// Dosya metadata veritabanı yolu (`<data_dir>/files.db`).
    #[must_use]
    pub fn files_db_path(&self) -> PathBuf {
        self.data_dir.join("files.db")
    }
}

impl NodeConfig {
    /// Sunucunun dinleyeceği adres (her zaman bind_addr kullanır).
    /// Sadece tokio::TcpListener::bind() için kullanılmalı.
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

    /// Peer'lara duyurulacak iletişim IP'si.
    ///
    /// Öncelik sırası:
    /// 1. `ZENITH_ADVERTISE_ADDR` ortam değişkeni
    /// 2. Config dosyasındaki `advertise_addr`
    /// 3. `bind_addr` (fallback — genellikle 0.0.0.0, Docker'da yanlış!)
    #[must_use]
    pub fn advertise_ip(&self) -> IpAddr {
        // 1. Env override
        if let Ok(val) = std::env::var("ZENITH_ADVERTISE_ADDR") {
            if let Ok(ip) = val.trim().parse::<IpAddr>() {
                return ip;
            }
        }
        // 2. Config'den
        if let Some(ip) = self.advertise_addr {
            return ip;
        }
        // 3. Fallback
        self.bind_addr
    }

    /// Peer'lara duyurulacak tam comm adresi (IP:port).
    #[must_use]
    pub fn advertise_comm_addr(&self) -> SocketAddr {
        SocketAddr::new(self.advertise_ip(), self.comm_port)
    }

    /// NodeInfo oluşturur. `listen_addr` alanı aslında peer'ların
    /// *bağlanacağı* adrestir — bu yüzden advertise_comm_addr() kullanılır.
    #[must_use]
    pub fn to_node_info(&self) -> NodeInfo {
        NodeInfo {
            id: self.node_id,
            name: self.node_name.clone(),
            listen_addr: self.advertise_comm_addr(),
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
            advertise_addr: file.advertise_addr,
            protocol_version: file.protocol_version,
            tls: file.tls,
            drain_timeout_ms: file.drain_timeout_ms,
            jwt_secret: file.jwt_secret,
            seed_peers,
            data_dir: file.data_dir,
            transport: file.transport,
            nat_traversal: file.nat_traversal,
            raft_voter: file.raft_voter,
            simulated_latency_ms: file.simulated_latency_ms,
            allow_insecure: file.allow_insecure,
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

    // --- advertise_addr testleri ---

    #[test]
    fn advertise_defaults_to_bind_addr_when_not_set() {
        // advertise_addr ayarlanmazsa bind_addr kullanılmalı
        let cfg = parse_config_str(base_toml()).expect("parse failed");
        assert_eq!(cfg.advertise_addr, None);
        // advertise_ip() bind_addr ile aynı olmalı
        assert_eq!(cfg.advertise_ip(), cfg.bind_addr);
    }

    #[test]
    fn advertise_addr_is_parsed_from_toml() {
        let toml = r#"
        node_name = "test-node"
        api_port = 8080
        comm_port = 7000
        discovery_port = 5005
        bind_addr = "0.0.0.0"
        advertise_addr = "172.20.0.10"

        [tls]
        mode = "disabled"
        "#;
        let cfg = parse_config_str(toml).expect("parse failed");
        let expected: IpAddr = "172.20.0.10".parse().unwrap();
        assert_eq!(cfg.advertise_addr, Some(expected));
        assert_eq!(cfg.advertise_ip(), expected);
    }

    #[test]
    fn advertise_comm_addr_uses_advertise_ip_with_comm_port() {
        let toml = r#"
        node_name = "test-node"
        api_port = 8080
        comm_port = 7000
        discovery_port = 5005
        bind_addr = "0.0.0.0"
        advertise_addr = "172.20.0.10"

        [tls]
        mode = "disabled"
        "#;
        let cfg = parse_config_str(toml).expect("parse failed");
        let addr = cfg.advertise_comm_addr();
        assert_eq!(addr.port(), 7000);
        assert_eq!(addr.ip().to_string(), "172.20.0.10");
    }

    #[test]
    fn to_node_info_uses_advertise_comm_addr() {
        // Docker senaryosu: bind 0.0.0.0 ama peer'lara 172.20.0.10 söyle
        let toml = r#"
        node_name = "docker-node"
        api_port = 8080
        comm_port = 7000
        discovery_port = 5005
        bind_addr = "0.0.0.0"
        advertise_addr = "172.20.0.10"

        [tls]
        mode = "disabled"
        "#;
        let cfg = parse_config_str(toml).expect("parse failed");
        let info = cfg.to_node_info();
        assert_eq!(info.listen_addr.ip().to_string(), "172.20.0.10");
        assert_eq!(info.listen_addr.port(), 7000);
        // 0.0.0.0 asla peer'lara söylenmemeli
        assert_ne!(info.listen_addr.ip().to_string(), "0.0.0.0");
    }
}
