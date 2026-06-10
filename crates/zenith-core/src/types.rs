//! Shared domain types used across the Zenith distributed system.

use std::fmt;
use std::net::SocketAddr;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Unique identifier for a node in the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct NodeId(pub Uuid);

impl NodeId {
    /// Creates a new random node identifier.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// Returns the underlying UUID.
    #[must_use]
    pub const fn as_uuid(&self) -> &Uuid {
        &self.0
    }
}

impl Default for NodeId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for NodeId {
    type Err = uuid::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(Uuid::parse_str(s)?))
    }
}

impl From<Uuid> for NodeId {
    fn from(value: Uuid) -> Self {
        Self(value)
    }
}

/// Content-addressed key for a stored chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ChunkKey(pub Uuid);

impl ChunkKey {
    /// Creates a new random chunk key.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// Returns the underlying UUID.
    #[must_use]
    pub const fn as_uuid(&self) -> &Uuid {
        &self.0
    }
}

impl Default for ChunkKey {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for ChunkKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for ChunkKey {
    type Err = uuid::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(Uuid::parse_str(s)?))
    }
}

impl From<Uuid> for ChunkKey {
    fn from(value: Uuid) -> Self {
        Self(value)
    }
}

/// Wall-clock timestamp in milliseconds since the Unix epoch.
pub type EpochMillis = u64;

/// Network port number.
pub type Port = u16;

/// Size in bytes.
pub type ByteSize = u64;

/// Monotonic sequence number for ordering messages or chunks.
pub type SequenceNumber = u64;

/// Protocol or API version negotiated between peers.
pub type ProtocolVersion = u32;

/// Human-readable node name (configuration / display).
pub type NodeName = String;

/// Static metadata describing a node in the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeInfo {
    pub id: NodeId,
    pub name: NodeName,
    pub listen_addr: SocketAddr,
    pub api_port: Port,
    pub protocol_version: ProtocolVersion,
}

/// Endpoint used to reach a peer node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerAddress {
    pub node_id: NodeId,
    pub addr: SocketAddr,
}

/// Metadata for a single stored chunk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkMetadata {
    pub key: ChunkKey,
    pub size: ByteSize,
    pub sequence: SequenceNumber,
    pub created_at: EpochMillis,
    pub replica_count: u32,
}

/// Snapshot of a node's operational state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeState {
    Initializing,
    Running,
    Draining,
    Stopped,
}

/// Lightweight health summary for observability.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HealthStatus {
    pub node_id: NodeId,
    pub state: NodeState,
    pub uptime_secs: u64,
    pub ready: bool,
}

/// Resource limits advertised by a node.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResourceLimits {
    pub max_concurrent_tasks: u32,
    pub max_chunk_bytes: ByteSize,
    pub max_open_connections: u32,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            max_concurrent_tasks: 64,
            max_chunk_bytes: 8 * 1024 * 1024,
            max_open_connections: 256,
        }
    }
}
