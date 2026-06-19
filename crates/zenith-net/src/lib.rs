//! Networking: framed TCP transport and UDP peer discovery.

#![deny(missing_debug_implementations)]

pub mod connection_pool;
pub mod peer_conn;
mod discovery;
pub mod frame;
pub mod nat_traversal;

pub use connection_pool::{ConnectionGuard, ConnectionPool, PoolStats};
pub use nat_traversal::{
    detect_nat_type, HolePuncher, NatType, PunchResult, RendezvousMessage, RendezvousServer,
    StunMessage, StunProbe,
};
mod message;
mod peer_registry;
mod service;
mod transport;

pub use discovery::{run_discovery, DiscoveryConfig};
pub use frame::{read_frame, write_frame, MAX_FRAME_PAYLOAD};
pub use message::{
    is_version_supported, AntiEntropyTask, DiscoveryAnnounce, WireMessage, FRAME_MAGIC,
    MAX_WIRE_VERSION, MIN_WIRE_VERSION, WIRE_VERSION,
};
pub use peer_registry::{PeerEntry, PeerRegistry};
pub use service::{NetworkConfig, NetworkHandle, NetworkService, DEFAULT_ANNOUNCE_INTERVAL};
pub use peer_conn::PeerConnManager;
pub use transport::{
    connect_handshake, ping, push_chunk, send_wire_message, serve, DefaultMessageHandler,
    MessageHandler, WireTransport,
};
