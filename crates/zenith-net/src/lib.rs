//! Networking: framed TCP transport and UDP peer discovery.

#![deny(missing_debug_implementations)]

pub mod connection_pool;
mod discovery;
pub mod frame;
pub mod nat_traversal;
pub mod peer_conn;
pub mod quic;
pub mod stun;

pub use connection_pool::{ConnectionGuard, ConnectionPool, PoolStats};
pub use discovery::{run_discovery, DiscoveryConfig};
pub use frame::{
    read_frame, reset_wire_counters, set_simulated_latency_ms, simulated_latency_ms, wire_counters,
    write_frame, WireCounters, MAX_FRAME_PAYLOAD,
};
pub use message::{
    is_version_supported, local_capability, set_local_capability, AntiEntropyTask,
    DiscoveryAnnounce, WireMessage, FRAME_MAGIC, MAX_WIRE_VERSION, MIN_WIRE_VERSION, WIRE_VERSION,
};
pub use nat_traversal::{
    detect_nat_type, HolePuncher, NatType, PunchResult, RendezvousMessage, RendezvousServer,
    StunMessage, StunProbe,
};
pub use peer_conn::PeerConnManager;
pub use peer_registry::{PeerEntry, PeerRegistry};
pub use quic::{
    connect_quic, make_client_endpoint, make_server_endpoint, make_server_endpoint_with_stun,
    serve_quic,
};
pub use service::{NetworkConfig, NetworkHandle, NetworkService, DEFAULT_ANNOUNCE_INTERVAL};
pub use stun::{discover_first, discover_on_socket, DEFAULT_STUN_SERVERS};
pub use transport::{
    connect_and_get_info, connect_handshake, ping, push_chunk, send_wire_message, serve,
    DefaultMessageHandler, MessageHandler, WireTransport,
};

mod message;
mod peer_registry;
mod service;
mod transport;
