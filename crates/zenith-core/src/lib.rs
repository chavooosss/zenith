//! Core types, errors, and events for the Zenith distributed system.
//!
//! This crate is the foundation layer: it defines shared identifiers, error
//! taxonomy, and a typed event bus used by all other Zenith crates.

#![deny(missing_debug_implementations)]

pub mod capability;
mod errors;
mod events;
pub mod task;
mod types;

pub use capability::{
    Arch, CapabilityFlags, CapabilityRequirement, NodeCapability, NodeLoad, OsKind,
};
pub use errors::{NetworkError, Result, SecurityError, StorageError, SystemError, ZenithError};
pub use events::{
    default_event_channel, event_channel, now_epoch_millis, EventBus, EventReceiver, EventSender,
    EventSubscriber, IntoZenithEvent, NodeEvent, StorageEvent, TaskEvent, ZenithEvent,
    DEFAULT_EVENT_CHANNEL_CAPACITY,
};
pub use task::{Task, TaskId, TaskPriority, TaskResult, TaskStatus};
pub use types::{
    ByteSize, ChunkKey, ChunkMetadata, EpochMillis, HealthStatus, NodeId, NodeInfo, NodeName,
    NodeState, PeerAddress, Port, ProtocolVersion, ResourceLimits, SequenceNumber,
};
