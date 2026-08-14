//! Raft consensus implementation for the Zenith distributed system.

pub mod errors;
pub mod log;
pub mod message;
pub mod node;
pub mod state;
pub mod storage;
pub mod timer;

pub use errors::{ConsensusError, Result};
pub use log::{LogEntry, RaftLog};
pub use message::RaftMessage;
pub use node::{
    ConsensusEvent, RaftCommand, RaftHandle, RaftNode, SnapshotSink, SnapshotSource, StateSnapshot,
};
pub use state::Role;
pub use storage::{FileRaftStorage, HardState, MemoryStorage, RaftStorage, SnapshotMeta};
pub use timer::{
    ElectionTimer, BOOTSTRAP_GRACE_MS, ELECTION_TIMEOUT_MAX_MS, ELECTION_TIMEOUT_MIN_MS,
    HEARTBEAT_INTERVAL_MS, MAX_APPEND_BYTES, MAX_ENTRIES_PER_APPEND, MAX_SNAPSHOT_BYTES,
};
