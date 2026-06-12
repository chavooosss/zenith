//! Consensus layer error types.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConsensusError {
    #[error("not a leader: current role is {role}")]
    NotLeader { role: String },

    #[error("election timed out")]
    ElectionTimeout,

    #[error("log index {index} out of range")]
    LogIndexOutOfRange { index: u64 },

    #[error("term mismatch: expected {expected}, got {got}")]
    TermMismatch { expected: u64, got: u64 },

    #[error("quorum not reached: {votes}/{needed}")]
    QuorumNotReached { votes: usize, needed: usize },

    #[error("peer {peer_id} unreachable")]
    PeerUnreachable { peer_id: String },

    #[error("consensus channel closed")]
    ChannelClosed,

    #[error("storage error: {0}")]
    Storage(String),

    #[error("internal consensus error: {0}")]
    Internal(String),
}

pub type Result<T> = std::result::Result<T, ConsensusError>;
