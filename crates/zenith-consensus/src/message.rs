//! Raft RPC message types.

use serde::{Deserialize, Serialize};
use zenith_core::NodeId;

use crate::log::LogEntry;

/// Raft node'lar arasında gönderilen mesajlar.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RaftMessage {
    /// Candidate → tüm node'lar: oy iste.
    RequestVote {
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },

    /// Node → Candidate: oy yanıtı.
    RequestVoteReply {
        term: u64,
        vote_granted: bool,
        voter_id: NodeId,
    },

    /// Leader → Follower'lar: log kopyala veya heartbeat.
    AppendEntries {
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<LogEntry>,
        leader_commit: u64,
    },

    /// Follower → Leader: AppendEntries yanıtı.
    AppendEntriesReply {
        term: u64,
        success: bool,
        follower_id: NodeId,
        /// Follower'ın son log index'i (optimizasyon için).
        match_index: u64,
    },
}

impl RaftMessage {
    /// Mesajın term değerini döner.
    #[must_use]
    pub fn term(&self) -> u64 {
        match self {
            Self::RequestVote { term, .. }
            | Self::RequestVoteReply { term, .. }
            | Self::AppendEntries { term, .. }
            | Self::AppendEntriesReply { term, .. } => *term,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zenith_core::NodeId;

    #[test]
    fn request_vote_term() {
        let msg = RaftMessage::RequestVote {
            term: 5,
            candidate_id: NodeId::new(),
            last_log_index: 0,
            last_log_term: 0,
        };
        assert_eq!(msg.term(), 5);
    }

    #[test]
    fn append_entries_term() {
        let msg = RaftMessage::AppendEntries {
            term: 3,
            leader_id: NodeId::new(),
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit: 0,
        };
        assert_eq!(msg.term(), 3);
    }

    #[test]
    fn message_serializes_and_deserializes() {
        let node_id = NodeId::new();
        let msg = RaftMessage::RequestVote {
            term: 1,
            candidate_id: node_id,
            last_log_index: 2,
            last_log_term: 1,
        };
        let json = serde_json::to_string(&msg).unwrap();
        let decoded: RaftMessage = serde_json::from_str(&json).unwrap();
        assert_eq!(msg, decoded);
    }
}
