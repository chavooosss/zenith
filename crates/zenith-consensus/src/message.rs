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

    /// Candidate → node'lar: ÖN-oy (PreVote, Raft §9.6). Gerçek seçimden önce
    /// "quorum'a ulaşabilir miyim?" yoklaması. `next_term` hipotetiktir —
    /// alıcı bu mesajdan ötürü term'ini DEĞİŞTİRMEZ, oy KAYDETMEZ. Böylece
    /// quorum'a ulaşamayan aday (örn. ölü peer) term'i şişirmez.
    PreVote {
        next_term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },

    /// Node → Candidate: ön-oy yanıtı (persist edilmez).
    PreVoteReply {
        term: u64,
        vote_granted: bool,
        voter_id: NodeId,
    },

    /// Leader → çok geride kalmış Follower: durum fotoğrafı gönder.
    ///
    /// Follower'ın ihtiyaç duyduğu entry'ler compaction ile silindiğinde
    /// AppendEntries ile yetişmesi imkânsızdır — lider artık o entry'lere
    /// sahip değildir. Bu durumda tek tek entry yerine durumun tamamı
    /// gönderilir (Raft §7).
    ///
    /// Fotoğraf `SNAPSHOT_CHUNK_BYTES`lık parçalar hâlinde aktarılır
    /// (Raft §7). Follower parçaları `offset` sırasına göre biriktirir ve
    /// yalnızca `done` geldiğinde uygular; yarım kalan bir aktarım durumu
    /// bozmaz.
    InstallSnapshot {
        term: u64,
        leader_id: NodeId,
        /// Fotoğrafın kapsadığı son log index'i.
        last_included_index: u64,
        /// O index'teki entry'nin term'i.
        last_included_term: u64,
        /// Bu parçanın fotoğraf içindeki başlangıç konumu.
        offset: u64,
        /// Durum makinesinin serileştirilmiş hâlinin bu parçası.
        data: Vec<u8>,
        /// Son parça mı? true ise follower biriktirdiğini uygular.
        done: bool,
    },

    /// Follower → Leader: parça alındı (ve son parçaysa uygulandı).
    InstallSnapshotReply {
        term: u64,
        follower_id: NodeId,
        /// Follower'ın artık sahip olduğu son index (fotoğraf sınırı).
        last_included_index: u64,
        /// Follower'ın bu fotoğraftan şu ana kadar biriktirdiği bayt sayısı.
        /// Lider bir sonraki parçayı buradan gönderir.
        bytes_received: u64,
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
            | Self::AppendEntriesReply { term, .. }
            | Self::PreVoteReply { term, .. }
            | Self::InstallSnapshot { term, .. }
            | Self::InstallSnapshotReply { term, .. } => *term,
            Self::PreVote { next_term, .. } => *next_term,
        }
    }

    /// PreVote/PreVoteReply mi? Bu mesajlar term step-down tetiklemez —
    /// hipotetik term taşırlar, alıcının state'ini değiştirmemeli.
    #[must_use]
    pub fn is_pre_vote(&self) -> bool {
        matches!(self, Self::PreVote { .. } | Self::PreVoteReply { .. })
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
