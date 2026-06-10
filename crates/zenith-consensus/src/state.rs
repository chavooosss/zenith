//! Raft node role ve volatile/persistent state.

use std::collections::HashMap;

use zenith_core::NodeId;

/// Raft node'un şu anki rolü.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

impl std::fmt::Display for Role {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Follower => write!(f, "follower"),
            Self::Candidate => write!(f, "candidate"),
            Self::Leader => write!(f, "leader"),
        }
    }
}

/// Kalıcı Raft state (disk'e yazılmalı — şimdilik in-memory).
#[derive(Debug, Default)]
pub struct PersistentState {
    /// Görülen en yüksek term.
    pub current_term: u64,
    /// Bu term'de oy verilen candidate (varsa).
    pub voted_for: Option<NodeId>,
}

/// Leader'ın follower'lar için tuttuğu index bilgisi.
#[derive(Debug, Default)]
pub struct LeaderState {
    /// Her follower için gönderilecek sonraki index.
    pub next_index: HashMap<NodeId, u64>,
    /// Her follower için eşleşen en yüksek index.
    pub match_index: HashMap<NodeId, u64>,
}

impl LeaderState {
    /// Yeni bir leader state başlatır (last_log_index + 1 ile).
    #[must_use]
    pub fn new(peers: &[NodeId], last_log_index: u64) -> Self {
        let mut next_index = HashMap::new();
        let mut match_index = HashMap::new();
        for &peer in peers {
            next_index.insert(peer, last_log_index + 1);
            match_index.insert(peer, 0);
        }
        Self {
            next_index,
            match_index,
        }
    }

    /// Follower başarıyla güncellendi — index'leri ilerlet.
    pub fn update_success(&mut self, peer: NodeId, match_idx: u64) {
        self.match_index.insert(peer, match_idx);
        self.next_index.insert(peer, match_idx + 1);
    }

    /// Follower geride kaldı — next_index'i geri al.
    pub fn update_failure(&mut self, peer: NodeId) {
        let next = self.next_index.entry(peer).or_insert(1);
        if *next > 1 {
            *next -= 1;
        }
    }

    /// Quorum'un onayladığı en yüksek index'i hesaplar.
    /// Leader'ın kendi log index'i `leader_index` olarak verilir.
    #[must_use]
    pub fn quorum_commit_index(&self, cluster_size: usize) -> u64 {
        // match_index sadece follower'ları içerir.
        // Quorum için gerekli onay sayısı: çoğunluk (leader dahil).
        let quorum_needed = cluster_size / 2;

        // Her olası index değeri için kaç node onayladı?
        // Follower'ların match_index'leri + leader'ın (her zaman en yüksek) sayılır.
        let mut counts: Vec<u64> = self.match_index.values().copied().collect();
        counts.sort_unstable();
        counts.reverse();

        // En az `quorum_needed` follower'ın onayladığı en yüksek index.
        // (Leader zaten onaylamış sayılır, bu yüzden follower quorum = cluster/2)
        counts
            .get(quorum_needed.saturating_sub(1))
            .copied()
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zenith_core::NodeId;

    #[test]
    fn leader_state_initializes_next_index() {
        let peers = vec![NodeId::new(), NodeId::new()];
        let ls = LeaderState::new(&peers, 5);
        for peer in &peers {
            assert_eq!(ls.next_index[peer], 6);
            assert_eq!(ls.match_index[peer], 0);
        }
    }

    #[test]
    fn update_success_advances_indexes() {
        let peer = NodeId::new();
        let mut ls = LeaderState::new(&[peer], 0);
        ls.update_success(peer, 3);
        assert_eq!(ls.match_index[&peer], 3);
        assert_eq!(ls.next_index[&peer], 4);
    }

    #[test]
    fn update_failure_decrements_next_index() {
        let peer = NodeId::new();
        let mut ls = LeaderState::new(&[peer], 5);
        ls.update_failure(peer);
        assert_eq!(ls.next_index[&peer], 5);
        ls.update_failure(peer);
        assert_eq!(ls.next_index[&peer], 4);
    }

    #[test]
    fn next_index_never_goes_below_one() {
        let peer = NodeId::new();
        let mut ls = LeaderState::new(&[peer], 0);
        ls.update_failure(peer);
        ls.update_failure(peer);
        assert_eq!(ls.next_index[&peer], 1);
    }

    #[test]
    fn quorum_commit_index_requires_majority() {
        let p1 = NodeId::new();
        let p2 = NodeId::new();
        let mut ls = LeaderState::new(&[p1, p2], 0);

        // Cluster = 3 (leader + 2 peer).
        // quorum_needed = 3/2 = 1 follower yeterli (leader dahil quorum = 2).
        ls.update_success(p1, 3);
        // 1 follower onayladı — quorum sağlandı.
        assert_eq!(ls.quorum_commit_index(3), 3);

        ls.update_success(p2, 2);
        // İki follower onayladı — en az 1 tanesinin onayladığı = 3.
        assert_eq!(ls.quorum_commit_index(3), 3);
    }

    #[test]
    fn quorum_not_reached_with_no_followers() {
        let p1 = NodeId::new();
        let p2 = NodeId::new();
        let ls = LeaderState::new(&[p1, p2], 5);
        // Hiçbir follower onaylamadı.
        assert_eq!(ls.quorum_commit_index(3), 0);
    }

    #[test]
    fn role_display() {
        assert_eq!(Role::Follower.to_string(), "follower");
        assert_eq!(Role::Candidate.to_string(), "candidate");
        assert_eq!(Role::Leader.to_string(), "leader");
    }
}
