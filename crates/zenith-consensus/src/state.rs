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
    ///
    /// `voters`: SADECE oy hakkı olan follower'lar. Learner'lar (replikasyon
    /// alan ama oy kullanmayan node'lar) buraya dahil EDİLMEMELİDİR — aksi
    /// hâlde quorum learner onaylarıyla şişer ve gerçek çoğunluk olmadan
    /// commit yapılır (Raft güvenlik ihlali).
    #[must_use]
    pub fn quorum_commit_index(&self, voters: &[NodeId]) -> u64 {
        // Leader kendisi zaten onaylamış sayılır → follower quorum = cluster/2.
        let cluster_size = voters.len() + 1;
        let quorum_needed = cluster_size / 2;

        let mut counts: Vec<u64> = voters
            .iter()
            .map(|v| self.match_index.get(v).copied().unwrap_or(0))
            .collect();
        counts.sort_unstable();
        counts.reverse();

        // En az `quorum_needed` voter'ın onayladığı en yüksek index.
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
        let voters = [p1, p2];
        let mut ls = LeaderState::new(&voters, 0);

        // Cluster = 3 (leader + 2 voter).
        // quorum_needed = 3/2 = 1 follower yeterli (leader dahil quorum = 2).
        ls.update_success(p1, 3);
        // 1 follower onayladı — quorum sağlandı.
        assert_eq!(ls.quorum_commit_index(&voters), 3);

        ls.update_success(p2, 2);
        // İki follower onayladı — en az 1 tanesinin onayladığı = 3.
        assert_eq!(ls.quorum_commit_index(&voters), 3);
    }

    #[test]
    fn quorum_not_reached_with_no_followers() {
        let p1 = NodeId::new();
        let p2 = NodeId::new();
        let voters = [p1, p2];
        let ls = LeaderState::new(&voters, 5);
        // Hiçbir follower onaylamadı.
        assert_eq!(ls.quorum_commit_index(&voters), 0);
    }

    #[test]
    fn learner_acks_do_not_count_toward_quorum() {
        // Regresyon: learner'lar quorum'a sayılırsa, gerçek çoğunluk olmadan
        // commit yapılır. 3 voter'lık cluster'da tek voter + 5 learner onayı
        // commit ÜRETMEMELİ.
        let v1 = NodeId::new();
        let v2 = NodeId::new();
        let voters = [v1, v2];
        let learners: Vec<NodeId> = (0..5).map(|_| NodeId::new()).collect();

        let mut all = voters.to_vec();
        all.extend_from_slice(&learners);
        let mut ls = LeaderState::new(&all, 0);

        // Tüm learner'lar onayladı, hiçbir voter onaylamadı.
        for l in &learners {
            ls.update_success(*l, 9);
        }
        assert_eq!(
            ls.quorum_commit_index(&voters),
            0,
            "learner onayları quorum sağlamamalı"
        );

        // Bir voter onaylayınca (3'lük cluster'da 1 follower yeter) commit olur.
        ls.update_success(v1, 4);
        assert_eq!(ls.quorum_commit_index(&voters), 4);
    }

    #[test]
    fn role_display() {
        assert_eq!(Role::Follower.to_string(), "follower");
        assert_eq!(Role::Candidate.to_string(), "candidate");
        assert_eq!(Role::Leader.to_string(), "leader");
    }
}
