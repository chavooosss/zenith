//! Raft node — ana consensus döngüsü.

use std::collections::HashSet;
use std::sync::Arc;

use tokio::sync::{mpsc, watch, Mutex};
use tokio::time::{interval, Duration, Instant};
use tracing::{debug, info, warn};
use zenith_core::NodeId;

use crate::errors::{ConsensusError, Result};
use crate::log::{LogEntry, RaftLog};
use crate::message::RaftMessage;
use crate::state::{LeaderState, PersistentState, Role};
use crate::storage::{HardState, MemoryStorage, RaftStorage};
use crate::timer::{ElectionTimer, HEARTBEAT_INTERVAL_MS};

/// Dışarıya bildirilen consensus olayları.
#[derive(Debug, Clone)]
pub enum ConsensusEvent {
    /// Bu node lider oldu.
    BecameLeader { term: u64 },
    /// Bu node liderliği kaybetti.
    LostLeadership { term: u64 },
    /// Bir entry commit edildi.
    EntryCommitted { index: u64, command: Vec<u8> },
    /// Yeni lider seçildi.
    LeaderElected { leader_id: NodeId, term: u64 },
}

/// Raft node'una gönderilen komutlar.
#[derive(Debug)]
pub enum RaftCommand {
    /// Yeni bir komut öner (sadece leader kabul eder).
    Propose {
        command: Vec<u8>,
        response: tokio::sync::oneshot::Sender<Result<u64>>,
    },
    /// Birden fazla komutu tek seferde öner — batch optimizasyonu.
    ProposeBatch {
        commands: Vec<Vec<u8>>,
        response: tokio::sync::oneshot::Sender<Result<u64>>,
    },
    /// Başka bir node'dan gelen RaftMessage.
    Message { from: NodeId, msg: RaftMessage },
    /// Cluster üyeliğini güncelle.
    UpdatePeers { peers: Vec<NodeId> },
}

/// Raft node handle — dışarıdan etkileşim için.
#[derive(Debug, Clone)]
pub struct RaftHandle {
    cmd_tx: mpsc::Sender<RaftCommand>,
    pub events: Arc<Mutex<Vec<ConsensusEvent>>>,
    pub role: Arc<Mutex<Role>>,
    pub current_term: Arc<Mutex<u64>>,
}

impl RaftHandle {
    /// Cluster'a yeni bir komut öner.
    pub async fn propose(&self, command: Vec<u8>) -> Result<u64> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.cmd_tx
            .send(RaftCommand::Propose {
                command,
                response: tx,
            })
            .await
            .map_err(|_| ConsensusError::ChannelClosed)?;
        rx.await.map_err(|_| ConsensusError::ChannelClosed)?
    }

    /// Birden fazla komutu tek seferde öner — batch optimizasyonu.
    /// Tek persist + tek heartbeat round ile N entry işlenir.
    pub async fn propose_batch(&self, commands: Vec<Vec<u8>>) -> Result<u64> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.cmd_tx
            .send(RaftCommand::ProposeBatch {
                commands,
                response: tx,
            })
            .await
            .map_err(|_| ConsensusError::ChannelClosed)?;
        rx.await.map_err(|_| ConsensusError::ChannelClosed)?
    }

    /// Gelen bir RaftMessage'ı işle.
    pub async fn handle_message(&self, from: NodeId, msg: RaftMessage) -> Result<()> {
        self.cmd_tx
            .send(RaftCommand::Message { from, msg })
            .await
            .map_err(|_| ConsensusError::ChannelClosed)
    }

    /// Peer listesini güncelle.
    pub async fn update_peers(&self, peers: Vec<NodeId>) -> Result<()> {
        self.cmd_tx
            .send(RaftCommand::UpdatePeers { peers })
            .await
            .map_err(|_| ConsensusError::ChannelClosed)
    }

    /// Şu anki rolü döner.
    pub async fn role(&self) -> Role {
        self.role.lock().await.clone()
    }

    /// Şu anki term'i döner.
    pub async fn term(&self) -> u64 {
        *self.current_term.lock().await
    }
}

/// Raft consensus node'u.
pub struct RaftNode {
    id: NodeId,
    peers: Vec<NodeId>,
    persistent: PersistentState,
    log: RaftLog,
    role: Role,
    leader_state: Option<LeaderState>,
    votes_received: HashSet<NodeId>,
    /// Bilinen lider.
    current_leader: Option<NodeId>,
    /// Mesaj gönderme kanalı — (hedef, mesaj).
    msg_tx: mpsc::Sender<(NodeId, RaftMessage)>,
    event_tx: mpsc::Sender<ConsensusEvent>,
    shared_role: Arc<Mutex<Role>>,
    shared_term: Arc<Mutex<u64>>,
    /// Persistent storage backend.
    storage: Box<dyn RaftStorage>,
    /// Bootstrap grace deadline — peer listesi boşken bu ana kadar seçim
    /// başlatılmaz. `None` = grace yok (tek-node anında lider olabilir).
    bootstrap_deadline: Option<Instant>,
}

impl std::fmt::Debug for RaftNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftNode")
            .field("id", &self.id)
            .field("role", &self.role)
            .field("term", &self.persistent.current_term)
            .field("storage", &"<dyn RaftStorage>")
            .finish()
    }
}

impl RaftNode {
    /// Yeni bir Raft node başlatır (in-memory storage ile — test/geliştirme).
    /// `msg_tx`: gönderilecek mesajları dışarıya iletir.
    /// `event_tx`: consensus olaylarını bildirir.
    pub fn new(
        id: NodeId,
        peers: Vec<NodeId>,
        msg_tx: mpsc::Sender<(NodeId, RaftMessage)>,
        event_tx: mpsc::Sender<ConsensusEvent>,
    ) -> (Self, RaftHandle, mpsc::Receiver<RaftCommand>) {
        Self::with_storage(id, peers, msg_tx, event_tx, Box::new(MemoryStorage::new()))
    }

    /// Storage backend belirterek Raft node başlatır (production).
    pub fn with_storage(
        id: NodeId,
        peers: Vec<NodeId>,
        msg_tx: mpsc::Sender<(NodeId, RaftMessage)>,
        event_tx: mpsc::Sender<ConsensusEvent>,
        storage: Box<dyn RaftStorage>,
    ) -> (Self, RaftHandle, mpsc::Receiver<RaftCommand>) {
        let (cmd_tx, cmd_rx) = mpsc::channel(128);
        let shared_role = Arc::new(Mutex::new(Role::Follower));
        let shared_term = Arc::new(Mutex::new(0));

        let handle = RaftHandle {
            cmd_tx,
            events: Arc::new(Mutex::new(Vec::new())),
            role: Arc::clone(&shared_role),
            current_term: Arc::clone(&shared_term),
        };

        let node = Self {
            id,
            peers,
            persistent: PersistentState::default(),
            log: RaftLog::new(),
            role: Role::Follower,
            leader_state: None,
            votes_received: HashSet::new(),
            current_leader: None,
            msg_tx,
            event_tx,
            shared_role,
            shared_term,
            storage,
            bootstrap_deadline: None,
        };

        (node, handle, cmd_rx)
    }

    /// Bootstrap grace period ayarlar.
    ///
    /// Dinamik üyelikte (seed/discovery ile peer'lar açılıştan sonra öğrenilir)
    /// her node ilk milisaniyelerde kendini tek-node cluster sanır ve quorum'suz
    /// lider seçer — aynı term'de birden fazla lider doğar (bootstrap split-brain,
    /// ZENITH-CONSENSUS-002). Grace period boyunca peer listesi boşsa seçim
    /// ertelenir; süre dolduğunda hâlâ peer yoksa gerçek tek-node kabul edilir.
    pub fn set_bootstrap_grace(&mut self, grace: Duration) {
        self.bootstrap_deadline = Some(Instant::now() + grace);
    }

    /// Storage'dan hard state ve log'u yükleyerek node'u restore eder.
    /// `run()` çağrısından önce çağrılmalı (node restart senaryosu).
    pub async fn restore_from_storage(&mut self) -> Result<()> {
        let hs = self.storage.load_hard_state().await?;
        self.persistent.current_term = hs.current_term;
        self.persistent.voted_for = hs.voted_for;

        let entries = self.storage.load_log().await?;
        if !entries.is_empty() {
            info!(
                id = %self.id,
                entries = entries.len(),
                last_index = entries.last().map_or(0, |e| e.index),
                "storage'dan log restore edildi"
            );
            self.log.restore(entries);
        }

        *self.shared_term.lock().await = self.persistent.current_term;
        Ok(())
    }

    /// Ana Raft döngüsü.
    pub async fn run(
        mut self,
        mut cmd_rx: mpsc::Receiver<RaftCommand>,
        mut shutdown: watch::Receiver<bool>,
    ) {
        let mut election_timer = ElectionTimer::new();
        let mut heartbeat = interval(Duration::from_millis(HEARTBEAT_INTERVAL_MS));

        info!(id = %self.id, "raft node started as follower");

        loop {
            tokio::select! {
                biased;

                changed = shutdown.changed() => {
                    if changed.is_ok() && *shutdown.borrow() {
                        info!(id = %self.id, "raft node shutting down");
                        break;
                    }
                }

                cmd = cmd_rx.recv() => {
                    match cmd {
                        Some(RaftCommand::Message { from, msg }) => {
                            self.handle_message(from, msg).await;
                            // Sadece network mesajı alındığında timer reset et.
                            election_timer.reset();
                        }
                        Some(RaftCommand::Propose { command, response }) => {
                            let result = self.propose(command).await;
                            let _ = response.send(result);
                        }
                        Some(RaftCommand::ProposeBatch { commands, response }) => {
                            let result = self.propose_batch(commands).await;
                            let _ = response.send(result);
                        }
                        Some(RaftCommand::UpdatePeers { peers }) => {
                            self.peers = peers;
                        }
                        None => break,
                    }
                }

                _ = heartbeat.tick(), if self.role == Role::Leader => {
                    self.send_heartbeats().await;
                }

                _ = election_timer.wait(), if self.role != Role::Leader => {
                    if election_timer.is_expired() {
                        self.start_election().await;
                        election_timer.reset();
                    }
                }
            }

            self.sync_shared().await;
        }
    }

    async fn sync_shared(&self) {
        *self.shared_role.lock().await = self.role.clone();
        *self.shared_term.lock().await = self.persistent.current_term;
    }

    async fn handle_message(&mut self, from: NodeId, msg: RaftMessage) {
        // Daha yüksek term görünce follower'a dön.
        if msg.term() > self.persistent.current_term {
            self.become_follower(msg.term()).await;
        }

        match msg {
            RaftMessage::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                self.handle_request_vote(from, term, candidate_id, last_log_index, last_log_term)
                    .await;
            }
            RaftMessage::RequestVoteReply {
                term,
                vote_granted,
                voter_id,
            } => {
                self.handle_vote_reply(term, vote_granted, voter_id).await;
            }
            RaftMessage::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => {
                self.handle_append_entries(
                    from,
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                )
                .await;
            }
            RaftMessage::AppendEntriesReply {
                term,
                success,
                follower_id,
                match_index,
            } => {
                self.handle_append_entries_reply(term, success, follower_id, match_index)
                    .await;
            }
        }
    }

    async fn handle_request_vote(
        &mut self,
        _from: NodeId,
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    ) {
        let vote_granted = if term < self.persistent.current_term {
            false
        } else {
            let already_voted = self.persistent.voted_for.is_some_and(|v| v != candidate_id);
            let log_ok = last_log_term > self.log.last_term()
                || (last_log_term == self.log.last_term()
                    && last_log_index >= self.log.last_index());
            !already_voted && log_ok
        };

        if vote_granted {
            self.persistent.voted_for = Some(candidate_id);
            debug!(id = %self.id, candidate = %candidate_id, term, "granted vote");
            // Raft güvenliği: oy vermeden önce persist et.
            let hs = self.hard_state();
            if let Err(e) = self.storage.save_hard_state(&hs).await {
                warn!(id = %self.id, error = %e, "hard state persist başarısız");
            }
        }

        let reply = RaftMessage::RequestVoteReply {
            term: self.persistent.current_term,
            vote_granted,
            voter_id: self.id,
        };
        self.send(candidate_id, reply).await;
    }

    async fn handle_vote_reply(&mut self, term: u64, vote_granted: bool, voter_id: NodeId) {
        if self.role != Role::Candidate || term != self.persistent.current_term {
            return;
        }
        if vote_granted {
            self.votes_received.insert(voter_id);
            let quorum = self.peers.len().div_ceil(2) + 1;
            if self.votes_received.len() >= quorum {
                self.become_leader().await;
            }
        }
    }

    async fn handle_append_entries(
        &mut self,
        _from: NodeId,
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<LogEntry>,
        leader_commit: u64,
    ) {
        if term < self.persistent.current_term {
            let reply = RaftMessage::AppendEntriesReply {
                term: self.persistent.current_term,
                success: false,
                follower_id: self.id,
                match_index: 0,
            };
            self.send(leader_id, reply).await;
            return;
        }

        // Bu noktada term == current_term (daha yüksek term handle_message'da
        // düşürüldü). Aynı term'de başka bir lider heartbeat gönderiyorsa —
        // bootstrap split-brain (iki node quorum'suz self-elect olabilir) —
        // lider/candidate rolünden geri çekil. `voted_for` korunur: aynı
        // term'de ikinci oy verilmesi Raft güvenliğini bozar.
        if self.role != Role::Follower && leader_id != self.id {
            warn!(
                id = %self.id,
                other_leader = %leader_id,
                term,
                "aynı term'de başka lider tespit edildi — follower'a dönülüyor (split-brain onarımı)"
            );
            self.step_down().await;
        }

        let leader_is_new = self.current_leader != Some(leader_id);
        self.current_leader = Some(leader_id);

        if leader_is_new {
            self.emit(ConsensusEvent::LeaderElected { leader_id, term })
                .await;
        }

        // Persist öncesi kopyala (log.append_entries entries'i consume eder).
        let entries_to_persist = if !entries.is_empty() {
            entries.clone()
        } else {
            vec![]
        };
        let success = self
            .log
            .append_entries(prev_log_index, prev_log_term, entries);

        if success && !entries_to_persist.is_empty() {
            // Follower: yeni entry'leri persist et.
            if let Err(e) = self.storage.append_log_entries(&entries_to_persist).await {
                warn!(id = %self.id, error = %e, "follower log persist başarısız");
            }
        }

        if success && leader_commit > self.log.commit_index() {
            self.log.commit(leader_commit);
            let applied = self.log.drain_applied();
            for entry in applied {
                self.emit(ConsensusEvent::EntryCommitted {
                    index: entry.index,
                    command: entry.command,
                })
                .await;
            }
            self.maybe_compact().await;
        }

        let reply = RaftMessage::AppendEntriesReply {
            term: self.persistent.current_term,
            success,
            follower_id: self.id,
            match_index: self.log.last_index(),
        };
        self.send(leader_id, reply).await;
    }

    async fn handle_append_entries_reply(
        &mut self,
        _term: u64,
        success: bool,
        follower_id: NodeId,
        match_index: u64,
    ) {
        let Some(ls) = &mut self.leader_state else {
            return;
        };

        if success {
            ls.update_success(follower_id, match_index);
            let quorum_idx = ls.quorum_commit_index(self.peers.len() + 1);
            if quorum_idx > self.log.commit_index() {
                self.log.commit(quorum_idx);
                let applied = self.log.drain_applied();
                for entry in applied {
                    self.emit(ConsensusEvent::EntryCommitted {
                        index: entry.index,
                        command: entry.command,
                    })
                    .await;
                }
                self.maybe_compact().await;
            }
        } else {
            if let Some(ls) = &mut self.leader_state {
                ls.update_failure(follower_id);
            }
        }
    }

    async fn start_election(&mut self) {
        // Peer yokken grace period içindeysek seçim başlatma — seed/discovery'nin
        // peer'ları getirmesini bekle. Term artırılmaz, rol değişmez.
        if self.peers.is_empty() {
            if let Some(deadline) = self.bootstrap_deadline {
                if Instant::now() < deadline {
                    debug!(
                        id = %self.id,
                        "peer yok — bootstrap grace period içinde, seçim erteleniyor"
                    );
                    return;
                }
            }
        }

        self.persistent.current_term += 1;
        self.role = Role::Candidate;
        self.persistent.voted_for = Some(self.id);
        self.votes_received.clear();
        self.votes_received.insert(self.id);

        info!(id = %self.id, term = self.persistent.current_term, "starting election");

        // Yeni term ve vote persist et.
        let hs = self.hard_state();
        if let Err(e) = self.storage.save_hard_state(&hs).await {
            warn!(id = %self.id, error = %e, "hard state persist başarısız");
        }

        let msg = RaftMessage::RequestVote {
            term: self.persistent.current_term,
            candidate_id: self.id,
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
        };

        for &peer in &self.peers.clone() {
            self.send(peer, msg.clone()).await;
        }

        // Tek node cluster — direkt lider ol.
        if self.peers.is_empty() {
            self.become_leader().await;
        }
    }

    async fn become_leader(&mut self) {
        info!(id = %self.id, term = self.persistent.current_term, "became leader");
        self.role = Role::Leader;
        self.leader_state = Some(LeaderState::new(&self.peers, self.log.last_index()));
        self.current_leader = Some(self.id);
        self.emit(ConsensusEvent::BecameLeader {
            term: self.persistent.current_term,
        })
        .await;
        self.send_heartbeats().await;
    }

    /// Term'i değiştirmeden lider/candidate rolünden follower'a döner.
    ///
    /// `become_follower`'dan farkı: `voted_for` sıfırlanmaz ve term artmaz —
    /// aynı term içinde geri çekilme için güvenli tek yol budur.
    async fn step_down(&mut self) {
        let was_leader = self.role == Role::Leader;
        self.role = Role::Follower;
        self.leader_state = None;
        self.votes_received.clear();

        if was_leader {
            self.emit(ConsensusEvent::LostLeadership {
                term: self.persistent.current_term,
            })
            .await;
        }
    }

    async fn become_follower(&mut self, term: u64) {
        let was_leader = self.role == Role::Leader;
        self.role = Role::Follower;
        self.persistent.current_term = term;
        self.persistent.voted_for = None;
        self.leader_state = None;
        self.votes_received.clear();

        // Term değişti — persist et.
        let hs = self.hard_state();
        if let Err(e) = self.storage.save_hard_state(&hs).await {
            warn!(id = %self.id, error = %e, "hard state persist başarısız");
        }

        if was_leader {
            self.emit(ConsensusEvent::LostLeadership { term }).await;
        }
    }

    async fn send_heartbeats(&mut self) {
        let peers = self.peers.clone();
        for peer in peers {
            let Some(ls) = &self.leader_state else { break };
            let next = ls.next_index.get(&peer).copied().unwrap_or(1);
            let prev_index = next.saturating_sub(1);
            let prev_term = self.log.get(prev_index).map_or(0, |e| e.term);
            let entries = self.log.entries_from(prev_index);

            let msg = RaftMessage::AppendEntries {
                term: self.persistent.current_term,
                leader_id: self.id,
                prev_log_index: prev_index,
                prev_log_term: prev_term,
                entries,
                leader_commit: self.log.commit_index(),
            };
            self.send(peer, msg).await;
        }
    }

    async fn propose(&mut self, command: Vec<u8>) -> Result<u64> {
        if self.role != Role::Leader {
            return Err(ConsensusError::NotLeader {
                role: self.role.to_string(),
            });
        }
        let entry = LogEntry {
            term: self.persistent.current_term,
            index: self.log.last_index() + 1,
            command: command.clone(),
        };
        let index = self.log.append(self.persistent.current_term, command);

        // Log entry persist et.
        if let Err(e) = self.storage.append_log_entries(&[entry]).await {
            warn!(id = %self.id, error = %e, "log entry persist başarısız");
        }

        // Tek node cluster'da peer yok — direkt commit et.
        if self.peers.is_empty() {
            self.log.commit(index);
            let applied = self.log.drain_applied();
            for entry in applied {
                self.emit(ConsensusEvent::EntryCommitted {
                    index: entry.index,
                    command: entry.command,
                })
                .await;
            }
        } else {
            // Multi-node: follower'lara gönder, quorum'u bekle.
            self.send_heartbeats().await;
        }

        Ok(index)
    }

    /// Birden fazla komutu tek seferde propose et — batch optimizasyonu.
    /// Tek persist + tek heartbeat round ile N entry işlenir.
    pub async fn propose_batch(&mut self, commands: Vec<Vec<u8>>) -> Result<u64> {
        if self.role != Role::Leader {
            return Err(ConsensusError::NotLeader {
                role: self.role.to_string(),
            });
        }
        if commands.is_empty() {
            return Ok(self.log.last_index());
        }

        let term = self.persistent.current_term;
        let (first_index, last_index, entries) = self.log.append_batch(term, commands);

        debug!(
            id = %self.id,
            first = first_index,
            last = last_index,
            count = entries.len(),
            "batch propose"
        );

        // Tüm entry'leri tek seferde persist et.
        if let Err(e) = self.storage.append_log_entries(&entries).await {
            warn!(id = %self.id, error = %e, "batch log persist başarısız");
        }

        if self.peers.is_empty() {
            // Tek node — direkt commit.
            self.log.commit(last_index);
            let applied = self.log.drain_applied();
            for entry in applied {
                self.emit(ConsensusEvent::EntryCommitted {
                    index: entry.index,
                    command: entry.command,
                })
                .await;
            }
        } else {
            // Multi-node: tek heartbeat round tüm batch'i gönderir.
            self.send_heartbeats().await;
        }

        Ok(last_index)
    }

    /// Log çok büyüdüyse otomatik compact et.
    /// Her COMPACT_THRESHOLD committed entry'den sonra tetiklenir.
    async fn maybe_compact(&mut self) {
        const COMPACT_THRESHOLD: u64 = 1000;

        let applied = self.log.last_applied();
        let snapshot_idx = self.log.snapshot_index();

        if applied <= snapshot_idx || applied - snapshot_idx < COMPACT_THRESHOLD {
            return;
        }

        // Snapshot meta'yı kaydet.
        let compact_to = applied;
        let meta = crate::storage::SnapshotMeta {
            last_included_index: compact_to,
            last_included_term: self.log.get(compact_to).map_or(0, |e| e.term),
        };

        if let Err(e) = self.storage.save_snapshot_meta(&meta).await {
            warn!(id = %self.id, error = %e, "snapshot meta persist failed");
            return;
        }

        // Storage'dan eski entry'leri sil.
        if let Err(e) = self.storage.compact_log(compact_to).await {
            warn!(id = %self.id, error = %e, "log compaction persist failed");
            return;
        }

        // In-memory log'u compact et.
        let removed = self.log.compact(compact_to);
        info!(
            id = %self.id,
            compact_to,
            removed,
            remaining = self.log.len(),
            "raft log compacted"
        );
    }

    async fn send(&self, to: NodeId, msg: RaftMessage) {
        if self.msg_tx.send((to, msg)).await.is_err() {
            warn!(id = %self.id, target = %to, "msg channel closed");
        }
    }

    async fn emit(&self, event: ConsensusEvent) {
        if self.event_tx.send(event).await.is_err() {
            warn!(id = %self.id, "event channel closed");
        }
    }

    /// Mevcut hard state'i döner (persist için).
    fn hard_state(&self) -> HardState {
        HardState {
            current_term: self.persistent.current_term,
            voted_for: self.persistent.voted_for,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_node(peers: Vec<NodeId>) -> (RaftNode, mpsc::Receiver<ConsensusEvent>) {
        let (msg_tx, _msg_rx) = mpsc::channel(64);
        let (event_tx, event_rx) = mpsc::channel(64);
        let (node, _handle, _cmd_rx) = RaftNode::new(NodeId::new(), peers, msg_tx, event_tx);
        (node, event_rx)
    }

    fn drain_events(rx: &mut mpsc::Receiver<ConsensusEvent>) -> Vec<ConsensusEvent> {
        let mut out = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            out.push(ev);
        }
        out
    }

    #[tokio::test]
    async fn bootstrap_grace_defers_election_without_peers() {
        let (mut node, _events) = test_node(vec![]);
        node.set_bootstrap_grace(Duration::from_secs(60));

        node.start_election().await;

        assert_eq!(node.role, Role::Follower);
        assert_eq!(node.persistent.current_term, 0);
    }

    #[tokio::test]
    async fn election_proceeds_after_grace_expires() {
        let (mut node, mut events) = test_node(vec![]);
        node.bootstrap_deadline = Some(Instant::now() - Duration::from_millis(1));

        node.start_election().await;

        assert_eq!(node.role, Role::Leader);
        assert_eq!(node.persistent.current_term, 1);
        assert!(drain_events(&mut events)
            .iter()
            .any(|e| matches!(e, ConsensusEvent::BecameLeader { term: 1 })));
    }

    #[tokio::test]
    async fn no_grace_single_node_elects_immediately() {
        let (mut node, _events) = test_node(vec![]);

        node.start_election().await;

        assert_eq!(node.role, Role::Leader);
    }

    #[tokio::test]
    async fn grace_does_not_block_election_with_peers() {
        let other = NodeId::new();
        let (mut node, _events) = test_node(vec![other]);
        node.set_bootstrap_grace(Duration::from_secs(60));

        node.start_election().await;

        // Peer varken grace uygulanmaz — normal candidate akışı.
        assert_eq!(node.role, Role::Candidate);
        assert_eq!(node.persistent.current_term, 1);
    }

    #[tokio::test]
    async fn same_term_second_leader_steps_down() {
        let other = NodeId::new();
        let (mut node, mut events) = test_node(vec![other]);

        // Bootstrap split-brain'i simüle et: node kendini term 1'de lider sanıyor.
        node.persistent.current_term = 1;
        node.persistent.voted_for = Some(node.id);
        node.role = Role::Leader;
        node.leader_state = Some(LeaderState::new(&node.peers, 0));
        let voted_before = node.persistent.voted_for;

        // Aynı term'de başka bir liderden heartbeat gelir.
        node.handle_message(
            other,
            RaftMessage::AppendEntries {
                term: 1,
                leader_id: other,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![],
                leader_commit: 0,
            },
        )
        .await;

        assert_eq!(node.role, Role::Follower);
        assert!(node.leader_state.is_none());
        assert_eq!(node.current_leader, Some(other));
        // Raft güvenliği: aynı term'de voted_for sıfırlanmamalı.
        assert_eq!(node.persistent.voted_for, voted_before);
        assert!(drain_events(&mut events)
            .iter()
            .any(|e| matches!(e, ConsensusEvent::LostLeadership { term: 1 })));
    }

    #[tokio::test]
    async fn candidate_steps_down_on_same_term_leader() {
        let other = NodeId::new();
        let (mut node, _events) = test_node(vec![other]);

        node.start_election().await; // term 1, candidate
        assert_eq!(node.role, Role::Candidate);

        node.handle_message(
            other,
            RaftMessage::AppendEntries {
                term: 1,
                leader_id: other,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![],
                leader_commit: 0,
            },
        )
        .await;

        assert_eq!(node.role, Role::Follower);
        assert_eq!(node.current_leader, Some(other));
    }
}
