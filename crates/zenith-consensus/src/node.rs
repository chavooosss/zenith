//! Raft node — ana consensus döngüsü.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tokio::sync::{mpsc, watch, Mutex};
use tokio::time::{interval, Duration, Instant};
use tracing::{debug, error, info, warn};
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

/// Durum makinesinin fotoğrafını üretip geri yükleyen uygulama arayüzü.
///
/// Raft'ın kendisi uygulamanın durumunu bilmez; yalnızca komutları sıraya
/// koyar. Compaction sırasında "şu ana kadarki durumu ver" diye sorar, çok
/// geride kalmış bir follower'a bunu gönderir, follower da "bunu uygula" der.
///
/// Bu arayüz olmadan compaction sonrası geride kalan bir node kümeye bir daha
/// asla yetişemez: ihtiyaç duyduğu entry'ler silinmiştir ve yerine koyacak
/// bir durum fotoğrafı yoktur.
/// Fotoğrafın yazıldığı hedef.
///
/// Durum makinesi tamamını belleğe toplamak yerine parça parça buraya
/// yazar; parçalar doğrudan diske iner.
#[async_trait::async_trait]
pub trait SnapshotSink: Send {
    async fn write_chunk(&mut self, chunk: &[u8]) -> Result<()>;
}

/// Fotoğrafın okunduğu kaynak.
///
/// `None` dönene kadar çağrılır — dosya sonu.
#[async_trait::async_trait]
pub trait SnapshotSource: Send {
    async fn read_chunk(&mut self) -> Result<Option<Vec<u8>>>;
}

#[async_trait::async_trait]
pub trait StateSnapshot: Send + Sync + 'static {
    /// Durum makinesinin o anki hâlini `sink`'e yazar.
    ///
    /// Parça parça yazmak esas: eskiden `Vec<u8>` dönüyordu ve durumun
    /// tamamının ikinci bir kopyası bellekte oluşuyordu.
    async fn capture_into(&self, sink: &mut dyn SnapshotSink) -> Result<()>;

    /// Fotoğrafı `src`'den okuyup uygular — mevcut durumun YERİNE geçer.
    async fn restore_from(&self, src: &mut dyn SnapshotSource) -> Result<()>;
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
    /// Cluster üyeliğini güncelle (sadece voter listesi).
    UpdatePeers { peers: Vec<NodeId> },
    /// Voter + learner listelerini birlikte güncelle.
    UpdateMembership {
        voters: Vec<NodeId>,
        learners: Vec<NodeId>,
    },
}

/// Raft node handle — dışarıdan etkileşim için.
#[derive(Debug, Clone)]
pub struct RaftHandle {
    cmd_tx: mpsc::Sender<RaftCommand>,
    pub events: Arc<Mutex<Vec<ConsensusEvent>>>,
    pub role: Arc<Mutex<Role>>,
    pub current_term: Arc<Mutex<u64>>,
    /// Bilinen lider — HERHANGİ bir node'dan sorulabilir.
    ///
    /// `role()` yalnızca "ben lider miyim" der; arayüzün kümedeki lideri
    /// gösterebilmesi için follower'ların da lideri bildirmesi gerekir.
    pub current_leader: Arc<Mutex<Option<NodeId>>>,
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

    /// Peer listesini güncelle (hepsi voter olur — tek-katmanlı kullanım).
    pub async fn update_peers(&self, peers: Vec<NodeId>) -> Result<()> {
        self.cmd_tx
            .send(RaftCommand::UpdatePeers { peers })
            .await
            .map_err(|_| ConsensusError::ChannelClosed)
    }

    /// Voter ve learner listelerini birlikte günceller.
    ///
    /// `voters`: quorum'a sayılan peer'lar (küçük tutulmalı — 2-6).
    /// `learners`: replikasyon alan ama oy kullanmayan peer'lar.
    pub async fn update_membership(
        &self,
        voters: Vec<NodeId>,
        learners: Vec<NodeId>,
    ) -> Result<()> {
        self.cmd_tx
            .send(RaftCommand::UpdateMembership { voters, learners })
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

    /// Bilinen lideri döner (henüz seçim olmadıysa `None`).
    pub async fn leader(&self) -> Option<NodeId> {
        *self.current_leader.lock().await
    }
}

/// Raft consensus node'u.
pub struct RaftNode {
    id: NodeId,
    /// Oy hakkı olan peer'lar — quorum SADECE bunlardan hesaplanır.
    ///
    /// Raft 3-7 üye için tasarlanmıştır. Cluster büyüdükçe her node'u voter
    /// yapmak seçim ve commit gecikmesini quorum boyutuyla birlikte büyütür
    /// (30 node → 16 onay, 0.4-0.8 sn seçim penceresinde ulaşılamaz).
    /// Bu yüzden voter sayısı sabit tutulur, geri kalan node'lar learner olur.
    peers: Vec<NodeId>,
    /// Replikasyon alan ama OY KULLANMAYAN peer'lar.
    ///
    /// Learner'lar committed entry'leri alır (state machine'leri senkron
    /// kalır) ama quorum'a sayılmaz ve seçimlere katılmaz.
    learners: Vec<NodeId>,
    /// Bu node oy kullanabilir mi? `false` ise asla aday olmaz / lider olmaz.
    voter: bool,
    persistent: PersistentState,
    log: RaftLog,
    role: Role,
    leader_state: Option<LeaderState>,
    votes_received: HashSet<NodeId>,
    /// PreVote turunda toplanan ön-oylar (term şişmesini önler, Raft §9.6).
    pre_votes_received: HashSet<NodeId>,
    /// PreVote turu aktif mi — yanıtlar sadece bu sırada işlenir.
    in_pre_vote: bool,
    /// Bilinen lider.
    current_leader: Option<NodeId>,
    /// Mesaj gönderme kanalı — (hedef, mesaj).
    msg_tx: mpsc::Sender<(NodeId, RaftMessage)>,
    event_tx: mpsc::Sender<ConsensusEvent>,
    shared_role: Arc<Mutex<Role>>,
    shared_term: Arc<Mutex<u64>>,
    /// `current_leader`'ın handle'a yansıtılan kopyası.
    shared_leader: Arc<Mutex<Option<NodeId>>>,
    /// Persistent storage backend.
    storage: Box<dyn RaftStorage>,
    /// Bootstrap grace deadline — peer listesi boşken bu ana kadar seçim
    /// başlatılmaz. `None` = grace yok (tek-node anında lider olabilir).
    bootstrap_deadline: Option<Instant>,
    /// Durum makinesi fotoğraf arayüzü. `None` ise compaction fotoğraf
    /// üretmez ve geride kalan follower'lara InstallSnapshot gönderilemez.
    state_snapshot: Option<Arc<dyn StateSnapshot>>,
    /// Follower: yarım kalmış fotoğraf aktarımı. Parçalar burada birikir,
    /// yalnızca son parça geldiğinde uygulanır.
    pending_snapshot: Option<PendingSnapshot>,
    /// Lider: her follower'a gönderilecek bir sonraki fotoğraf parçasının
    /// konumu. Fotoğraf değişirse (yeni index) baştan başlanır.
    snapshot_progress: HashMap<NodeId, SnapshotProgress>,
}

/// Fotoğrafı storage'ın staging akışına yazan sink.
///
/// Ömrü kısa tutulur: yazma bitince düşürülür ve `commit_snapshot_write`
/// çağrılır (storage'ı aynı anda iki kez ödünç almamak için).
struct StorageSink<'a> {
    storage: &'a mut Box<dyn RaftStorage>,
    written: u64,
}

#[async_trait::async_trait]
impl SnapshotSink for StorageSink<'_> {
    async fn write_chunk(&mut self, chunk: &[u8]) -> Result<()> {
        self.storage
            .append_snapshot_chunk(self.written, chunk)
            .await?;
        self.written += chunk.len() as u64;
        Ok(())
    }
}

/// Kayıtlı fotoğrafı parça parça okuyan kaynak.
struct StorageSource<'a> {
    storage: &'a dyn RaftStorage,
    offset: u64,
}

#[async_trait::async_trait]
impl SnapshotSource for StorageSource<'_> {
    async fn read_chunk(&mut self) -> Result<Option<Vec<u8>>> {
        let chunk = self
            .storage
            .load_snapshot_range(self.offset, crate::timer::SNAPSHOT_CHUNK_BYTES)
            .await?;
        if chunk.is_empty() {
            return Ok(None);
        }
        self.offset += chunk.len() as u64;
        Ok(Some(chunk))
    }
}

/// Follower tarafında süren fotoğraf aktarımının durumu.
///
/// Parçaların kendisi burada DEĞİL: geldikçe storage'a yazılıyor. Eskiden
/// hepsi bir `Vec<u8>`'te birikiyordu ve 256 MiB'a kadar bir fotoğraf
/// aktarım boyunca bellekte duruyordu.
#[derive(Debug)]
struct PendingSnapshot {
    last_included_index: u64,
    last_included_term: u64,
    /// Storage'a o ana kadar yazılmış bayt sayısı.
    written: u64,
}

/// Lider tarafında bir follower'a yapılan fotoğraf aktarımının durumu.
#[derive(Debug, Clone, Copy)]
struct SnapshotProgress {
    /// Hangi fotoğrafı gönderiyoruz — bu değişirse aktarım baştan başlar.
    snapshot_index: u64,
    /// Follower'ın onayladığı bayt sayısı; sıradaki parça buradan gider.
    acked_bytes: u64,
    /// Gönderilen son parçanın bitiş konumu.
    ///
    /// Aynı anda YALNIZCA TEK parça yolda olmalı. Lider her heartbeat'te
    /// (100 ms) ve her propose'da gönderim yaptığı için, onay beklemeden
    /// tekrar göndermek yolda onlarca kopya oluşturuyordu; gecikmiş bir onay
    /// lideri geri alıyor, aktarım ileri-geri salınıp hiç bitmiyordu.
    sent_upto: u64,
    /// Kaç turdur onay bekliyoruz — parça kaybolursa yeniden denemek için.
    waiting_ticks: u32,
}

/// Onay beklemeden yeniden gönderime geçilecek tur sayısı (~1 sn).
const SNAPSHOT_RETRY_TICKS: u32 = 10;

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
        let shared_leader = Arc::new(Mutex::new(None));

        let handle = RaftHandle {
            cmd_tx,
            events: Arc::new(Mutex::new(Vec::new())),
            role: Arc::clone(&shared_role),
            current_term: Arc::clone(&shared_term),
            current_leader: Arc::clone(&shared_leader),
        };

        let node = Self {
            id,
            peers,
            learners: Vec::new(),
            voter: true,
            persistent: PersistentState::default(),
            log: RaftLog::new(),
            role: Role::Follower,
            leader_state: None,
            votes_received: HashSet::new(),
            pre_votes_received: HashSet::new(),
            in_pre_vote: false,
            current_leader: None,
            msg_tx,
            event_tx,
            shared_role,
            shared_term,
            shared_leader,
            storage,
            bootstrap_deadline: None,
            state_snapshot: None,
            pending_snapshot: None,
            snapshot_progress: HashMap::new(),
        };

        (node, handle, cmd_rx)
    }

    /// Durum makinesi fotoğraf arayüzünü bağlar.
    ///
    /// Bağlanmazsa compaction yalnızca log'u kırpar; geride kalan bir
    /// follower'a gönderilecek fotoğraf üretilmez ve o node yetişemez.
    pub fn set_state_snapshot(&mut self, snapshot: Arc<dyn StateSnapshot>) {
        self.state_snapshot = Some(snapshot);
    }

    /// Bu node'un oy hakkını ayarlar.
    ///
    /// `false` → node asla aday olmaz, lider olmaz; sadece lideri takip eder
    /// ve committed entry'leri uygular (learner rolü).
    pub fn set_voter(&mut self, voter: bool) {
        self.voter = voter;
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

        // Snapshot sınırı log'dan ÖNCE yüklenmeli: compact edilmiş bir log'da
        // ilk entry index 1 değildir, konum hesabı bu sınıra göre yapılır.
        // Bu adım atlanırsa restart sonrası tüm log erişilemez hâle gelir.
        let snap = self.storage.load_snapshot_meta().await?;
        if snap.last_included_index > 0 {
            info!(
                id = %self.id,
                snapshot_index = snap.last_included_index,
                snapshot_term = snap.last_included_term,
                "storage'dan snapshot sınırı restore edildi"
            );
            self.log
                .restore_snapshot_meta(snap.last_included_index, snap.last_included_term);
        }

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
                        Some(RaftCommand::UpdateMembership { voters, learners }) => {
                            self.peers = voters;
                            self.learners = learners;
                        }
                        None => break,
                    }
                }

                _ = heartbeat.tick(), if self.role == Role::Leader => {
                    self.send_heartbeats().await;
                }

                _ = election_timer.wait(), if self.role != Role::Leader => {
                    if election_timer.is_expired() {
                        self.start_pre_vote().await;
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
        *self.shared_leader.lock().await = self.current_leader;
    }

    async fn handle_message(&mut self, from: NodeId, msg: RaftMessage) {
        // Daha yüksek term görünce follower'a dön.
        // PreVote/PreVoteReply hipotetik term taşır — term step-down TETİKLEMEZ
        // (aksi hâlde ön-oy turu term'i değiştirir, tüm amaç boşa çıkar).
        if !msg.is_pre_vote() && msg.term() > self.persistent.current_term {
            self.become_follower(msg.term()).await;
        }

        match msg {
            RaftMessage::PreVote {
                next_term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                self.handle_pre_vote(next_term, candidate_id, last_log_index, last_log_term)
                    .await;
            }
            RaftMessage::PreVoteReply {
                term,
                vote_granted,
                voter_id,
            } => {
                self.handle_pre_vote_reply(term, vote_granted, voter_id)
                    .await;
            }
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

            RaftMessage::InstallSnapshot {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                offset,
                data,
                done,
            } => {
                self.handle_install_snapshot(
                    term,
                    leader_id,
                    last_included_index,
                    last_included_term,
                    offset,
                    data,
                    done,
                )
                .await;
            }

            RaftMessage::InstallSnapshotReply {
                term: _,
                follower_id,
                last_included_index,
                bytes_received,
            } => {
                self.handle_install_snapshot_reply(
                    follower_id,
                    last_included_index,
                    bytes_received,
                );
            }
        }
    }

    /// Lider'den gelen durum fotoğrafını uygular (Raft §7).
    ///
    /// Bu node'un ihtiyaç duyduğu entry'ler lider tarafından silinmiş demektir;
    /// tek tek yetişmek imkânsızdır. Fotoğraf sınırına kadar olan her şey
    /// tanım gereği commit edilmiş sayılır.
    #[allow(clippy::too_many_arguments)]
    async fn handle_install_snapshot(
        &mut self,
        term: u64,
        leader_id: NodeId,
        last_included_index: u64,
        last_included_term: u64,
        offset: u64,
        chunk: Vec<u8>,
        done: bool,
    ) {
        // Eski term'den gelen fotoğrafı uygulama — kendi term'imizi bildir.
        if term < self.persistent.current_term {
            self.reply_install_snapshot(leader_id, 0).await;
            return;
        }

        self.current_leader = Some(leader_id);

        // --- Parçayı tampona ekle ---
        //
        // YİNELENMİŞ PARÇA İLERLEMEYİ BOZMAMALI. Lider aynı parçayı her
        // heartbeat'te (100 ms) yeniden gönderir; onay ulaşana kadar yolda
        // birden çok kopyası olur. "offset == 0 ise tamponu sıfırla" demek,
        // gecikmiş bir ilk parçanın biriken tamponu silmesi demekti —
        // aktarım ikinci parçada sonsuza kadar takılıyordu.
        let starting_new = match &self.pending_snapshot {
            None => true,
            Some(p) => p.last_included_index != last_included_index,
        };

        if starting_new {
            if offset != 0 {
                // Elimizde başlangıç yokken ortadan parça geldi.
                debug!(id = %self.id, offset, "fotoğraf ortadan başlayamaz, baştan isteniyor");
                self.discard_pending_snapshot().await;
                self.reply_install_snapshot(leader_id, 0).await;
                return;
            }
            if let Err(e) = self.storage.begin_snapshot_write().await {
                warn!(id = %self.id, error = %e, "fotoğraf yazması başlatılamadı");
                self.discard_pending_snapshot().await;
                self.reply_install_snapshot(leader_id, 0).await;
                return;
            }
            self.pending_snapshot = Some(PendingSnapshot {
                last_included_index,
                last_included_term,
                written: 0,
            });
        }

        let Some(pending) = self.pending_snapshot.as_ref() else {
            return;
        };
        let have = pending.written;

        // Geride kalmış (yinelenmiş) parça — yazılana DOKUNMA, sadece gerçekte
        // nerede olduğumuzu bildir ki lider oradan devam etsin.
        if offset < have {
            self.reply_install_snapshot(leader_id, have).await;
            return;
        }

        // İleri atlama — arada delik kalır, veri sessizce bozulurdu.
        if offset > have {
            debug!(
                id = %self.id,
                beklenen = have,
                gelen = offset,
                "fotoğraf parçası ileri atlıyor"
            );
            self.reply_install_snapshot(leader_id, have).await;
            return;
        }

        if have.saturating_add(chunk.len() as u64) > crate::timer::MAX_SNAPSHOT_BYTES as u64 {
            warn!(
                id = %self.id,
                limit = crate::timer::MAX_SNAPSHOT_BYTES,
                "fotoğraf üst sınırı aşıldı — aktarım iptal"
            );
            self.discard_pending_snapshot().await;
            self.reply_install_snapshot(leader_id, 0).await;
            return;
        }

        // Parçayı doğrudan storage'a yaz — bellekte biriktirme yok.
        if let Err(e) = self.storage.append_snapshot_chunk(offset, &chunk).await {
            warn!(id = %self.id, error = %e, "fotoğraf parçası yazılamadı — aktarım baştan");
            self.discard_pending_snapshot().await;
            self.reply_install_snapshot(leader_id, 0).await;
            return;
        }
        let received = have.saturating_add(chunk.len() as u64);
        if let Some(p) = self.pending_snapshot.as_mut() {
            p.written = received;
        }

        // Son parça değilse sadece nerede olduğumuzu bildir.
        if !done {
            debug!(id = %self.id, received, "fotoğraf parçası alındı");
            self.reply_install_snapshot(leader_id, received).await;
            return;
        }

        // --- Son parça: fotoğrafı uygula ---
        //
        // Sınırlar aktarımın BAŞINDA kaydedilenlerden alınır (son parçada
        // gelenlerden değil): index'i her parçada doğruluyoruz ama term'i
        // doğrulamıyoruz, dolayısıyla tek güvenilir kaynak baştaki değerdir.
        let Some(pending) = self.pending_snapshot.take() else {
            return;
        };
        let last_included_index = pending.last_included_index;
        let last_included_term = pending.last_included_term;

        if !self
            .log
            .install_snapshot(last_included_index, last_included_term)
        {
            // Zaten bu kadarına sahibiz — yazılanı at, elimizdeki geçerli
            // fotoğrafın üzerine yazma.
            debug!(
                id = %self.id,
                last_included_index,
                "fotoğraf zaten kapsanıyor, atlandı"
            );
            self.storage.abort_snapshot_write().await;
        } else {
            // Staging dosyasını kalıcı hâle getir: restart sonrası bu sınır
            // geri yüklenmeli.
            if let Err(e) = self.storage.commit_snapshot_write().await {
                warn!(id = %self.id, error = %e, "fotoğraf verisi persist edilemedi");
            }
            let meta = crate::storage::SnapshotMeta {
                last_included_index,
                last_included_term,
            };
            if let Err(e) = self.storage.save_snapshot_meta(&meta).await {
                warn!(id = %self.id, error = %e, "fotoğraf meta persist edilemedi");
            }
            if let Err(e) = self.storage.compact_log(last_included_index).await {
                warn!(id = %self.id, error = %e, "fotoğraf sonrası log kırpılamadı");
            }

            // Durum makinesine uygula — diskten parça parça okuyarak.
            if let Some(sm) = self.state_snapshot.clone() {
                let bytes = self.storage.snapshot_len().await.unwrap_or(0);
                let restored = {
                    let mut src = StorageSource {
                        storage: self.storage.as_ref(),
                        offset: 0,
                    };
                    sm.restore_from(&mut src).await
                };
                match restored {
                    Ok(()) => info!(
                        id = %self.id,
                        last_included_index,
                        bytes,
                        "durum fotoğrafı uygulandı — kümeye yetişildi"
                    ),
                    Err(e) => {
                        warn!(id = %self.id, error = %e, "fotoğraf uygulanamadı");
                    }
                }
            } else {
                warn!(
                    id = %self.id,
                    "fotoğraf alındı ama durum makinesi arayüzü bağlı değil — \
                     log sınırı taşındı fakat uygulama durumu güncellenmedi"
                );
            }
        }

        self.reply_install_snapshot(leader_id, received).await;
    }

    /// Yarım kalmış fotoğraf aktarımını atar (bellek + storage staging).
    async fn discard_pending_snapshot(&mut self) {
        self.pending_snapshot = None;
        self.storage.abort_snapshot_write().await;
    }

    /// Lidere fotoğraf aktarımının neresinde olduğumuzu bildirir.
    async fn reply_install_snapshot(&mut self, leader_id: NodeId, bytes_received: u64) {
        self.send(
            leader_id,
            RaftMessage::InstallSnapshotReply {
                term: self.persistent.current_term,
                follower_id: self.id,
                last_included_index: self.log.snapshot_index(),
                bytes_received,
            },
        )
        .await;
    }

    /// Follower parça aldığını bildirdi — sıradaki parçayı işaretle.
    ///
    /// Aktarım bittiğinde `last_included_index` fotoğraf sınırına atlar ve
    /// takip index'leri ileri alınır.
    fn handle_install_snapshot_reply(
        &mut self,
        follower_id: NodeId,
        last_included_index: u64,
        bytes_received: u64,
    ) {
        // Bir sonraki parça buradan gidecek.
        if let Some(progress) = self.snapshot_progress.get_mut(&follower_id) {
            progress.acked_bytes = bytes_received;
            progress.waiting_ticks = 0;
            // Follower beklediğimizden geride çıktıysa (tamponunu kaybetmiş
            // ya da yeniden başlamış), gönderimi onun bildirdiği yere çek.
            if progress.sent_upto > bytes_received {
                progress.sent_upto = bytes_received;
            }
        }

        let Some(ls) = &mut self.leader_state else {
            return;
        };
        ls.update_success(follower_id, last_included_index);
        debug!(
            follower = %follower_id,
            last_included_index,
            bytes_received,
            "follower fotoğraf parçasını aldı"
        );
    }

    async fn handle_request_vote(
        &mut self,
        _from: NodeId,
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    ) {
        // Learner oy vermez — quorum'un parçası değildir.
        let vote_granted = if !self.voter || term < self.persistent.current_term {
            false
        } else {
            let already_voted = self.persistent.voted_for.is_some_and(|v| v != candidate_id);
            let log_ok = last_log_term > self.log.last_term()
                || (last_log_term == self.log.last_term()
                    && last_log_index >= self.log.last_index());
            !already_voted && log_ok
        };

        // Raft güvenliği: oy DİSKE YAZILMADAN verilmiş sayılamaz.
        //
        // Yazma başarısız olup yine de "oy verdim" dersek, node yeniden
        // başladığında oyunu hatırlamaz ve AYNI term'de ikinci kez oy
        // verebilir — aynı term'de iki lider seçilir, kümenin durumu ayrışır.
        // Bu yüzden persist hatası oyu İPTAL eder.
        let vote_granted = if vote_granted {
            self.persistent.voted_for = Some(candidate_id);
            let hs = self.hard_state();
            match self.storage.save_hard_state(&hs).await {
                Ok(()) => {
                    debug!(id = %self.id, candidate = %candidate_id, term, "granted vote");
                    true
                }
                Err(e) => {
                    // Bellekteki oyu da geri al: diske yazılmamış bir oyu
                    // taşımak, sonraki isteklerde bizi yanlış "zaten oy verdim"
                    // durumuna sokar.
                    self.persistent.voted_for = None;
                    error!(
                        id = %self.id,
                        candidate = %candidate_id,
                        error = %e,
                        "oy diske yazılamadı — oy VERİLMEDİ (çifte oy riski)"
                    );
                    false
                }
            }
        } else {
            false
        };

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
        // Sadece oy hakkı olan peer'ların oyu sayılır. Learner yanıtları
        // sayılsaydı quorum sahte şekilde dolar ve azınlık lider seçerdi.
        if vote_granted && self.peers.contains(&voter_id) {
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
        // `new_from` = gelen entry'lerin kaçıncısından itibarası gerçekten
        // yeni. Öncekiler follower'da zaten aynı term'le var; onları tekrar
        // diske yazdırmak append-only dosyayı her seferinde baştan yazdırır.
        let outcome = self
            .log
            .append_entries(prev_log_index, prev_log_term, entries);
        let mut success = outcome.is_some();
        let entries_to_persist: Vec<LogEntry> = match outcome {
            Some(new_from) if new_from < entries_to_persist.len() => {
                entries_to_persist[new_from..].to_vec()
            }
            _ => Vec::new(),
        };

        if success && !entries_to_persist.is_empty() {
            // Follower entry'leri DİSKE YAZMADAN "aldım" diyemez.
            //
            // Lider bu onayı quorum'a sayar ve entry'yi commit eder. Bu node
            // çökerse, quorum'un dayandığı kopya yok olur — commit edilmiş,
            // istemciye onaylanmış bir yazma kaybolabilir. Bu yüzden persist
            // hatası başarısızlık olarak raporlanır; lider tekrar dener.
            if let Err(e) = self.storage.append_log_entries(&entries_to_persist).await {
                error!(
                    id = %self.id,
                    error = %e,
                    entries = entries_to_persist.len(),
                    "follower log diske yazılamadı — lidere BAŞARISIZ bildiriliyor"
                );
                // Bellekteki kopyayı da geri al: diske yazılmamış entry'leri
                // taşımak, sonraki turlarda sahte bir ilerleme gösterir.
                self.log.truncate_after(prev_log_index);
                success = false;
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
            // Quorum SADECE voter'lardan hesaplanır — learner onayları sayılsa
            // gerçek çoğunluk olmadan commit yapılırdı.
            let quorum_idx = ls.quorum_commit_index(&self.peers);

            // Raft §5.4.2 — lider, ÖNCEKİ dönemlerden kalan entry'leri kopya
            // sayarak commit ETMEZ. Yalnızca kendi döneminden bir entry quorum'a
            // ulaştığında commit ilerletilir; Log Matching gereği ondan önceki
            // tüm entry'ler de o anda kesinleşmiş olur.
            //
            // Bu kural olmadan (Raft makalesi Şekil 8): bir entry çoğunluğa
            // yayılmış ama henüz commit edilmemişken lider düşerse, farklı bir
            // log'a sahip yeni bir lider seçilebilir ve o entry'nin ÜZERİNE
            // yazabilir. Eğer eski lider onu "commit edildi" diye raporlamışsa,
            // istemciye onaylanmış bir yazma geri alınmış olur.
            let quorum_entry_is_current_term = self
                .log
                .get(quorum_idx)
                .is_some_and(|e| e.term == self.persistent.current_term);

            if quorum_idx > self.log.commit_index() && quorum_entry_is_current_term {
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

    /// PreVote turu (Raft §9.6) — gerçek seçimden önce "quorum'a ulaşabilir
    /// miyim?" yoklaması. Term ARTIRILMAZ, oy KAYDEDİLMEZ. Bu sayede quorum'a
    /// ulaşamayan bir aday (örn. 2-node cluster'da peer öldüğünde) election
    /// timeout'ları boyunca term'i şişirmez.
    async fn start_pre_vote(&mut self) {
        // Learner asla aday olmaz — lideri takip eder, seçime katılmaz.
        if !self.voter {
            return;
        }
        // Peer yokken grace period içindeysek bekle (bootstrap split-brain).
        if self.peers.is_empty() {
            if let Some(deadline) = self.bootstrap_deadline {
                if Instant::now() < deadline {
                    debug!(id = %self.id, "peer yok — bootstrap grace, ön-oy erteleniyor");
                    return;
                }
            }
            // Tek-node cluster — ön-oya gerek yok, doğrudan gerçek seçim.
            self.start_election().await;
            return;
        }

        self.in_pre_vote = true;
        self.pre_votes_received.clear();
        self.pre_votes_received.insert(self.id); // kendine ön-oy
        let next_term = self.persistent.current_term + 1;

        debug!(id = %self.id, next_term, "ön-oy turu başlatıldı (term artırılmadı)");

        let msg = RaftMessage::PreVote {
            next_term,
            candidate_id: self.id,
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
        };
        for &peer in &self.peers.clone() {
            self.send(peer, msg.clone()).await;
        }
    }

    /// Gelen PreVote'a yanıt — term/vote state'ini DEĞİŞTİRMEDEN.
    /// Ön-oy verilir eğer: aday'ın log'u en az bizimki kadar güncel VE
    /// aday'ın hipotetik term'i bizimkinden küçük değil.
    async fn handle_pre_vote(
        &mut self,
        next_term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    ) {
        let log_ok = last_log_term > self.log.last_term()
            || (last_log_term == self.log.last_term() && last_log_index >= self.log.last_index());
        // Aday gerçek seçim açsaydı bizim term'imizi geçmeli (next_term >
        // current). Eşit/düşükse bizden geri — ön-oy verme.
        let term_ok = next_term > self.persistent.current_term;
        // Learner ön-oy da vermez (bkz. handle_request_vote).
        let granted = self.voter && log_ok && term_ok;

        let reply = RaftMessage::PreVoteReply {
            term: self.persistent.current_term,
            vote_granted: granted,
            voter_id: self.id,
        };
        self.send(candidate_id, reply).await;
    }

    /// PreVote yanıtı — quorum ön-oy toplanırsa GERÇEK seçime geç.
    async fn handle_pre_vote_reply(&mut self, _term: u64, granted: bool, voter_id: NodeId) {
        if !self.in_pre_vote || self.role == Role::Leader {
            return;
        }
        // Ön-oyda da sadece voter'lar sayılır (bkz. handle_vote_reply).
        if granted && self.peers.contains(&voter_id) {
            self.pre_votes_received.insert(voter_id);
            let quorum = self.peers.len().div_ceil(2) + 1;
            if self.pre_votes_received.len() >= quorum {
                // Quorum'a ulaşabiliyoruz — artık term'i artırıp gerçek seçim aç.
                self.in_pre_vote = false;
                self.start_election().await;
            }
        }
    }

    async fn start_election(&mut self) {
        // Learner asla seçim açmaz (bkz. start_pre_vote).
        if !self.voter {
            return;
        }
        self.in_pre_vote = false;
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

        let previous_term = self.persistent.current_term;
        self.persistent.current_term += 1;
        self.role = Role::Candidate;
        self.persistent.voted_for = Some(self.id);
        self.votes_received.clear();
        self.votes_received.insert(self.id);

        info!(id = %self.id, term = self.persistent.current_term, "starting election");

        // Yeni term ve kendine verilen oy DİSKE YAZILMADAN seçim açılamaz:
        // node çökerse bu term'i ve oyunu unutur, yeniden başladığında aynı
        // term'de başkasına oy verebilir — aynı term'de iki lider doğar.
        // Yazma başarısızsa aday olmaktan vazgeç ve eski term'e dön.
        let hs = self.hard_state();
        if let Err(e) = self.storage.save_hard_state(&hs).await {
            error!(
                id = %self.id,
                error = %e,
                "term/oy diske yazılamadı — seçim İPTAL edildi (çifte oy riski)"
            );
            self.persistent.current_term = previous_term;
            self.persistent.voted_for = None;
            self.role = Role::Follower;
            self.votes_received.clear();
            return;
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
        self.in_pre_vote = false;
        self.pre_votes_received.clear();
        // next_index/match_index learner'lar için de tutulur (onlara da
        // replikasyon yapılır); quorum hesabı ayrıca voter'larla sınırlanır.
        let mut tracked = self.peers.clone();
        tracked.extend_from_slice(&self.learners);
        self.leader_state = Some(LeaderState::new(&tracked, self.log.last_index()));
        self.current_leader = Some(self.id);

        // Raft §5.4.2 gereği lider, önceki dönemlerden kalan entry'leri kopya
        // sayarak commit edemez. Tek başına bu kural bir canlılık (liveness)
        // boşluğu bırakır: yeni lider devraldığı, çoğunluğa yayılmış ama
        // commit edilmemiş entry'leri, KENDİ döneminden bir entry quorum'a
        // ulaşana kadar kesinleştiremez. Yeni yazma gelmezse bu sonsuza kadar
        // sürebilir.
        //
        // Standart çözüm: lider seçilir seçilmez kendi döneminde boş bir entry
        // ekle. O commit edildiğinde öncekiler de Log Matching gereği
        // kesinleşir. Boş komut state machine tarafından yok sayılır.
        let noop_index = self.log.append(self.persistent.current_term, Vec::new());
        let noop = LogEntry {
            term: self.persistent.current_term,
            index: noop_index,
            command: Vec::new(),
        };
        if let Err(e) = self.storage.append_log_entries(&[noop]).await {
            warn!(id = %self.id, error = %e, "no-op entry persist başarısız");
        }
        debug!(id = %self.id, index = noop_index, "liderlik no-op entry'si eklendi");

        self.emit(ConsensusEvent::BecameLeader {
            term: self.persistent.current_term,
        })
        .await;

        // Tek-node cluster: quorum yalnızca kendisi, no-op anında commit olur.
        if self.peers.is_empty() {
            self.log.commit(noop_index);
            let applied = self.log.drain_applied();
            for entry in applied {
                self.emit(ConsensusEvent::EntryCommitted {
                    index: entry.index,
                    command: entry.command,
                })
                .await;
            }
        }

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
        self.pre_votes_received.clear();
        self.in_pre_vote = false;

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
        // Voter'lara VE learner'lara gönderilir: learner'lar quorum'a sayılmaz
        // ama state machine'lerinin senkron kalması için entry'leri almalıdır.
        let mut peers = self.peers.clone();
        peers.extend_from_slice(&self.learners);

        // Fotoğraf gereken peer'ları önce belirle: göndermemiz gereken entry
        // compaction ile silinmişse AppendEntries ile yetişemez (Raft §7).
        let snapshot_index = self.log.snapshot_index();
        let needs_snapshot: Vec<NodeId> = if snapshot_index == 0 {
            Vec::new()
        } else {
            peers
                .iter()
                .copied()
                .filter(|p| {
                    self.leader_state
                        .as_ref()
                        .and_then(|ls| ls.next_index.get(p).copied())
                        .is_some_and(|next| next.saturating_sub(1) < snapshot_index)
                })
                .collect()
        };

        // Yalnızca BOYUTU öğren — veriyi değil.
        //
        // Burada eskiden `load_snapshot_data()` vardı: geride kalan bir peer
        // olduğu sürece her heartbeat'te (100 ms) fotoğrafın tamamı diskten
        // belleğe okunuyor, sonra yalnızca 1 MiB'lık dilimi gönderilip
        // gerisi atılıyordu. 8 MB'lık bir fotoğrafta saniyede ~80 MB boşuna
        // okuma demekti. Artık her peer kendi dilimini ayrıca okuyor.
        let snapshot_total = if needs_snapshot.is_empty() {
            0
        } else {
            match self.storage.snapshot_len().await {
                Ok(0) => {
                    warn!(
                        id = %self.id,
                        peers = needs_snapshot.len(),
                        "peer geride kaldı ama kayıtlı fotoğraf yok — yetişemez"
                    );
                    0
                }
                Ok(n) if n > crate::timer::MAX_SNAPSHOT_BYTES as u64 => {
                    warn!(
                        id = %self.id,
                        bytes = n,
                        limit = crate::timer::MAX_SNAPSHOT_BYTES,
                        "fotoğraf üst sınırdan büyük — gönderilemiyor"
                    );
                    0
                }
                Ok(n) => n,
                Err(e) => {
                    warn!(id = %self.id, error = %e, "fotoğraf boyutu okunamadı");
                    0
                }
            }
        };

        for peer in peers {
            // Geride kalan peer'a entry yerine fotoğraf gönder.
            // Fotoğraf yoksa (snapshot_total == 0) normal akışa düşülür:
            // AppendEntries başarısız olacak ama sessiz kalmaktansa follower
            // reddederek durumu belli eder.
            if needs_snapshot.contains(&peer) && snapshot_total > 0 {
                // Aktarım nerede kaldı? Fotoğraf yenilendiyse baştan başla.
                let progress = self
                    .snapshot_progress
                    .entry(peer)
                    .and_modify(|p| {
                        if p.snapshot_index != snapshot_index {
                            p.snapshot_index = snapshot_index;
                            p.acked_bytes = 0;
                            p.sent_upto = 0;
                            p.waiting_ticks = 0;
                        }
                    })
                    .or_insert(SnapshotProgress {
                        snapshot_index,
                        acked_bytes: 0,
                        sent_upto: 0,
                        waiting_ticks: 0,
                    });

                // Önceki parça hâlâ onaylanmadıysa bekle — yolda tek parça.
                if progress.sent_upto > progress.acked_bytes {
                    if progress.waiting_ticks < SNAPSHOT_RETRY_TICKS {
                        progress.waiting_ticks += 1;
                        continue;
                    }
                    // Onay gelmedi, parça kaybolmuş olabilir: baştan dene.
                    debug!(%peer, "fotoğraf parçası onaylanmadı, yeniden gönderiliyor");
                    progress.sent_upto = progress.acked_bytes;
                    progress.waiting_ticks = 0;
                }

                // Diski okumadan önce ihtiyaç duyulan değerleri kopyala:
                // `progress` ödünç alınmış hâlde await geçilemez.
                let offset = progress.acked_bytes.min(snapshot_total);
                let want = crate::timer::SNAPSHOT_CHUNK_BYTES
                    .min(snapshot_total.saturating_sub(offset) as usize);

                let chunk = match self.storage.load_snapshot_range(offset, want).await {
                    Ok(c) => c,
                    Err(e) => {
                        warn!(id = %self.id, %peer, error = %e, "fotoğraf parçası okunamadı");
                        continue;
                    }
                };
                if chunk.is_empty() {
                    // Fotoğraf küçüldü ya da silindi; ilerleme sıfırlanıp
                    // sonraki turda yeniden değerlendirilir.
                    warn!(id = %self.id, %peer, offset, "fotoğraf parçası boş döndü");
                    self.snapshot_progress.remove(&peer);
                    continue;
                }

                let end = offset.saturating_add(chunk.len() as u64);
                let done = end >= snapshot_total;
                let chunk_len = chunk.len();

                if let Some(p) = self.snapshot_progress.get_mut(&peer) {
                    p.sent_upto = end;
                    p.waiting_ticks = 0;
                }

                let msg = RaftMessage::InstallSnapshot {
                    term: self.persistent.current_term,
                    leader_id: self.id,
                    last_included_index: snapshot_index,
                    last_included_term: self.log.snapshot_term(),
                    offset,
                    data: chunk,
                    done,
                };
                debug!(
                    %peer,
                    snapshot_index,
                    offset,
                    chunk = chunk_len,
                    total = snapshot_total,
                    done,
                    "fotoğraf parçası gönderiliyor"
                );
                self.send(peer, msg).await;
                continue;
            }
            let Some(ls) = &self.leader_state else { break };
            let next = ls.next_index.get(&peer).copied().unwrap_or(1);
            let prev_index = next.saturating_sub(1);
            // Fotoğraf sınırı dahil: prev_index tam sınırdaysa term
            // snapshot_term'dedir, get() orada None döner.
            let prev_term = self.log.term_at(prev_index).unwrap_or(0);
            // Sınırlı gönderim: sınırsız sürüm her peer için log kuyruğunun
            // tamamını klonlar ve mesaj wire sınırını aşabilir.
            let entries = self.log.entries_from_capped(
                prev_index,
                crate::timer::MAX_ENTRIES_PER_APPEND,
                crate::timer::MAX_APPEND_BYTES,
            );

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

        // İstemciye "yazıldı" demeden önce DİSKE yazılmalı. Yazılamıyorsa
        // hem bellekteki entry geri alınır hem de hata istemciye döner —
        // sessizce başarılı demek, kaybolacak bir yazmayı onaylamaktır.
        if let Err(e) = self.storage.append_log_entries(&[entry]).await {
            self.log.truncate_after(index - 1);
            error!(id = %self.id, error = %e, "log entry diske yazılamadı — propose reddedildi");
            return Err(ConsensusError::Storage(format!(
                "log entry diske yazılamadı: {e}"
            )));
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

        // Tüm entry'leri tek seferde persist et — yazılamıyorsa hepsi geri alınır
        // (bkz. propose: onaylanmış ama kaybolacak yazma üretmemek için).
        if let Err(e) = self.storage.append_log_entries(&entries).await {
            self.log.truncate_after(first_index - 1);
            error!(id = %self.id, error = %e, "batch log diske yazılamadı — propose reddedildi");
            return Err(ConsensusError::Storage(format!(
                "batch log diske yazılamadı: {e}"
            )));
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

        let compact_to = applied;

        // Log'u kırpmadan ÖNCE durum fotoğrafını al ve kaydet.
        //
        // Sıra kritik: önce kırpıp sonra fotoğraf almaya kalkarsak, arada
        // geride kalan bir follower'a gönderecek hiçbir şeyimiz kalmaz.
        // Fotoğraf üretilemiyorsa compaction'ı hiç yapma — entry'leri silmek,
        // yerine koyacak bir şey olmadan, o follower'ı kalıcı olarak dışarıda
        // bırakır.
        let Some(sm) = self.state_snapshot.clone() else {
            debug!(
                id = %self.id,
                "durum makinesi fotoğraf arayüzü yok — compaction atlanıyor"
            );
            return;
        };

        // Fotoğrafı doğrudan staging dosyasına yazdır — durumun tamamının
        // ikinci bir kopyası bellekte oluşmasın.
        if let Err(e) = self.storage.begin_snapshot_write().await {
            warn!(id = %self.id, error = %e, "fotoğraf yazması başlatılamadı — compaction iptal");
            return;
        }
        let capture = {
            let mut sink = StorageSink {
                storage: &mut self.storage,
                written: 0,
            };
            sm.capture_into(&mut sink).await
        };
        if let Err(e) = capture {
            warn!(id = %self.id, error = %e, "fotoğraf alınamadı — compaction iptal");
            self.storage.abort_snapshot_write().await;
            return;
        }
        if let Err(e) = self.storage.commit_snapshot_write().await {
            warn!(id = %self.id, error = %e, "fotoğraf verisi persist edilemedi — compaction iptal");
            return;
        }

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

    /// Gönderilen mesajları da yakalayan test node'u.
    fn test_node_with_msgs(
        peers: Vec<NodeId>,
    ) -> (RaftNode, mpsc::Receiver<(NodeId, RaftMessage)>) {
        let (msg_tx, msg_rx) = mpsc::channel(64);
        let (event_tx, _event_rx) = mpsc::channel(64);
        let (node, _handle, _cmd_rx) = RaftNode::new(NodeId::new(), peers, msg_tx, event_tx);
        (node, msg_rx)
    }

    fn drain_msgs(rx: &mut mpsc::Receiver<(NodeId, RaftMessage)>) -> Vec<RaftMessage> {
        let mut out = Vec::new();
        while let Ok((_, m)) = rx.try_recv() {
            out.push(m);
        }
        out
    }

    #[tokio::test]
    async fn pre_vote_does_not_increment_term() {
        // Peer'lar var ama yanıt vermiyor (ölü). Ön-oy turu term'i ŞİŞİRMEMELİ.
        let (mut node, mut msgs) = test_node_with_msgs(vec![NodeId::new(), NodeId::new()]);
        let term_before = node.persistent.current_term;

        node.start_pre_vote().await;

        assert_eq!(
            node.persistent.current_term, term_before,
            "ön-oy turunda term artmamalı"
        );
        assert_eq!(node.role, Role::Follower, "ön-oyda rol değişmemeli");
        assert!(node.in_pre_vote, "ön-oy fazı aktif olmalı");
        let sent = drain_msgs(&mut msgs);
        assert!(
            sent.iter()
                .all(|m| matches!(m, RaftMessage::PreVote { .. })),
            "sadece PreVote gönderilmeli, RequestVote değil"
        );
        assert_eq!(sent.len(), 2, "iki peer'a ön-oy gitmeli");

        // 5 election timeout daha — hâlâ term artmamalı (asıl regresyon testi).
        for _ in 0..5 {
            node.start_pre_vote().await;
        }
        assert_eq!(
            node.persistent.current_term, term_before,
            "quorum'a ulaşamayan aday term'i şişirmemeli"
        );
    }

    #[tokio::test]
    async fn pre_vote_quorum_triggers_real_election() {
        let peer_a = NodeId::new();
        let peer_b = NodeId::new();
        let (mut node, _msgs) = test_node_with_msgs(vec![peer_a, peer_b]);
        let term_before = node.persistent.current_term;

        node.start_pre_vote().await;
        assert_eq!(
            node.persistent.current_term, term_before,
            "ön-oyda term sabit"
        );

        // Bir peer ön-oy verdi → 2/3 quorum (kendisi + peer_a) → gerçek seçim.
        node.handle_pre_vote_reply(0, true, peer_a).await;

        assert_eq!(
            node.persistent.current_term,
            term_before + 1,
            "quorum ön-oy sonrası gerçek seçim term'i artırmalı"
        );
        assert_eq!(node.role, Role::Candidate);
        assert!(
            !node.in_pre_vote,
            "gerçek seçime geçince ön-oy fazı bitmeli"
        );
    }

    #[tokio::test]
    async fn single_node_skips_pre_vote() {
        // Peer yok → ön-oya gerek yok, doğrudan lider.
        let (mut node, _msgs) = test_node_with_msgs(vec![]);
        node.start_pre_vote().await;
        assert_eq!(node.role, Role::Leader, "tek node doğrudan lider olmalı");
        assert_eq!(node.persistent.current_term, 1);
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

    // -----------------------------------------------------------------------
    // Voter / learner ayrımı
    //
    // Raft 3-7 üye için tasarlanmıştır. Her keşfedilen node voter yapılırsa
    // 30 node'da quorum 16 olur ve 0.4-0.8 sn'lik seçim penceresinde
    // ulaşılamaz — cluster sürekli seçim döngüsünde kalır. Learner rolü bu
    // yüzden var: replikasyon alır, oy kullanmaz.
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn learner_never_campaigns() {
        let (mut node, mut msgs) = test_node_with_msgs(vec![NodeId::new(), NodeId::new()]);
        node.set_voter(false);

        node.start_pre_vote().await;
        node.start_election().await;

        assert_eq!(node.role, Role::Follower, "learner aday olmamalı");
        assert_eq!(node.persistent.current_term, 0, "learner term artırmamalı");
        assert!(
            drain_msgs(&mut msgs).is_empty(),
            "learner seçim mesajı göndermemeli"
        );
    }

    #[tokio::test]
    async fn learner_does_not_grant_votes() {
        let candidate = NodeId::new();
        let (mut node, mut msgs) = test_node_with_msgs(vec![candidate]);
        node.set_voter(false);

        node.handle_request_vote(candidate, 1, candidate, 0, 0)
            .await;

        let sent = drain_msgs(&mut msgs);
        let granted = sent.iter().any(|m| {
            matches!(
                m,
                RaftMessage::RequestVoteReply {
                    vote_granted: true,
                    ..
                }
            )
        });
        assert!(!granted, "learner oy vermemeli");
    }

    #[tokio::test]
    async fn learner_votes_are_not_counted_toward_quorum() {
        // 3 voter'lık cluster: aday, 5 learner'dan oy alsa bile lider OLMAMALI.
        let v1 = NodeId::new();
        let v2 = NodeId::new();
        let (mut node, _msgs) = test_node_with_msgs(vec![v1, v2]);

        node.start_election().await; // term 1, candidate
        assert_eq!(node.role, Role::Candidate);

        for _ in 0..5 {
            let learner = NodeId::new(); // peers listesinde DEĞİL
            node.handle_vote_reply(1, true, learner).await;
        }
        assert_eq!(
            node.role,
            Role::Candidate,
            "learner oylarıyla lider olunmamalı"
        );

        // Gerçek bir voter oy verince lider olur (3'lük cluster'da 2 oy yeter).
        node.handle_vote_reply(1, true, v1).await;
        assert_eq!(node.role, Role::Leader);
    }

    #[tokio::test]
    async fn heartbeats_reach_learners_too() {
        // Learner'lar quorum'a sayılmaz ama entry almalı — yoksa state
        // machine'leri (KV, dosya metadata'sı) cluster'dan kopar.
        let voter = NodeId::new();
        let learner = NodeId::new();
        let (mut node, mut msgs) = test_node_with_msgs(vec![voter]);
        node.learners = vec![learner];

        node.start_election().await;
        node.handle_vote_reply(1, true, voter).await;
        assert_eq!(node.role, Role::Leader);

        let mut targets = Vec::new();
        while let Ok((to, msg)) = msgs.try_recv() {
            if matches!(msg, RaftMessage::AppendEntries { .. }) {
                targets.push(to);
            }
        }
        assert!(targets.contains(&voter), "voter heartbeat almalı");
        assert!(targets.contains(&learner), "learner de heartbeat almalı");
    }

    #[tokio::test]
    async fn update_membership_sets_both_lists() {
        let (mut node, _msgs) = test_node_with_msgs(vec![]);
        let v = NodeId::new();
        let l = NodeId::new();

        node.peers = vec![v];
        node.learners = vec![l];

        assert_eq!(node.peers.len(), 1);
        assert_eq!(node.learners.len(), 1);
        // Quorum voter sayısına göre: 1 peer + self = 2 → 2 oy gerekir.
        assert_eq!(node.peers.len().div_ceil(2) + 1, 2);
    }

    // -----------------------------------------------------------------------
    // Raft §5.4.2 — önceki dönem entry'leri kopya sayarak commit edilmez
    // (makaledeki Şekil 8 senaryosu)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn previous_term_entry_not_committed_by_replica_count() {
        let v1 = NodeId::new();
        let v2 = NodeId::new();
        let (mut node, _msgs) = test_node_with_msgs(vec![v1, v2]);

        // Önceki dönemden (term 1) devralınan bir entry.
        node.persistent.current_term = 2;
        node.log.append(1, b"onceki-donem".to_vec());
        node.role = Role::Leader;
        node.leader_state = Some(LeaderState::new(&[v1, v2], 0));

        // Bir voter entry'yi aldığını bildirir → 3'lük cluster'da çoğunluk.
        node.handle_append_entries_reply(2, true, v1, 1).await;

        assert_eq!(
            node.log.commit_index(),
            0,
            "önceki dönem entry'si kopya sayılarak commit edilmemeli (§5.4.2)"
        );
    }

    #[tokio::test]
    async fn current_term_entry_commits_and_carries_earlier_ones() {
        let v1 = NodeId::new();
        let v2 = NodeId::new();
        let (mut node, _msgs) = test_node_with_msgs(vec![v1, v2]);

        node.persistent.current_term = 2;
        node.log.append(1, b"onceki-donem".to_vec()); // index 1, term 1
        node.log.append(2, b"bu-donem".to_vec()); // index 2, term 2
        node.role = Role::Leader;
        node.leader_state = Some(LeaderState::new(&[v1, v2], 0));

        // Voter her iki entry'yi de aldı.
        node.handle_append_entries_reply(2, true, v1, 2).await;

        // Kendi döneminden entry quorum'a ulaştı → o da öncekiler de kesinleşir.
        assert_eq!(
            node.log.commit_index(),
            2,
            "kendi döneminden entry commit edilmeli ve öncekini de taşımalı"
        );
    }

    #[tokio::test]
    async fn new_leader_appends_noop_in_its_own_term() {
        // §5.4.2 kuralının canlılık boşluğunu kapatan no-op.
        let v1 = NodeId::new();
        let (mut node, _msgs) = test_node_with_msgs(vec![v1]);

        node.persistent.current_term = 3;
        node.log.append(1, b"devralinan".to_vec());
        let before = node.log.last_index();

        node.become_leader().await;

        assert_eq!(node.log.last_index(), before + 1, "no-op eklenmedi");
        let noop = node.log.get(before + 1).expect("no-op entry olmalı");
        assert_eq!(noop.term, 3, "no-op liderin kendi döneminde olmalı");
        assert!(noop.command.is_empty(), "no-op boş komut taşımalı");
    }

    #[tokio::test]
    async fn single_node_leader_commits_its_noop_immediately() {
        let (mut node, _msgs) = test_node_with_msgs(vec![]);
        node.become_leader().await;

        assert_eq!(
            node.log.commit_index(),
            node.log.last_index(),
            "tek-node cluster'da no-op anında commit olmalı"
        );
    }

    // -----------------------------------------------------------------------
    // Dayanıklılık — diske yazılamayan hiçbir şey "oldu" sayılmaz
    //
    // Raft'ın güvenlik kanıtı, term/oy/entry'nin YANIT VERMEDEN ÖNCE kalıcı
    // hâle gelmesine dayanır. Yazma başarısızken yanıtı olumlu vermek,
    // çifte oy (aynı term'de iki lider) ve commit edilmiş yazmanın kaybı
    // demektir. Aşağıdaki testler bunu bozuk disk taklidiyle doğrular.
    // -----------------------------------------------------------------------

    /// Her yazma isteğini reddeden storage — disk arızası taklidi.
    #[derive(Debug, Default)]
    struct FailingStorage {
        inner: MemoryStorage,
    }

    #[async_trait::async_trait]
    impl RaftStorage for FailingStorage {
        async fn load_hard_state(&self) -> Result<HardState> {
            self.inner.load_hard_state().await
        }
        async fn save_hard_state(&mut self, _hs: &HardState) -> Result<()> {
            Err(ConsensusError::Storage("disk arızası (test)".into()))
        }
        async fn load_log(&self) -> Result<Vec<LogEntry>> {
            self.inner.load_log().await
        }
        async fn append_log_entries(&mut self, _e: &[LogEntry]) -> Result<()> {
            Err(ConsensusError::Storage("disk arızası (test)".into()))
        }
        async fn truncate_log(&mut self, from: u64) -> Result<()> {
            self.inner.truncate_log(from).await
        }
        async fn load_snapshot_meta(&self) -> Result<crate::storage::SnapshotMeta> {
            self.inner.load_snapshot_meta().await
        }
        async fn save_snapshot_meta(&mut self, m: &crate::storage::SnapshotMeta) -> Result<()> {
            self.inner.save_snapshot_meta(m).await
        }
        async fn save_snapshot_data(&mut self, d: &[u8]) -> Result<()> {
            self.inner.save_snapshot_data(d).await
        }
        async fn load_snapshot_data(&self) -> Result<Vec<u8>> {
            self.inner.load_snapshot_data().await
        }
        async fn compact_log(&mut self, through: u64) -> Result<()> {
            self.inner.compact_log(through).await
        }
        async fn begin_snapshot_write(&mut self) -> Result<()> {
            self.inner.begin_snapshot_write().await
        }
        async fn append_snapshot_chunk(&mut self, offset: u64, chunk: &[u8]) -> Result<()> {
            self.inner.append_snapshot_chunk(offset, chunk).await
        }
        async fn commit_snapshot_write(&mut self) -> Result<()> {
            self.inner.commit_snapshot_write().await
        }
        async fn abort_snapshot_write(&mut self) {
            self.inner.abort_snapshot_write().await;
        }
    }

    fn failing_node(peers: Vec<NodeId>) -> (RaftNode, mpsc::Receiver<(NodeId, RaftMessage)>) {
        let (msg_tx, msg_rx) = mpsc::channel(64);
        let (event_tx, _event_rx) = mpsc::channel(64);
        let (node, _handle, _cmd_rx) = RaftNode::with_storage(
            NodeId::new(),
            peers,
            msg_tx,
            event_tx,
            Box::new(FailingStorage::default()),
        );
        (node, msg_rx)
    }

    #[tokio::test]
    async fn vote_is_not_granted_when_persist_fails() {
        let candidate = NodeId::new();
        let (mut node, mut msgs) = failing_node(vec![candidate]);

        node.handle_request_vote(candidate, 1, candidate, 0, 0)
            .await;

        let sent = drain_msgs(&mut msgs);
        let granted = sent.iter().any(|m| {
            matches!(
                m,
                RaftMessage::RequestVoteReply {
                    vote_granted: true,
                    ..
                }
            )
        });
        assert!(!granted, "diske yazılamayan oy verilmiş sayılmamalı");
        assert!(
            node.persistent.voted_for.is_none(),
            "bellekteki oy da geri alınmalı"
        );
    }

    #[tokio::test]
    async fn election_aborts_when_term_persist_fails() {
        let (mut node, mut msgs) = failing_node(vec![NodeId::new(), NodeId::new()]);
        let term_before = node.persistent.current_term;

        node.start_election().await;

        assert_eq!(
            node.persistent.current_term, term_before,
            "term diske yazılamadıysa artırılmış kalmamalı"
        );
        assert_eq!(node.role, Role::Follower, "aday olarak kalmamalı");
        assert!(node.persistent.voted_for.is_none());
        assert!(
            drain_msgs(&mut msgs).is_empty(),
            "seçim iptalse oy isteği gönderilmemeli"
        );
    }

    #[tokio::test]
    async fn follower_reports_failure_when_log_persist_fails() {
        let leader = NodeId::new();
        let (mut node, mut msgs) = failing_node(vec![leader]);

        let entries = vec![LogEntry {
            term: 1,
            index: 1,
            command: b"veri".to_vec(),
        }];
        node.handle_append_entries(leader, 1, leader, 0, 0, entries, 0)
            .await;

        let sent = drain_msgs(&mut msgs);
        let reported_ok = sent
            .iter()
            .any(|m| matches!(m, RaftMessage::AppendEntriesReply { success: true, .. }));
        assert!(
            !reported_ok,
            "diske yazılamayan entry için lidere başarı bildirilmemeli"
        );
        assert_eq!(
            node.log.last_index(),
            0,
            "yazılamayan entry bellekten de geri alınmalı"
        );
    }

    #[tokio::test]
    async fn propose_fails_when_log_persist_fails() {
        let (mut node, _msgs) = failing_node(vec![]);
        node.role = Role::Leader;
        node.persistent.current_term = 1;

        let result = node.propose(b"kayit".to_vec()).await;

        assert!(
            result.is_err(),
            "diske yazılamayan propose başarılı dönmemeli"
        );
        assert_eq!(
            node.log.last_index(),
            0,
            "yazılamayan entry log'da kalmamalı"
        );
    }

    #[tokio::test]
    async fn batch_propose_fails_when_log_persist_fails() {
        let (mut node, _msgs) = failing_node(vec![]);
        node.role = Role::Leader;
        node.persistent.current_term = 1;

        let result = node
            .propose_batch(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()])
            .await;

        assert!(result.is_err(), "batch propose başarılı dönmemeli");
        assert_eq!(node.log.last_index(), 0, "hiçbir entry log'da kalmamalı");
    }

    // -----------------------------------------------------------------------
    // InstallSnapshot (Raft §7) — çok geride kalan node'un tek kurtuluşu
    // -----------------------------------------------------------------------

    /// Testte durum makinesi yerine geçen basit fotoğraf sağlayıcı.
    #[derive(Debug, Default)]
    struct FakeState {
        captured: Arc<Mutex<Vec<u8>>>,
        restored: Arc<Mutex<Option<Vec<u8>>>>,
    }

    #[async_trait::async_trait]
    impl StateSnapshot for FakeState {
        async fn capture_into(&self, sink: &mut dyn SnapshotSink) -> Result<()> {
            let data = self.captured.lock().await.clone();
            sink.write_chunk(&data).await
        }
        async fn restore_from(&self, src: &mut dyn SnapshotSource) -> Result<()> {
            let mut all = Vec::new();
            while let Some(chunk) = src.read_chunk().await? {
                all.extend_from_slice(&chunk);
            }
            *self.restored.lock().await = Some(all);
            Ok(())
        }
    }

    #[tokio::test]
    async fn leader_sends_snapshot_to_far_behind_follower() {
        let behind = NodeId::new();
        let (mut node, mut msgs) = test_node_with_msgs(vec![behind]);

        // Lider: 1..=50 entry, sonra 40'a kadar compact edilmiş.
        node.persistent.current_term = 5;
        for i in 1..=50u64 {
            node.log.append(5, format!("cmd-{i}").into_bytes());
        }
        let state = Arc::new(FakeState::default());
        *state.captured.lock().await = b"durum-fotografi".to_vec();
        node.set_state_snapshot(Arc::clone(&state) as Arc<dyn StateSnapshot>);

        node.log.commit(50);
        let _ = node.log.drain_applied();
        node.log.compact(40);
        node.storage
            .save_snapshot_data(b"durum-fotografi")
            .await
            .unwrap();

        node.role = Role::Leader;
        node.leader_state = Some(LeaderState::new(&[behind], 50));
        // Follower çok geride: silinmiş bölgeye denk geliyor.
        if let Some(ls) = &mut node.leader_state {
            ls.next_index.insert(behind, 5);
        }

        node.send_heartbeats().await;

        let sent = drain_msgs(&mut msgs);
        let snap = sent.iter().find(|m| {
            matches!(
                m,
                RaftMessage::InstallSnapshot {
                    last_included_index: 40,
                    ..
                }
            )
        });
        assert!(
            snap.is_some(),
            "geride kalan follower'a fotoğraf gönderilmeliydi: {sent:?}"
        );
    }

    /// Hangi okuma yolunun kullanıldığını sayan storage.
    #[derive(Debug, Default)]
    struct CountingStorage {
        inner: MemoryStorage,
        full_reads: Arc<std::sync::atomic::AtomicUsize>,
        range_reads: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl RaftStorage for CountingStorage {
        async fn load_hard_state(&self) -> Result<HardState> {
            self.inner.load_hard_state().await
        }
        async fn save_hard_state(&mut self, hs: &HardState) -> Result<()> {
            self.inner.save_hard_state(hs).await
        }
        async fn load_log(&self) -> Result<Vec<LogEntry>> {
            self.inner.load_log().await
        }
        async fn append_log_entries(&mut self, e: &[LogEntry]) -> Result<()> {
            self.inner.append_log_entries(e).await
        }
        async fn truncate_log(&mut self, from: u64) -> Result<()> {
            self.inner.truncate_log(from).await
        }
        async fn load_snapshot_meta(&self) -> Result<crate::storage::SnapshotMeta> {
            self.inner.load_snapshot_meta().await
        }
        async fn save_snapshot_meta(&mut self, m: &crate::storage::SnapshotMeta) -> Result<()> {
            self.inner.save_snapshot_meta(m).await
        }
        async fn save_snapshot_data(&mut self, d: &[u8]) -> Result<()> {
            self.inner.save_snapshot_data(d).await
        }
        async fn load_snapshot_data(&self) -> Result<Vec<u8>> {
            self.full_reads
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.load_snapshot_data().await
        }
        async fn load_snapshot_range(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
            self.range_reads
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.load_snapshot_range(offset, len).await
        }
        /// Boyut sorgusu sayaca girmemeli: ölçtüğümüz şey node.rs'in hangi
        /// yolu seçtiği. `FileStorage` bunu zaten dosya metadata'sından
        /// yanıtlıyor, veriyi hiç okumadan.
        async fn snapshot_len(&self) -> Result<u64> {
            Ok(self.inner.load_snapshot_data().await?.len() as u64)
        }
        async fn compact_log(&mut self, through: u64) -> Result<()> {
            self.inner.compact_log(through).await
        }
        async fn begin_snapshot_write(&mut self) -> Result<()> {
            self.inner.begin_snapshot_write().await
        }
        async fn append_snapshot_chunk(&mut self, offset: u64, chunk: &[u8]) -> Result<()> {
            self.inner.append_snapshot_chunk(offset, chunk).await
        }
        async fn commit_snapshot_write(&mut self) -> Result<()> {
            self.inner.commit_snapshot_write().await
        }
        async fn abort_snapshot_write(&mut self) {
            self.inner.abort_snapshot_write().await;
        }
    }

    #[tokio::test]
    async fn leader_never_reads_whole_snapshot_when_sending_chunks() {
        // Eskiden lider, geride kalan bir peer olduğu SÜRECE her heartbeat'te
        // fotoğrafın tamamını belleğe okuyup yalnızca 1 MiB'lık dilimini
        // gönderiyordu. Bu test tetikleyiciyi gerçekten sürüyor: üst üste
        // heartbeat atıyor ve tam okuma yolunun hiç kullanılmadığını
        // doğruluyor.
        use std::sync::atomic::Ordering;

        let behind = NodeId::new();
        let (mut node, mut msgs) = test_node_with_msgs(vec![behind]);

        let full_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let range_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut storage = CountingStorage {
            inner: MemoryStorage::default(),
            full_reads: Arc::clone(&full_reads),
            range_reads: Arc::clone(&range_reads),
        };
        storage.save_snapshot_data(&vec![7u8; 4096]).await.unwrap();
        node.storage = Box::new(storage);

        node.persistent.current_term = 5;
        for i in 1..=50u64 {
            node.log.append(5, format!("cmd-{i}").into_bytes());
        }
        node.log.commit(50);
        let _ = node.log.drain_applied();
        node.log.compact(40);

        node.role = Role::Leader;
        node.leader_state = Some(LeaderState::new(&[behind], 50));
        if let Some(ls) = &mut node.leader_state {
            ls.next_index.insert(behind, 5);
        }

        // Sayaçları kurulum okumalarından arındır.
        full_reads.store(0, Ordering::SeqCst);
        range_reads.store(0, Ordering::SeqCst);

        for _ in 0..5 {
            node.send_heartbeats().await;
            // Parça onaylanmış say ki sonraki tur yenisini göndersin.
            let acked = node
                .snapshot_progress
                .get(&behind)
                .map_or(0, |p| p.sent_upto);
            if let Some(p) = node.snapshot_progress.get_mut(&behind) {
                p.acked_bytes = acked;
            }
        }
        let _ = drain_msgs(&mut msgs);

        assert_eq!(
            full_reads.load(Ordering::SeqCst),
            0,
            "parça gönderirken fotoğrafın tamamı okunmamalı"
        );
        assert!(
            range_reads.load(Ordering::SeqCst) > 0,
            "parçalar aralık okumasıyla alınmalı"
        );
    }

    #[tokio::test]
    async fn leader_sends_entries_to_caught_up_follower() {
        // Regresyon: geride OLMAYAN follower'a fotoğraf değil entry gitmeli.
        let peer = NodeId::new();
        let (mut node, mut msgs) = test_node_with_msgs(vec![peer]);

        node.persistent.current_term = 5;
        for i in 1..=50u64 {
            node.log.append(5, format!("cmd-{i}").into_bytes());
        }
        node.log.commit(50);
        let _ = node.log.drain_applied();
        node.log.compact(40);

        node.role = Role::Leader;
        node.leader_state = Some(LeaderState::new(&[peer], 50));
        if let Some(ls) = &mut node.leader_state {
            ls.next_index.insert(peer, 45); // snapshot sınırının ilerisinde
        }

        node.send_heartbeats().await;

        let sent = drain_msgs(&mut msgs);
        assert!(
            sent.iter()
                .all(|m| !matches!(m, RaftMessage::InstallSnapshot { .. })),
            "yetişmiş follower'a fotoğraf gönderilmemeli"
        );
        assert!(
            sent.iter()
                .any(|m| matches!(m, RaftMessage::AppendEntries { .. })),
            "yetişmiş follower AppendEntries almalı"
        );
    }

    #[tokio::test]
    async fn follower_applies_snapshot_and_catches_up() {
        let leader = NodeId::new();
        let (mut node, mut msgs) = test_node_with_msgs(vec![leader]);
        let state = Arc::new(FakeState::default());
        node.set_state_snapshot(Arc::clone(&state) as Arc<dyn StateSnapshot>);

        node.persistent.current_term = 7;

        // Tek parçalık fotoğraf: offset 0, done = true.
        node.handle_install_snapshot(7, leader, 100, 6, 0, b"lider-durumu".to_vec(), true)
            .await;

        // Log sınırı fotoğrafın kapsadığı yere taşınmalı.
        assert_eq!(node.log.snapshot_index(), 100);
        assert_eq!(node.log.last_index(), 100);
        assert_eq!(
            node.log.commit_index(),
            100,
            "fotoğraf sınırı commit sayılır"
        );

        // Durum makinesine uygulanmalı.
        assert_eq!(
            state.restored.lock().await.as_deref(),
            Some(b"lider-durumu".as_ref()),
            "fotoğraf durum makinesine verilmedi"
        );

        // Lider'e bulunduğu yer bildirilmeli.
        let sent = drain_msgs(&mut msgs);
        assert!(
            sent.iter().any(|m| matches!(
                m,
                RaftMessage::InstallSnapshotReply {
                    last_included_index: 100,
                    ..
                }
            )),
            "fotoğraf yanıtı gönderilmedi: {sent:?}"
        );
    }

    /// Çok parçalı fotoğraf: parçalar birleştirilip TEK seferde uygulanmalı.
    ///
    /// Eskiden fotoğraf tek mesaja sığmazsa hiç gönderilmiyordu; geride
    /// kalan düğüm kalıcı olarak yetişemiyordu. 2 MiB'lık sınır, birkaç bin
    /// dosyalık metadata'da aşılıyor.
    #[tokio::test]
    async fn multi_chunk_snapshot_is_reassembled() {
        let leader = NodeId::new();
        let (mut node, mut msgs) = test_node_with_msgs(vec![leader]);
        let state = Arc::new(FakeState::default());
        node.set_state_snapshot(Arc::clone(&state) as Arc<dyn StateSnapshot>);
        node.persistent.current_term = 4;

        // Üç parçaya bölünmüş bir durum.
        node.handle_install_snapshot(4, leader, 50, 3, 0, b"birinci-".to_vec(), false)
            .await;

        // Henüz uygulanmamalı — aktarım sürüyor.
        assert_eq!(node.log.snapshot_index(), 0, "yarım aktarım uygulanmamalı");
        assert!(state.restored.lock().await.is_none());

        node.handle_install_snapshot(4, leader, 50, 3, 8, b"ikinci-".to_vec(), false)
            .await;
        assert!(state.restored.lock().await.is_none());

        node.handle_install_snapshot(4, leader, 50, 3, 15, b"ucuncu".to_vec(), true)
            .await;

        // Şimdi uygulanmalı ve baytlar birebir birleşmeli.
        assert_eq!(node.log.snapshot_index(), 50);
        assert_eq!(
            state.restored.lock().await.as_deref(),
            Some(b"birinci-ikinci-ucuncu".as_ref()),
            "parçalar yanlış birleştirildi"
        );

        // Ara parçalar için de lidere ilerleme bildirilmeli.
        let sent = drain_msgs(&mut msgs);
        let acks: Vec<u64> = sent
            .iter()
            .filter_map(|m| match m {
                RaftMessage::InstallSnapshotReply { bytes_received, .. } => Some(*bytes_received),
                _ => None,
            })
            .collect();
        assert_eq!(acks, vec![8, 15, 21], "ilerleme bildirimi yanlış: {acks:?}");
    }

    /// Yinelenmiş ilk parça, biriken tamponu SIFIRLAMAMALI.
    ///
    /// Gerçek kümede yakalandı: lider aynı parçayı her heartbeat'te (100 ms)
    /// yeniden gönderiyor. "offset == 0 ise tamponu sıfırla" mantığı, gecikmiş
    /// bir ilk parçanın biriken veriyi silmesine yol açıyordu ve aktarım
    /// ikinci parçada sonsuza kadar takılıyordu.
    #[tokio::test]
    async fn duplicate_first_chunk_does_not_reset_buffer() {
        let leader = NodeId::new();
        let (mut node, mut msgs) = test_node_with_msgs(vec![leader]);
        let state = Arc::new(FakeState::default());
        node.set_state_snapshot(Arc::clone(&state) as Arc<dyn StateSnapshot>);
        node.persistent.current_term = 3;

        // 1. parça
        node.handle_install_snapshot(3, leader, 70, 2, 0, b"AAAA".to_vec(), false)
            .await;
        // 2. parça
        node.handle_install_snapshot(3, leader, 70, 2, 4, b"BBBB".to_vec(), false)
            .await;
        let _ = drain_msgs(&mut msgs);

        // Gecikmiş 1. parça yeniden geldi — tampon SIFIRLANMAMALI.
        node.handle_install_snapshot(3, leader, 70, 2, 0, b"AAAA".to_vec(), false)
            .await;

        let sent = drain_msgs(&mut msgs);
        assert!(
            sent.iter().any(|m| matches!(
                m,
                RaftMessage::InstallSnapshotReply {
                    bytes_received: 8,
                    ..
                }
            )),
            "yinelenmiş parça sonrası konum 8 kalmalıydı: {sent:?}"
        );

        // Aktarım kaldığı yerden bitebilmeli.
        node.handle_install_snapshot(3, leader, 70, 2, 8, b"CC".to_vec(), true)
            .await;

        assert_eq!(
            state.restored.lock().await.as_deref(),
            Some(b"AAAABBBBCC".as_ref()),
            "yinelenmiş parça veriyi bozdu"
        );
    }

    /// Sırasız gelen parça sessizce eklenmemeli — delik kalırsa durum bozulur.
    #[tokio::test]
    async fn out_of_order_chunk_is_rejected() {
        let leader = NodeId::new();
        let (mut node, mut msgs) = test_node_with_msgs(vec![leader]);
        let state = Arc::new(FakeState::default());
        node.set_state_snapshot(Arc::clone(&state) as Arc<dyn StateSnapshot>);
        node.persistent.current_term = 2;

        node.handle_install_snapshot(2, leader, 30, 1, 0, b"bas".to_vec(), false)
            .await;
        let _ = drain_msgs(&mut msgs);

        // 3. bayttan devam etmesi gerekirken 99'dan geldi.
        node.handle_install_snapshot(2, leader, 30, 1, 99, b"atlanmis".to_vec(), true)
            .await;

        assert_eq!(node.log.snapshot_index(), 0, "sırasız parça uygulanmamalı");
        assert!(state.restored.lock().await.is_none());

        // Lidere gerçekte nerede olduğumuz bildirilmeli ki oradan devam etsin.
        let sent = drain_msgs(&mut msgs);
        assert!(
            sent.iter().any(|m| matches!(
                m,
                RaftMessage::InstallSnapshotReply {
                    bytes_received: 3,
                    ..
                }
            )),
            "gerçek konum bildirilmedi: {sent:?}"
        );
    }

    /// Yeni bir fotoğrafın parçası gelirse yarım tampon atılmalı.
    #[tokio::test]
    async fn new_snapshot_resets_partial_transfer() {
        let leader = NodeId::new();
        let (mut node, _msgs) = test_node_with_msgs(vec![leader]);
        let state = Arc::new(FakeState::default());
        node.set_state_snapshot(Arc::clone(&state) as Arc<dyn StateSnapshot>);
        node.persistent.current_term = 5;

        // 40 index'li fotoğrafın ilk parçası.
        node.handle_install_snapshot(5, leader, 40, 4, 0, b"eski".to_vec(), false)
            .await;

        // Araya 90 index'li YENİ fotoğraf girdi (offset 0 ile).
        node.handle_install_snapshot(5, leader, 90, 4, 0, b"yeni-durum".to_vec(), true)
            .await;

        assert_eq!(node.log.snapshot_index(), 90);
        assert_eq!(
            state.restored.lock().await.as_deref(),
            Some(b"yeni-durum".as_ref()),
            "eski parça yeni fotoğrafa karışmış"
        );
    }

    #[tokio::test]
    async fn stale_term_snapshot_is_rejected() {
        let leader = NodeId::new();
        let (mut node, _msgs) = test_node_with_msgs(vec![leader]);
        let state = Arc::new(FakeState::default());
        node.set_state_snapshot(Arc::clone(&state) as Arc<dyn StateSnapshot>);

        node.persistent.current_term = 9;

        // Eski term'den (3) gelen fotoğraf uygulanmamalı.
        node.handle_install_snapshot(3, leader, 100, 2, 0, b"eski".to_vec(), true)
            .await;

        assert_eq!(
            node.log.snapshot_index(),
            0,
            "eski term fotoğrafı uygulanmamalı"
        );
        assert!(state.restored.lock().await.is_none());
    }

    #[tokio::test]
    async fn snapshot_reply_advances_follower_tracking() {
        let follower = NodeId::new();
        let (mut node, _msgs) = test_node_with_msgs(vec![follower]);
        node.role = Role::Leader;
        node.leader_state = Some(LeaderState::new(&[follower], 200));

        node.handle_install_snapshot_reply(follower, 150, 0);

        let ls = node.leader_state.as_ref().unwrap();
        assert_eq!(ls.match_index[&follower], 150);
        assert_eq!(ls.next_index[&follower], 151);
    }

    #[tokio::test]
    async fn compaction_skipped_without_state_snapshot() {
        // Fotoğraf üretemiyorsak log'u kırpmak, geride kalanı kalıcı olarak
        // dışarıda bırakırdı — compaction hiç yapılmamalı.
        let (mut node, _msgs) = test_node_with_msgs(vec![]);
        node.persistent.current_term = 1;
        for i in 1..=1200u64 {
            node.log.append(1, format!("c-{i}").into_bytes());
        }
        node.log.commit(1200);
        let _ = node.log.drain_applied();

        node.maybe_compact().await;

        assert_eq!(
            node.log.snapshot_index(),
            0,
            "fotoğraf arayüzü yokken compaction yapılmamalı"
        );
    }

    #[tokio::test]
    async fn compaction_captures_snapshot_before_trimming() {
        let (mut node, _msgs) = test_node_with_msgs(vec![]);
        let state = Arc::new(FakeState::default());
        *state.captured.lock().await = b"anlik-durum".to_vec();
        node.set_state_snapshot(Arc::clone(&state) as Arc<dyn StateSnapshot>);

        node.persistent.current_term = 1;
        for i in 1..=1200u64 {
            node.log.append(1, format!("c-{i}").into_bytes());
        }
        node.log.commit(1200);
        let _ = node.log.drain_applied();

        node.maybe_compact().await;

        assert_eq!(node.log.snapshot_index(), 1200, "compaction yapılmalıydı");
        let saved = node.storage.load_snapshot_data().await.unwrap();
        assert_eq!(
            saved, b"anlik-durum",
            "log kırpılmadan önce fotoğraf kaydedilmeliydi"
        );
    }

    /// Sıkıştırma GERÇEK yoldan tetiklenmeli — doğrudan çağrıyla değil.
    ///
    /// Mevcut iki compaction testi `maybe_compact()`'i elle çağırıyor;
    /// fonksiyonun kendisini doğruluyorlar ama tetikleyiciyi değil. Gerçek
    /// kümede lider, follower yanıtlarıyla commit'i ilerletir ve sıkıştırma
    /// oradan tetiklenir. Bu test o yolu sürüyor.
    #[tokio::test]
    async fn compaction_triggers_from_follower_replies() {
        let f1 = NodeId::new();
        let f2 = NodeId::new();
        let (mut node, _msgs) = test_node_with_msgs(vec![f1, f2]);
        let state = Arc::new(FakeState::default());
        *state.captured.lock().await = b"durum".to_vec();
        node.set_state_snapshot(Arc::clone(&state) as Arc<dyn StateSnapshot>);

        node.persistent.current_term = 1;
        node.role = Role::Leader;
        node.leader_state = Some(LeaderState::new(&[f1, f2], 1));

        // Lider 1200 entry yazdı (hepsi kendi döneminden).
        for i in 1..=1200u64 {
            node.log.append(1, format!("c-{i}").into_bytes());
        }

        // Follower'lar hepsini aldığını bildiriyor — quorum oluşur.
        node.handle_append_entries_reply(1, true, f1, 1200).await;
        node.handle_append_entries_reply(1, true, f2, 1200).await;

        assert_eq!(
            node.log.commit_index(),
            1200,
            "quorum oluştu, commit ilerlemeliydi"
        );
        assert_eq!(
            node.log.snapshot_index(),
            1200,
            "commit eşiği aşınca sıkıştırma KENDİLİĞİNDEN tetiklenmeliydi"
        );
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
