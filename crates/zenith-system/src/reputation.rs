//! Node reputation sistemi.
//!
//! Her peer node için 0.0–1.0 arası skor tutulur.
//! Başarısız transferler, timeout ve shard kayıpları skoru düşürür.
//! Zaman geçtikçe skor otomatik olarak recover edilir.
//!
//! # Skor Eşikleri
//! - GOOD: 0.7 – 1.0
//! - DEGRADED: 0.4 – 0.7 → yeni görev verilmez
//! - SUSPENDED: 0.2 – 0.4 → 5 dakika ban
//! - BANNED: 0.0 – 0.2 → manuel müdahale gerekir

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{watch, RwLock};
use tracing::{debug, info, warn};
use zenith_core::NodeId;

// ---------------------------------------------------------------------------
// Sabitler
// ---------------------------------------------------------------------------

/// Başlangıç skoru — yeni node'lar tam güvenilir kabul edilir.
pub const INITIAL_SCORE: f64 = 1.0;

/// Başarısız transfer cezası.
pub const PENALTY_TRANSFER_FAILED: f64 = 0.10;
/// Timeout cezası.
pub const PENALTY_TIMEOUT: f64 = 0.12;
/// Shard kaybı cezası.
pub const PENALTY_SHARD_LOST: f64 = 0.15;

/// Recovery aralığı (saniye).
pub const RECOVERY_INTERVAL_SECS: u64 = 300;
/// Her recovery aralığında artış miktarı.
pub const RECOVERY_AMOUNT: f64 = 0.02;

/// DEGRADED eşiği — bu değerin altı degraded.
pub const THRESHOLD_DEGRADED: f64 = 0.7;
/// SUSPENDED eşiği — bu değerin altı suspended.
pub const THRESHOLD_SUSPENDED: f64 = 0.4;
/// BANNED eşiği — bu değerin altı banned.
pub const THRESHOLD_BANNED: f64 = 0.2;

/// SUSPENDED durumunda geçici ban süresi.
pub const SUSPEND_BAN_DURATION: Duration = Duration::from_secs(300);

// ---------------------------------------------------------------------------
// ReputationStatus
// ---------------------------------------------------------------------------

/// Node'un mevcut reputation durumu.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReputationStatus {
    /// Skor ≥ THRESHOLD_DEGRADED — tam güvenilir.
    Good,
    /// THRESHOLD_SUSPENDED ≤ skor < THRESHOLD_DEGRADED — yeni görev verilmez.
    Degraded,
    /// THRESHOLD_BANNED ≤ skor < THRESHOLD_SUSPENDED — 5dk geçici ban.
    Suspended,
    /// Skor < THRESHOLD_BANNED — manuel müdahale gerekir.
    Banned,
}

impl ReputationStatus {
    #[must_use]
    pub fn from_score(score: f64) -> Self {
        if score >= THRESHOLD_DEGRADED {
            Self::Good
        } else if score >= THRESHOLD_SUSPENDED {
            Self::Degraded
        } else if score >= THRESHOLD_BANNED {
            Self::Suspended
        } else {
            Self::Banned
        }
    }

    /// Yeni görev atanabilir mi?
    #[must_use]
    pub fn can_accept_tasks(&self) -> bool {
        *self == Self::Good
    }

    /// Herhangi bir bağlantıya izin var mı?
    #[must_use]
    pub fn is_reachable(&self) -> bool {
        *self != Self::Banned
    }
}

impl std::fmt::Display for ReputationStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Good => write!(f, "GOOD"),
            Self::Degraded => write!(f, "DEGRADED"),
            Self::Suspended => write!(f, "SUSPENDED"),
            Self::Banned => write!(f, "BANNED"),
        }
    }
}

// ---------------------------------------------------------------------------
// NodeReputation — tek node kaydı
// ---------------------------------------------------------------------------

/// Tek bir peer node'un reputation kaydı.
#[derive(Debug, Clone)]
pub struct NodeReputation {
    pub node_id: NodeId,
    /// Mevcut skor — [0.0, 1.0] aralığında.
    pub score: f64,
    /// Son recovery zamanı.
    pub last_recovery: Instant,
    /// Eğer SUSPENDED ise ban bitiş zamanı.
    pub ban_until: Option<Instant>,
    /// Toplam başarısız transfer sayısı.
    pub failed_transfers: u64,
    /// Toplam timeout sayısı.
    pub timeouts: u64,
    /// Toplam shard kaybı sayısı.
    pub shard_losses: u64,
}

impl NodeReputation {
    fn new(node_id: NodeId) -> Self {
        Self {
            node_id,
            score: INITIAL_SCORE,
            last_recovery: Instant::now(),
            ban_until: None,
            failed_transfers: 0,
            timeouts: 0,
            shard_losses: 0,
        }
    }

    /// Mevcut durumu döner.
    #[must_use]
    pub fn status(&self) -> ReputationStatus {
        // Ban süresi devam ediyor mu?
        if let Some(ban_until) = self.ban_until {
            if Instant::now() < ban_until {
                return ReputationStatus::Suspended;
            }
        }
        ReputationStatus::from_score(self.score)
    }

    /// Şu an ban altında mı?
    #[must_use]
    pub fn is_banned_now(&self) -> bool {
        self.ban_until.is_some_and(|until| Instant::now() < until)
    }

    fn apply_penalty(&mut self, amount: f64) {
        self.score = (self.score - amount).max(0.0);

        // SUSPENDED eşiğine düştüyse geçici ban uygula.
        if self.score < THRESHOLD_SUSPENDED && self.ban_until.is_none() {
            let until = Instant::now() + SUSPEND_BAN_DURATION;
            self.ban_until = Some(until);
            warn!(
                node_id = %self.node_id,
                score = self.score,
                "node SUSPENDED — 5dk ban uygulandı"
            );
        }

        if self.score < THRESHOLD_BANNED {
            warn!(
                node_id = %self.node_id,
                score = self.score,
                "node BANNED — manuel müdahale gerekiyor"
            );
        }
    }

    fn apply_recovery(&mut self) {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_recovery);
        let intervals = elapsed.as_secs() / RECOVERY_INTERVAL_SECS;

        if intervals > 0 {
            let gain = RECOVERY_AMOUNT * intervals as f64;
            let old_score = self.score;
            self.score = (self.score + gain).min(1.0);
            self.last_recovery = now;

            // Ban süresi bittiyse temizle.
            if let Some(ban_until) = self.ban_until {
                if now >= ban_until {
                    self.ban_until = None;
                }
            }

            if self.score > old_score {
                debug!(
                    node_id = %self.node_id,
                    old = old_score,
                    new = self.score,
                    intervals,
                    "reputation recovery"
                );
            }
        }
    }
}

// ---------------------------------------------------------------------------
// ReputationStore — tüm node'ların kaydı
// ---------------------------------------------------------------------------

/// Thread-safe reputation deposu.
#[derive(Debug, Default)]
pub struct ReputationStore {
    entries: RwLock<HashMap<NodeId, NodeReputation>>,
}

impl ReputationStore {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Node kaydı yoksa oluşturur.
    async fn ensure(&self, node_id: NodeId) {
        let has = self.entries.read().await.contains_key(&node_id);
        if !has {
            self.entries
                .write()
                .await
                .insert(node_id, NodeReputation::new(node_id));
        }
    }

    /// Başarısız transfer cezası uygular.
    pub async fn record_transfer_failed(&self, node_id: NodeId) {
        self.ensure(node_id).await;
        let mut map = self.entries.write().await;
        if let Some(rep) = map.get_mut(&node_id) {
            rep.failed_transfers += 1;
            rep.apply_penalty(PENALTY_TRANSFER_FAILED);
            info!(
                %node_id,
                score = rep.score,
                status = %rep.status(),
                "transfer başarısız → reputation düştü"
            );
        }
    }

    /// Timeout cezası uygular.
    pub async fn record_timeout(&self, node_id: NodeId) {
        self.ensure(node_id).await;
        let mut map = self.entries.write().await;
        if let Some(rep) = map.get_mut(&node_id) {
            rep.timeouts += 1;
            rep.apply_penalty(PENALTY_TIMEOUT);
            info!(
                %node_id,
                score = rep.score,
                status = %rep.status(),
                "timeout → reputation düştü"
            );
        }
    }

    /// Shard kaybı cezası uygular.
    pub async fn record_shard_lost(&self, node_id: NodeId) {
        self.ensure(node_id).await;
        let mut map = self.entries.write().await;
        if let Some(rep) = map.get_mut(&node_id) {
            rep.shard_losses += 1;
            rep.apply_penalty(PENALTY_SHARD_LOST);
            info!(
                %node_id,
                score = rep.score,
                status = %rep.status(),
                "shard kaybı → reputation düştü"
            );
        }
    }

    /// Tüm kayıtlarda recovery uygular.
    pub async fn apply_recovery_all(&self) {
        let mut map = self.entries.write().await;
        for rep in map.values_mut() {
            rep.apply_recovery();
        }
    }

    /// Node'un mevcut reputation durumunu döner.
    pub async fn status(&self, node_id: NodeId) -> ReputationStatus {
        let map = self.entries.read().await;
        map.get(&node_id)
            .map(|r| r.status())
            .unwrap_or(ReputationStatus::Good) // Bilinmeyen node = güvenilir say
    }

    /// Node'un skorunu döner. Kayıt yoksa INITIAL_SCORE.
    pub async fn score(&self, node_id: NodeId) -> f64 {
        let map = self.entries.read().await;
        map.get(&node_id).map(|r| r.score).unwrap_or(INITIAL_SCORE)
    }

    /// Yeni görev kabul edebilir mi?
    pub async fn can_accept_tasks(&self, node_id: NodeId) -> bool {
        self.status(node_id).await.can_accept_tasks()
    }

    /// Tüm kayıtların snapshotını döner.
    pub async fn snapshot(&self) -> Vec<NodeReputation> {
        self.entries.read().await.values().cloned().collect()
    }

    /// Belirli node'un kaydını döner.
    pub async fn get(&self, node_id: NodeId) -> Option<NodeReputation> {
        self.entries.read().await.get(&node_id).cloned()
    }
}

// ---------------------------------------------------------------------------
// ReputationMonitor — arka plan recovery görevi
// ---------------------------------------------------------------------------

/// Recovery task'ı periyodik olarak çalıştırır.
#[derive(Debug)]
pub struct ReputationMonitor {
    store: Arc<ReputationStore>,
    interval: Duration,
}

impl ReputationMonitor {
    #[must_use]
    pub fn new(store: Arc<ReputationStore>) -> Self {
        Self {
            store,
            interval: Duration::from_secs(60), // Her dakika recovery kontrol et
        }
    }

    /// Background task spawn eder.
    pub fn spawn(self, mut shutdown: watch::Receiver<bool>) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(self.interval);
            loop {
                tokio::select! {
                    biased;
                    changed = shutdown.changed() => {
                        if changed.is_ok() && *shutdown.borrow() {
                            debug!("reputation monitor shutting down");
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        self.store.apply_recovery_all().await;
                    }
                }
            }
        })
    }
}

// ---------------------------------------------------------------------------
// Event entegrasyonu — EventBus'tan gelen olayları dinler
// ---------------------------------------------------------------------------

/// EventBus'tan `StorageEvent`'leri dinleyerek otomatik ceza uygular.
pub async fn watch_events(
    store: Arc<ReputationStore>,
    mut event_sub: zenith_core::EventSubscriber,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() { break; }
            }
            event = event_sub.recv() => {
                match event {
                    Ok(zenith_core::ZenithEvent::Storage(
                        zenith_core::StorageEvent::TransferFailed { to, .. }
                    )) => {
                        // Hedef node'a ceza uygula.
                        store.record_transfer_failed(to).await;
                    }
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn new_id() -> NodeId {
        NodeId::new()
    }

    #[test]
    fn initial_score_is_good() {
        let rep = NodeReputation::new(new_id());
        assert_eq!(rep.score, INITIAL_SCORE);
        assert_eq!(rep.status(), ReputationStatus::Good);
    }

    #[test]
    fn transfer_failed_penalty_applied() {
        let mut rep = NodeReputation::new(new_id());
        rep.apply_penalty(PENALTY_TRANSFER_FAILED);
        assert!(rep.score < INITIAL_SCORE);
        assert!((rep.score - (1.0 - PENALTY_TRANSFER_FAILED)).abs() < f64::EPSILON);
    }

    #[test]
    fn score_cannot_go_below_zero() {
        let mut rep = NodeReputation::new(new_id());
        for _ in 0..20 {
            rep.apply_penalty(PENALTY_SHARD_LOST);
        }
        assert!(rep.score >= 0.0);
    }

    #[test]
    fn score_cannot_exceed_one() {
        let mut rep = NodeReputation::new(new_id());
        rep.score = 0.99;
        rep.last_recovery = Instant::now()
            .checked_sub(Duration::from_secs(RECOVERY_INTERVAL_SECS * 10))
            .unwrap_or(Instant::now());
        rep.apply_recovery();
        assert!(rep.score <= 1.0);
    }

    #[test]
    fn degraded_threshold() {
        assert_eq!(
            ReputationStatus::from_score(THRESHOLD_DEGRADED - 0.01),
            ReputationStatus::Degraded
        );
        assert_eq!(
            ReputationStatus::from_score(THRESHOLD_DEGRADED),
            ReputationStatus::Good
        );
    }

    #[test]
    fn suspended_threshold() {
        assert_eq!(
            ReputationStatus::from_score(THRESHOLD_SUSPENDED - 0.01),
            ReputationStatus::Suspended
        );
        assert_eq!(
            ReputationStatus::from_score(THRESHOLD_SUSPENDED),
            ReputationStatus::Degraded
        );
    }

    #[test]
    fn banned_threshold() {
        assert_eq!(
            ReputationStatus::from_score(THRESHOLD_BANNED - 0.01),
            ReputationStatus::Banned
        );
        assert_eq!(
            ReputationStatus::from_score(THRESHOLD_BANNED),
            ReputationStatus::Suspended
        );
    }

    #[test]
    fn degraded_cannot_accept_tasks() {
        assert!(!ReputationStatus::Degraded.can_accept_tasks());
        assert!(!ReputationStatus::Suspended.can_accept_tasks());
        assert!(!ReputationStatus::Banned.can_accept_tasks());
        assert!(ReputationStatus::Good.can_accept_tasks());
    }

    #[test]
    fn banned_is_not_reachable() {
        assert!(!ReputationStatus::Banned.is_reachable());
        assert!(ReputationStatus::Suspended.is_reachable());
        assert!(ReputationStatus::Degraded.is_reachable());
    }

    #[test]
    fn suspended_ban_is_applied() {
        let mut rep = NodeReputation::new(new_id());
        // Skoru SUSPENDED eşiğinin altına düşür.
        rep.apply_penalty(0.90);
        assert!(rep.score < THRESHOLD_SUSPENDED);
        assert!(rep.ban_until.is_some());
        assert!(rep.is_banned_now());
    }

    #[test]
    fn recovery_increases_score() {
        let mut rep = NodeReputation::new(new_id());
        rep.score = 0.5;
        // Last recovery'yi 5 dakika öncesine al.
        rep.last_recovery = Instant::now() - Duration::from_secs(RECOVERY_INTERVAL_SECS + 1);
        rep.apply_recovery();
        assert!(rep.score > 0.5);
    }

    #[tokio::test]
    async fn store_transfer_failed() {
        let store = ReputationStore::new();
        let id = new_id();
        store.record_transfer_failed(id).await;
        let score = store.score(id).await;
        assert!((score - (1.0 - PENALTY_TRANSFER_FAILED)).abs() < f64::EPSILON);
    }

    #[tokio::test]
    async fn store_unknown_node_is_good() {
        let store = ReputationStore::new();
        let status = store.status(new_id()).await;
        assert_eq!(status, ReputationStatus::Good);
    }

    #[tokio::test]
    async fn store_multiple_penalties() {
        let store = ReputationStore::new();
        let id = new_id();
        store.record_transfer_failed(id).await;
        store.record_timeout(id).await;
        store.record_shard_lost(id).await;
        let score = store.score(id).await;
        let expected = 1.0 - PENALTY_TRANSFER_FAILED - PENALTY_TIMEOUT - PENALTY_SHARD_LOST;
        assert!((score - expected).abs() < f64::EPSILON);
    }

    #[tokio::test]
    async fn store_can_accept_tasks_after_penalty() {
        let store = ReputationStore::new();
        let id = new_id();
        // Skoru DEGRADED eşiğinin altına çekecek kadar ceza ver.
        for _ in 0..4 {
            store.record_shard_lost(id).await;
        }
        assert!(!store.can_accept_tasks(id).await);
    }

    #[tokio::test]
    async fn store_snapshot_contains_known_nodes() {
        let store = ReputationStore::new();
        let id1 = new_id();
        let id2 = new_id();
        store.record_timeout(id1).await;
        store.record_transfer_failed(id2).await;
        let snap = store.snapshot().await;
        assert_eq!(snap.len(), 2);
    }

    #[tokio::test]
    async fn recovery_all_applies_to_stored_entries() {
        let store = ReputationStore::new();
        let id = new_id();
        store.record_shard_lost(id).await;
        let score_before = store.score(id).await;

        // Zorla recovery tetikle (last_recovery'yi geçmişe al).
        {
            let mut map = store.entries.write().await;
            if let Some(rep) = map.get_mut(&id) {
                rep.last_recovery =
                    Instant::now() - Duration::from_secs(RECOVERY_INTERVAL_SECS + 1);
            }
        }

        store.apply_recovery_all().await;
        let score_after = store.score(id).await;
        assert!(score_after > score_before);
    }
}
