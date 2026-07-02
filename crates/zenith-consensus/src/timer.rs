//! Election timeout ve heartbeat timer yönetimi.

use std::time::Duration;

use rand::Rng;
use tokio::time::{sleep, Instant};

/// Election timeout aralığı (ms).
pub const ELECTION_TIMEOUT_MIN_MS: u64 = 400;
pub const ELECTION_TIMEOUT_MAX_MS: u64 = 800;

/// Heartbeat aralığı — election timeout'tan küçük olmalı.
pub const HEARTBEAT_INTERVAL_MS: u64 = 100;

/// Bootstrap grace period (ms) — peer listesi boşken node bu süre boyunca
/// kendini tek-node cluster sanıp lider seçmez. Seed bağlantısı (5s retry)
/// ve UDP discovery (3s announce) için yeterli pay bırakır.
pub const BOOTSTRAP_GRACE_MS: u64 = 10_000;

/// Rastgele bir election timeout üretir.
#[must_use]
pub fn random_election_timeout() -> Duration {
    let ms = rand::thread_rng().gen_range(ELECTION_TIMEOUT_MIN_MS..=ELECTION_TIMEOUT_MAX_MS);
    Duration::from_millis(ms)
}

/// Election timeout timer'ı.
#[derive(Debug)]
pub struct ElectionTimer {
    deadline: Instant,
}

impl ElectionTimer {
    #[must_use]
    pub fn new() -> Self {
        Self {
            deadline: Instant::now() + random_election_timeout(),
        }
    }

    /// Timer'ı sıfırla (leader'dan mesaj alındığında).
    pub fn reset(&mut self) {
        self.deadline = Instant::now() + random_election_timeout();
    }

    /// Timeout oldu mu?
    #[must_use]
    pub fn is_expired(&self) -> bool {
        Instant::now() >= self.deadline
    }

    /// Timeout'a kadar bekler.
    pub async fn wait(&self) {
        let now = Instant::now();
        if self.deadline > now {
            sleep(self.deadline - now).await;
        }
    }
}

impl Default for ElectionTimer {
    fn default() -> Self {
        Self::new()
    }
}
