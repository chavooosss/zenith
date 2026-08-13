//! Election timeout ve heartbeat timer yönetimi.

use std::time::Duration;

use rand::Rng;
use tokio::time::{sleep, Instant};

/// Election timeout aralığı (ms).
pub const ELECTION_TIMEOUT_MIN_MS: u64 = 400;
pub const ELECTION_TIMEOUT_MAX_MS: u64 = 800;

/// Heartbeat aralığı — election timeout'tan küçük olmalı.
pub const HEARTBEAT_INTERVAL_MS: u64 = 100;

/// Tek bir AppendEntries mesajında gönderilecek azami entry sayısı.
///
/// Sınır olmadan lider, geride kalmış her follower için log kuyruğunun
/// tamamını klonlar — 20 peer × 10 heartbeat/sn = saniyede 200 tam klon.
/// Geride kalan follower birkaç turda yetişir (heartbeat 100 ms).
pub const MAX_ENTRIES_PER_APPEND: usize = 64;

/// Tek bir `InstallSnapshot` mesajında taşınan azami veri (1 MiB).
///
/// Raft mesajları JSON'a kodlanıp MessagePack çerçeveye sarılır; JSON'da
/// bayt dizisi sayı listesine dönüştüğü için her bayt ~4 karaktere şişer.
/// 1 MiB'lık parça wire üzerinde ~4 MiB yer kaplar ve 16 MiB'lık çerçeve
/// sınırının altında rahat kalır.
pub const SNAPSHOT_CHUNK_BYTES: usize = 1024 * 1024;

/// Bir durum fotoğrafının toplam azami boyutu (256 MiB).
///
/// Fotoğraf artık parça parça aktarılıyor, dolayısıyla bu sınır çerçeve
/// boyutuyla ilgili değil: alıcı taraf parçaları bellekte biriktirdiği için
/// gerekli. Sınır olmasa bozuk ya da kötü niyetli bir lider follower'a
/// sınırsız bellek ayırtabilirdi.
pub const MAX_SNAPSHOT_BYTES: usize = 256 * 1024 * 1024;

/// Tek bir AppendEntries mesajındaki azami toplam komut baytı (4 MiB).
///
/// Wire frame sınırı 16 MiB; MessagePack çerçeveleme payı için altında
/// tutulur. KV değerleri 1 MiB ile sınırlı olduğundan tek entry bu sınırı
/// tek başına aşamaz.
pub const MAX_APPEND_BYTES: usize = 4 * 1024 * 1024;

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
