//! Connection pool — node-to-node TCP bağlantılarını yeniden kullanır.
//!
//! Her peer için sabit sayıda bağlantı havuzu tutar.
//! Checkout/checkin pattern — bağlantı kullanıldıktan sonra havuza döner.
//! Backpressure: havuz doluysa yeni bağlantı açılmaz, bekler.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{Mutex, Semaphore};
use tracing::debug;

/// Peer başına maksimum bağlantı sayısı.
const DEFAULT_MAX_CONNECTIONS_PER_PEER: usize = 4;

/// Idle bağlantıların temizlenme süresi.
const IDLE_TIMEOUT: Duration = Duration::from_secs(120);

/// Bağlantı checkout timeout — backpressure.
const CHECKOUT_TIMEOUT: Duration = Duration::from_secs(5);

/// Havuzlanmış bağlantı bilgisi.
#[derive(Debug)]
struct PooledConnection {
    /// Bağlantının oluşturulma zamanı.
    #[allow(dead_code)]
    created_at: Instant,
    /// Son kullanım zamanı.
    last_used: Instant,
    /// Bağlantı aktif mi (checkin yapıldı mı).
    available: bool,
    /// Bağlantı kimliği (tracking için).
    id: u64,
}

impl PooledConnection {
    fn new(id: u64) -> Self {
        let now = Instant::now();
        Self {
            created_at: now,
            last_used: now,
            available: true,
            id,
        }
    }

    fn is_idle(&self) -> bool {
        self.available && self.last_used.elapsed() > IDLE_TIMEOUT
    }
}

/// Tek bir peer için bağlantı havuzu.
#[derive(Debug)]
struct PeerPool {
    #[allow(dead_code)]
    addr: SocketAddr,
    connections: Vec<PooledConnection>,
    max_connections: usize,
    semaphore: Arc<Semaphore>,
    next_id: u64,
    total_checkouts: u64,
    total_checkins: u64,
}

impl PeerPool {
    fn new(addr: SocketAddr, max_connections: usize) -> Self {
        Self {
            addr,
            connections: Vec::new(),
            max_connections,
            semaphore: Arc::new(Semaphore::new(max_connections)),
            next_id: 0,
            total_checkouts: 0,
            total_checkins: 0,
        }
    }

    /// Havuzdan bağlantı al — yoksa yeni oluştur.
    /// Döndürür: bağlantı ID'si.
    fn checkout(&mut self) -> Option<u64> {
        // Mevcut available bağlantı ara.
        for conn in &mut self.connections {
            if conn.available {
                conn.available = false;
                conn.last_used = Instant::now();
                self.total_checkouts += 1;
                return Some(conn.id);
            }
        }

        // Yeni bağlantı oluştur (limit dahilinde).
        if self.connections.len() < self.max_connections {
            let id = self.next_id;
            self.next_id += 1;
            let mut conn = PooledConnection::new(id);
            conn.available = false;
            self.connections.push(conn);
            self.total_checkouts += 1;
            return Some(id);
        }

        None // Havuz dolu — backpressure.
    }

    /// Bağlantıyı havuza geri ver.
    fn checkin(&mut self, id: u64) {
        if let Some(conn) = self.connections.iter_mut().find(|c| c.id == id) {
            conn.available = true;
            conn.last_used = Instant::now();
            self.total_checkins += 1;
        }
    }

    /// Idle bağlantıları temizle.
    fn cleanup_idle(&mut self) -> usize {
        let before = self.connections.len();
        self.connections.retain(|c| !c.is_idle());
        before - self.connections.len()
    }

    /// Aktif (checkout'lu) bağlantı sayısı.
    fn active_count(&self) -> usize {
        self.connections.iter().filter(|c| !c.available).count()
    }

    /// Toplam bağlantı sayısı.
    fn total_count(&self) -> usize {
        self.connections.len()
    }
}

/// Connection pool istatistikleri.
#[derive(Debug, Clone, Default)]
pub struct PoolStats {
    pub peer_count: usize,
    pub total_connections: usize,
    pub active_connections: usize,
    pub idle_connections: usize,
    pub total_checkouts: u64,
    pub total_checkins: u64,
}

/// Multi-peer connection pool.
#[derive(Debug)]
pub struct ConnectionPool {
    pools: Mutex<HashMap<SocketAddr, PeerPool>>,
    max_per_peer: usize,
}

impl ConnectionPool {
    /// Yeni connection pool oluştur.
    #[must_use]
    pub fn new() -> Self {
        Self {
            pools: Mutex::new(HashMap::new()),
            max_per_peer: DEFAULT_MAX_CONNECTIONS_PER_PEER,
        }
    }

    /// Özel peer limiti ile oluştur.
    #[must_use]
    pub fn with_max_per_peer(max: usize) -> Self {
        Self {
            pools: Mutex::new(HashMap::new()),
            max_per_peer: max,
        }
    }

    /// Peer için bağlantı checkout et.
    /// Backpressure: havuz doluysa timeout'a kadar bekler.
    pub async fn checkout(&self, addr: SocketAddr) -> Option<ConnectionGuard> {
        let semaphore = {
            let mut pools = self.pools.lock().await;
            let pool = pools
                .entry(addr)
                .or_insert_with(|| PeerPool::new(addr, self.max_per_peer));
            Arc::clone(&pool.semaphore)
        };

        // Backpressure — semaphore ile bekle.
        let permit = tokio::time::timeout(CHECKOUT_TIMEOUT, semaphore.acquire_owned())
            .await
            .ok()?
            .ok()?;

        let mut pools = self.pools.lock().await;
        let pool = pools.get_mut(&addr)?;
        let conn_id = pool.checkout()?;

        debug!(%addr, conn_id, "connection checked out");

        Some(ConnectionGuard {
            addr,
            conn_id,
            _permit: permit,
        })
    }

    /// Bağlantıyı havuza geri ver.
    pub async fn checkin(&self, guard: ConnectionGuard) {
        let mut pools = self.pools.lock().await;
        if let Some(pool) = pools.get_mut(&guard.addr) {
            pool.checkin(guard.conn_id);
            debug!(addr = %guard.addr, conn_id = guard.conn_id, "connection checked in");
        }
        // guard drop olunca semaphore permit de release olur.
    }

    /// Idle bağlantıları temizle.
    pub async fn cleanup(&self) -> usize {
        let mut pools = self.pools.lock().await;
        let mut total = 0;
        for pool in pools.values_mut() {
            total += pool.cleanup_idle();
        }
        // Boş pool'ları sil.
        pools.retain(|_, p| !p.connections.is_empty());
        total
    }

    /// Pool istatistikleri.
    pub async fn stats(&self) -> PoolStats {
        let pools = self.pools.lock().await;
        let mut stats = PoolStats {
            peer_count: pools.len(),
            ..Default::default()
        };
        for pool in pools.values() {
            stats.total_connections += pool.total_count();
            stats.active_connections += pool.active_count();
            stats.total_checkouts += pool.total_checkouts;
            stats.total_checkins += pool.total_checkins;
        }
        stats.idle_connections = stats.total_connections - stats.active_connections;
        stats
    }

    /// Belirli peer'ın bağlantı sayısı.
    pub async fn peer_connection_count(&self, addr: SocketAddr) -> usize {
        self.pools
            .lock()
            .await
            .get(&addr)
            .map_or(0, |p| p.total_count())
    }
}

impl Default for ConnectionPool {
    fn default() -> Self {
        Self::new()
    }
}

/// RAII guard — drop olunca semaphore permit release olur.
/// Kullanıcı bunu `checkin()` ile geri vermeli, veya drop olursa
/// bağlantı kaybolur ama semaphore permit serbest kalır.
#[derive(Debug)]
pub struct ConnectionGuard {
    pub addr: SocketAddr,
    pub conn_id: u64,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_addr(port: u16) -> SocketAddr {
        format!("127.0.0.1:{port}").parse().unwrap()
    }

    #[tokio::test]
    async fn checkout_creates_connection() {
        let pool = ConnectionPool::with_max_per_peer(4);
        let addr = test_addr(9000);
        let guard = pool.checkout(addr).await.unwrap();
        assert_eq!(guard.conn_id, 0);
        assert_eq!(pool.peer_connection_count(addr).await, 1);
    }

    #[tokio::test]
    async fn checkin_makes_reusable() {
        let pool = ConnectionPool::with_max_per_peer(4);
        let addr = test_addr(9001);

        let guard = pool.checkout(addr).await.unwrap();
        pool.checkin(guard).await;

        // Aynı bağlantı yeniden kullanılmalı.
        let guard2 = pool.checkout(addr).await.unwrap();
        assert_eq!(guard2.conn_id, 0); // Aynı ID.
    }

    #[tokio::test]
    async fn multiple_peers_independent() {
        let pool = ConnectionPool::with_max_per_peer(2);
        let addr1 = test_addr(9002);
        let addr2 = test_addr(9003);

        let _g1 = pool.checkout(addr1).await.unwrap();
        let _g2 = pool.checkout(addr2).await.unwrap();

        let stats = pool.stats().await;
        assert_eq!(stats.peer_count, 2);
        assert_eq!(stats.total_connections, 2);
        assert_eq!(stats.active_connections, 2);
    }

    #[tokio::test]
    async fn backpressure_blocks_when_full() {
        let pool = Arc::new(ConnectionPool::with_max_per_peer(1));
        let addr = test_addr(9004);

        // İlk checkout başarılı.
        let _g1 = pool.checkout(addr).await.unwrap();

        // İkinci checkout bloklanmalı (timeout ile).
        let pool2 = Arc::clone(&pool);
        let result = tokio::time::timeout(Duration::from_millis(100), pool2.checkout(addr)).await;

        assert!(result.is_err(), "should timeout when pool is full");
    }

    #[tokio::test]
    async fn stats_are_accurate() {
        let pool = ConnectionPool::with_max_per_peer(4);
        let addr = test_addr(9005);

        let g1 = pool.checkout(addr).await.unwrap();
        let _g2 = pool.checkout(addr).await.unwrap();
        pool.checkin(g1).await;

        let stats = pool.stats().await;
        assert_eq!(stats.total_connections, 2);
        assert_eq!(stats.active_connections, 1);
        assert_eq!(stats.idle_connections, 1);
        assert_eq!(stats.total_checkouts, 2);
        assert_eq!(stats.total_checkins, 1);
    }

    #[tokio::test]
    async fn max_per_peer_respected() {
        let pool = ConnectionPool::with_max_per_peer(2);
        let addr = test_addr(9006);

        let _g1 = pool.checkout(addr).await.unwrap();
        let _g2 = pool.checkout(addr).await.unwrap();

        assert_eq!(pool.peer_connection_count(addr).await, 2);
    }
}
