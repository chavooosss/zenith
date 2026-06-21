//! Token bucket rate limiter — per-IP API throttling.
//!
//! Her IP adresi için ayrı token bucket:
//! - Bucket kapasitesi: `capacity` token (burst limit)
//! - Refill hızı: `refill_rate` token/saniye
//! - Her istek 1 token tüketir
//! - Bucket boşsa → 429 Too Many Requests

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Instant;

use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use tokio::sync::Mutex;

/// Rate limiter konfigürasyonu.
#[derive(Debug, Clone)]
pub struct RateLimitConfig {
    /// Maksimum burst kapasitesi (token sayısı).
    pub capacity: u32,
    /// Saniyede eklenen token sayısı.
    pub refill_rate: f64,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            // 1000 burst — yüksek hacim KV/task operasyonlarını karşılar
            capacity: 1000,
            // Saniyede 200 token — 200 req/sn sustained throughput
            refill_rate: 200.0,
        }
    }
}

/// Per-IP token bucket.
#[derive(Debug, Clone)]
struct Bucket {
    tokens: f64,
    last_refill: Instant,
}

impl Bucket {
    fn new(capacity: u32) -> Self {
        Self {
            tokens: capacity as f64,
            last_refill: Instant::now(),
        }
    }

    /// Token refill et ve 1 token tüketmeye çalış.
    /// `true` = izin verildi, `false` = rate limited.
    fn try_consume(&mut self, config: &RateLimitConfig) -> bool {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        self.last_refill = now;

        // Refill.
        self.tokens = (self.tokens + elapsed * config.refill_rate).min(config.capacity as f64);

        // Consume.
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// Shared rate limiter state.
#[derive(Debug, Clone)]
pub struct RateLimiter {
    config: RateLimitConfig,
    buckets: Arc<Mutex<HashMap<IpAddr, Bucket>>>,
}

impl RateLimiter {
    #[must_use]
    pub fn new(config: RateLimitConfig) -> Self {
        Self {
            config,
            buckets: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// IP için rate check — `true` = allowed, `false` = throttled.
    pub async fn check(&self, ip: IpAddr) -> bool {
        let mut buckets = self.buckets.lock().await;
        let bucket = buckets
            .entry(ip)
            .or_insert_with(|| Bucket::new(self.config.capacity));
        bucket.try_consume(&self.config)
    }

    /// Eski bucket'ları temizle (5+ dakika idle).
    pub async fn cleanup(&self) {
        let mut buckets = self.buckets.lock().await;
        let cutoff = Instant::now() - std::time::Duration::from_secs(300);
        buckets.retain(|_, b| b.last_refill > cutoff);
    }
}

/// Axum middleware — rate limit aşıldığında 429 döner.
pub async fn rate_limit_middleware(request: Request<axum::body::Body>, next: Next) -> Response {
    let limiter = request.extensions().get::<RateLimiter>().cloned();

    let ip = request
        .extensions()
        .get::<ConnectInfo<std::net::SocketAddr>>()
        .map(|ci| ci.0.ip())
        .unwrap_or(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));

    if let Some(limiter) = limiter {
        if !limiter.check(ip).await {
            return (
                StatusCode::TOO_MANY_REQUESTS,
                [("retry-after", "1")],
                "rate limit exceeded",
            )
                .into_response();
        }
    }

    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn allows_requests_within_limit() {
        let limiter = RateLimiter::new(RateLimitConfig {
            capacity: 5,
            refill_rate: 1.0,
        });
        let ip = IpAddr::V4(std::net::Ipv4Addr::new(1, 2, 3, 4));

        for _ in 0..5 {
            assert!(limiter.check(ip).await);
        }
    }

    #[tokio::test]
    async fn blocks_when_bucket_empty() {
        let limiter = RateLimiter::new(RateLimitConfig {
            capacity: 2,
            refill_rate: 0.0, // refill yok
        });
        let ip = IpAddr::V4(std::net::Ipv4Addr::new(1, 2, 3, 4));

        assert!(limiter.check(ip).await);
        assert!(limiter.check(ip).await);
        assert!(!limiter.check(ip).await); // 3. istek reddedilmeli
    }

    #[tokio::test]
    async fn different_ips_have_separate_buckets() {
        let limiter = RateLimiter::new(RateLimitConfig {
            capacity: 1,
            refill_rate: 0.0,
        });
        let ip1 = IpAddr::V4(std::net::Ipv4Addr::new(1, 1, 1, 1));
        let ip2 = IpAddr::V4(std::net::Ipv4Addr::new(2, 2, 2, 2));

        assert!(limiter.check(ip1).await);
        assert!(!limiter.check(ip1).await);
        assert!(limiter.check(ip2).await);
    }

    #[tokio::test]
    async fn refill_restores_tokens() {
        let limiter = RateLimiter::new(RateLimitConfig {
            capacity: 2,
            refill_rate: 1000.0,
        });
        let ip = IpAddr::V4(std::net::Ipv4Addr::new(1, 2, 3, 4));

        assert!(limiter.check(ip).await);
        assert!(limiter.check(ip).await);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert!(limiter.check(ip).await);
    }

    #[tokio::test]
    async fn default_config_allows_high_volume() {
        let limiter = RateLimiter::new(RateLimitConfig::default());
        let ip = IpAddr::V4(std::net::Ipv4Addr::new(1, 2, 3, 4));

        // Default 1000 burst — 1000 request geçmeli
        let mut allowed = 0;
        for _ in 0..1000 {
            if limiter.check(ip).await {
                allowed += 1;
            }
        }
        assert_eq!(allowed, 1000, "default config 1000 burst'e izin vermeli");
    }
}
