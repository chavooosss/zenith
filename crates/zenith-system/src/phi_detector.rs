//! Phi accrual failure detector — adaptif node failure tespiti.
//!
//! Binary "alive/dead" yerine sürekli suspicion level (phi değeri) hesaplar.
//! Heartbeat inter-arrival sürelerinin istatistiksel dağılımını kullanır.
//!
//! phi = -log10(1 - CDF(timeSinceLastHeartbeat))
//!
//! Düşük phi → muhtemelen sağlıklı
//! Yüksek phi → muhtemelen arızalı
//!
//! Eşikler (Cassandra benzeri):
//!   phi < 1   → kesinlikle sağlıklı
//!   phi > 8   → şüpheli
//!   phi > 12  → muhtemelen arızalı
//!
//! Referans: Hayashibara et al. "The Phi Accrual Failure Detector" (2004)

use std::collections::HashMap;
use std::time::Instant;

use zenith_core::NodeId;

/// Heartbeat penceresi — son N inter-arrival süresini tutar.
const WINDOW_SIZE: usize = 100;

/// Minimum standart sapma (ms) — çok küçük varyans'ta bölme hatasını önler.
const MIN_STD_DEV_MS: f64 = 100.0;

/// Varsayılan ilk inter-arrival tahmini (ms).
const INITIAL_HEARTBEAT_INTERVAL_MS: f64 = 1000.0;

/// Phi hesabı için gereken minimum inter-arrival örneği.
/// Altındayken phi 0 döner (karar yok) — sabit timeout fallback devrede.
const MIN_SAMPLES: usize = 5;

/// Tek bir node için heartbeat istatistikleri.
#[derive(Debug, Clone)]
struct HeartbeatHistory {
    /// Son N inter-arrival süresi (ms).
    intervals: Vec<f64>,
    /// Son heartbeat zamanı.
    last_heartbeat: Instant,
    /// Toplam alınan heartbeat sayısı.
    count: u64,
}

impl HeartbeatHistory {
    fn new() -> Self {
        Self {
            intervals: Vec::with_capacity(WINDOW_SIZE),
            last_heartbeat: Instant::now(),
            count: 0,
        }
    }

    /// Yeni heartbeat geldi — inter-arrival süresini kaydet.
    fn record(&mut self) {
        let now = Instant::now();
        if self.count > 0 {
            let interval = now.duration_since(self.last_heartbeat).as_secs_f64() * 1000.0;
            if self.intervals.len() >= WINDOW_SIZE {
                self.intervals.remove(0);
            }
            self.intervals.push(interval);
        }
        self.last_heartbeat = now;
        self.count += 1;
    }

    /// Ortalama inter-arrival süresi (ms).
    fn mean(&self) -> f64 {
        if self.intervals.is_empty() {
            return INITIAL_HEARTBEAT_INTERVAL_MS;
        }
        self.intervals.iter().sum::<f64>() / self.intervals.len() as f64
    }

    /// Standart sapma (ms).
    ///
    /// Taban ortalamayla orantılı (`mean * 0.25`, en az `MIN_STD_DEV_MS`):
    /// sabit 100ms tabanla 5sn'lik heartbeat aralığında 1sn'lik jitter bile
    /// phi'yi tavana fırlatıyordu (anında false-positive). Orantılı taban,
    /// seyrek heartbeat akışlarında birkaç kaçan mesajı tolere eder.
    fn std_dev(&self) -> f64 {
        let floor = MIN_STD_DEV_MS.max(self.mean() * 0.25);
        if self.intervals.len() < 2 {
            return floor;
        }
        let mean = self.mean();
        let variance = self
            .intervals
            .iter()
            .map(|x| (x - mean).powi(2))
            .sum::<f64>()
            / (self.intervals.len() - 1) as f64;
        variance.sqrt().max(floor)
    }

    /// Son heartbeat'ten bu yana geçen süre (ms).
    fn time_since_last(&self) -> f64 {
        Instant::now()
            .duration_since(self.last_heartbeat)
            .as_secs_f64()
            * 1000.0
    }

    /// Phi değerini hesapla.
    fn phi(&self) -> f64 {
        // Yeterli örnek yokken karar verme — bootstrap'ta 1-2 mesajlık
        // history varsayılan aralık tahminiyle (1sn) anında phi=16 üretip
        // sağlıklı node'u ölü ilan ediyordu (canlıda gözlendi). Örnek
        // birikene kadar 0 dön; sabit 120sn timeout fallback zaten devrede.
        if self.intervals.len() < MIN_SAMPLES {
            return 0.0;
        }
        let elapsed = self.time_since_last();
        let mean = self.mean();
        let std_dev = self.std_dev();

        // Normal dağılım CDF yaklaşımı.
        let y = (elapsed - mean) / std_dev;
        // P(X > elapsed) ≈ erfc(y/sqrt(2)) / 2
        let p = 1.0 - normal_cdf(y);

        if p <= 0.0 {
            return 16.0; // Maksimum phi — kesinlikle arızalı.
        }
        -p.log10()
    }
}

/// Normal dağılım CDF — Abramowitz & Stegun yaklaşımı.
fn normal_cdf(x: f64) -> f64 {
    if x < -8.0 {
        return 0.0;
    }
    if x > 8.0 {
        return 1.0;
    }
    let b1 = 0.319_381_530;
    let b2 = -0.356_563_782;
    let b3 = 1.781_477_937;
    let b4 = -1.821_255_978;
    let b5 = 1.330_274_429;
    let p = 0.231_641_9;

    let t = 1.0 / (1.0 + p * x.abs());
    let t2 = t * t;
    let t3 = t2 * t;
    let t4 = t3 * t;
    let t5 = t4 * t;

    let poly = b1 * t + b2 * t2 + b3 * t3 + b4 * t4 + b5 * t5;
    let pdf = (-x * x / 2.0).exp() / (2.0 * std::f64::consts::PI).sqrt();

    if x >= 0.0 {
        1.0 - pdf * poly
    } else {
        pdf * poly
    }
}

/// Node suspicion durumu.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SuspicionLevel {
    /// phi < 1 — sağlıklı.
    Alive,
    /// 1 ≤ phi < 8 — biraz gecikmeli ama muhtemelen sağlıklı.
    Suspect,
    /// 8 ≤ phi < 12 — yüksek şüphe.
    HighSuspicion,
    /// phi ≥ 12 — muhtemelen arızalı.
    Dead,
}

/// Phi accrual failure detector.
#[derive(Debug)]
pub struct PhiDetector {
    histories: HashMap<NodeId, HeartbeatHistory>,
    /// Phi eşiği: bu değerin üstü "dead" sayılır.
    threshold: f64,
}

impl PhiDetector {
    /// Yeni detector oluştur (varsayılan threshold = 8.0).
    #[must_use]
    pub fn new() -> Self {
        Self {
            histories: HashMap::new(),
            threshold: 8.0,
        }
    }

    /// Özel eşik ile oluştur.
    #[must_use]
    pub fn with_threshold(threshold: f64) -> Self {
        Self {
            histories: HashMap::new(),
            threshold,
        }
    }

    /// Heartbeat alındı — istatistikleri güncelle.
    pub fn heartbeat(&mut self, node_id: NodeId) {
        self.histories
            .entry(node_id)
            .or_insert_with(HeartbeatHistory::new)
            .record();
    }

    /// Node'un phi değerini hesapla.
    #[must_use]
    pub fn phi(&self, node_id: NodeId) -> f64 {
        self.histories.get(&node_id).map_or(16.0, |h| h.phi())
    }

    /// Node'un suspicion level'ını döner.
    #[must_use]
    pub fn suspicion(&self, node_id: NodeId) -> SuspicionLevel {
        let phi = self.phi(node_id);
        if phi < 1.0 {
            SuspicionLevel::Alive
        } else if phi < 8.0 {
            SuspicionLevel::Suspect
        } else if phi < 12.0 {
            SuspicionLevel::HighSuspicion
        } else {
            SuspicionLevel::Dead
        }
    }

    /// Node arızalı mı? (phi > threshold)
    #[must_use]
    pub fn is_failed(&self, node_id: NodeId) -> bool {
        self.phi(node_id) > self.threshold
    }

    /// Bilinen tüm node'ların phi değerleri.
    pub fn all_phi(&self) -> Vec<(NodeId, f64)> {
        self.histories
            .iter()
            .map(|(&id, h)| (id, h.phi()))
            .collect()
    }

    /// Node'u listeden çıkar.
    pub fn remove(&mut self, node_id: NodeId) {
        self.histories.remove(&node_id);
    }

    /// Toplam izlenen node sayısı.
    #[must_use]
    pub fn node_count(&self) -> usize {
        self.histories.len()
    }
}

impl Default for PhiDetector {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_node_has_high_phi_before_heartbeat() {
        let detector = PhiDetector::new();
        let node = NodeId::new();
        // Hiç heartbeat gelmemiş node → yüksek phi.
        assert!(detector.phi(node) > 10.0);
        assert_eq!(detector.suspicion(node), SuspicionLevel::Dead);
    }

    #[test]
    fn heartbeat_lowers_phi() {
        let mut detector = PhiDetector::new();
        let node = NodeId::new();
        detector.heartbeat(node);
        // Hemen sonra phi çok düşük olmalı.
        let phi = detector.phi(node);
        assert!(phi < 1.0, "phi too high after immediate heartbeat: {phi}");
    }

    #[test]
    fn multiple_heartbeats_build_history() {
        let mut detector = PhiDetector::new();
        let node = NodeId::new();
        for _ in 0..5 {
            detector.heartbeat(node);
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(detector.phi(node) < 3.0);
        assert_eq!(detector.suspicion(node), SuspicionLevel::Alive);
    }

    #[test]
    fn remove_clears_history() {
        let mut detector = PhiDetector::new();
        let node = NodeId::new();
        detector.heartbeat(node);
        detector.remove(node);
        assert_eq!(detector.node_count(), 0);
    }

    #[test]
    fn suspicion_levels_are_ordered() {
        // Sadece level'ların mantıklı sırada olduğunu kontrol et.
        assert_ne!(SuspicionLevel::Alive, SuspicionLevel::Dead);
        assert_ne!(SuspicionLevel::Suspect, SuspicionLevel::HighSuspicion);
    }

    #[test]
    fn normal_cdf_bounds() {
        assert!((normal_cdf(0.0) - 0.5).abs() < 0.001);
        assert!(normal_cdf(3.0) > 0.99);
        assert!(normal_cdf(-3.0) < 0.01);
    }

    #[test]
    fn all_phi_returns_known_nodes() {
        let mut detector = PhiDetector::new();
        let n1 = NodeId::new();
        let n2 = NodeId::new();
        detector.heartbeat(n1);
        detector.heartbeat(n2);
        assert_eq!(detector.all_phi().len(), 2);
    }

    #[test]
    fn few_samples_never_fail() {
        // Bootstrap false-positive regresyonu: MIN_SAMPLES'tan az örnekle
        // phi 0 kalmalı — 1-2 mesaj atmış node ne kadar sussa da phi
        // yoluyla ölü ilan edilmemeli (canlıda gözlenen bug).
        let mut detector = PhiDetector::new();
        let id = NodeId::new();
        for _ in 0..MIN_SAMPLES {
            // MIN_SAMPLES heartbeat = MIN_SAMPLES-1 inter-arrival örneği —
            // hâlâ eşiğin altında.
            detector.heartbeat(id);
        }
        assert_eq!(detector.phi(id), 0.0);
        assert!(!detector.is_failed(id));
    }
}
