//! AI Otonom Grid — tahminlemeli zamanlayıcı.
//!
//! Son 1 saatlik Prometheus metriklerini bellekte tutar,
//! exponential smoothing ile sonraki 5 dakikanın yük haritasını çıkarır,
//! görev henüz gelmeden veriyi hedef node'a proaktif olarak kaydırır.
//!
//! Modüller:
//! - `MetricsRingBuffer` — zaman serisi metrik deposu
//! - `LoadPredictor` — exponential smoothing tahmin motoru
//! - `PredictiveScheduler` — tahmine dayalı görev + veri yerleşimi

use std::collections::HashMap;
use std::time::Instant;

use tracing::debug;
use zenith_core::NodeId;

// ===========================================================================
// MetricsRingBuffer — son 1 saat metrik deposu
// ===========================================================================

/// Tek bir metrik noktası.
#[derive(Debug, Clone, Copy)]
pub struct MetricSample {
    /// CPU kullanımı (0.0 - 100.0).
    pub cpu_percent: f64,
    /// RAM kullanımı (MB).
    pub ram_used_mb: f64,
    /// Aktif task sayısı.
    pub active_tasks: u32,
    /// Network I/O (bytes/sec).
    pub net_io_bps: f64,
    /// Zaman damgası.
    pub timestamp: Instant,
}

/// Ring buffer — sabit kapasiteli dairesel tampon.
/// 1 saat, 10 saniyede bir örnek = 360 sample.
const RING_CAPACITY: usize = 360;

/// Node başına metrik ring buffer.
#[derive(Debug, Clone)]
pub struct MetricsRingBuffer {
    samples: Vec<MetricSample>,
    head: usize,
    len: usize,
}

impl MetricsRingBuffer {
    /// Yeni boş ring buffer.
    #[must_use]
    pub fn new() -> Self {
        Self {
            samples: Vec::with_capacity(RING_CAPACITY),
            head: 0,
            len: 0,
        }
    }

    /// Yeni metrik ekle.
    pub fn push(&mut self, sample: MetricSample) {
        if self.samples.len() < RING_CAPACITY {
            self.samples.push(sample);
            self.len = self.samples.len();
        } else {
            self.samples[self.head] = sample;
            self.head = (self.head + 1) % RING_CAPACITY;
        }
    }

    /// Kronolojik sırada tüm örnekler.
    pub fn samples(&self) -> Vec<MetricSample> {
        if self.samples.len() < RING_CAPACITY {
            return self.samples.clone();
        }
        let mut result = Vec::with_capacity(RING_CAPACITY);
        for i in 0..RING_CAPACITY {
            result.push(self.samples[(self.head + i) % RING_CAPACITY]);
        }
        result
    }

    /// Son N örneği döner (en yeniden en eskiye).
    pub fn last_n(&self, n: usize) -> Vec<MetricSample> {
        let all = self.samples();
        let start = all.len().saturating_sub(n);
        all[start..].to_vec()
    }

    /// Buffer'daki örnek sayısı.
    #[must_use]
    pub fn len(&self) -> usize {
        if self.samples.len() < RING_CAPACITY {
            self.samples.len()
        } else {
            RING_CAPACITY
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    /// Son örneğin CPU değeri.
    pub fn latest_cpu(&self) -> Option<f64> {
        if self.samples.is_empty() {
            return None;
        }
        let idx = if self.samples.len() < RING_CAPACITY {
            self.samples.len() - 1
        } else {
            (self.head + RING_CAPACITY - 1) % RING_CAPACITY
        };
        Some(self.samples[idx].cpu_percent)
    }
}

impl Default for MetricsRingBuffer {
    fn default() -> Self {
        Self::new()
    }
}

// ===========================================================================
// LoadPredictor — exponential smoothing tahmin motoru
// ===========================================================================

/// Tahmin sonucu.
#[derive(Debug, Clone)]
pub struct LoadForecast {
    /// Tahmin edilen CPU kullanımı (%).
    pub predicted_cpu: f64,
    /// Tahmin edilen RAM kullanımı (MB).
    pub predicted_ram_mb: f64,
    /// Tahmin edilen aktif task sayısı.
    pub predicted_tasks: f64,
    /// Tahminin güven seviyesi (0.0 - 1.0).
    pub confidence: f64,
    /// Kaç dakika ilerisi için tahmin yapıldı.
    pub horizon_minutes: u32,
}

/// Double exponential smoothing (Holt's method) ile zaman serisi tahmini.
#[derive(Debug)]
pub struct LoadPredictor {
    /// Level smoothing factor (0 < α < 1). Yüksek = son veriye daha çok ağırlık.
    alpha: f64,
    /// Trend smoothing factor (0 < β < 1).
    beta: f64,
}

impl LoadPredictor {
    /// Yeni predictor (varsayılan α=0.3, β=0.1).
    #[must_use]
    pub fn new() -> Self {
        Self {
            alpha: 0.3,
            beta: 0.1,
        }
    }

    /// Özel parametreler ile oluştur.
    #[must_use]
    pub fn with_params(alpha: f64, beta: f64) -> Self {
        Self {
            alpha: alpha.clamp(0.01, 0.99),
            beta: beta.clamp(0.01, 0.99),
        }
    }

    /// Tek bir zaman serisi için Holt's double exponential smoothing.
    /// `values`: kronolojik sırada gözlem değerleri.
    /// `steps_ahead`: kaç adım ileri tahmin.
    fn forecast_series(&self, values: &[f64], steps_ahead: usize) -> (f64, f64) {
        if values.is_empty() {
            return (0.0, 0.0);
        }
        if values.len() == 1 {
            return (values[0], 0.5);
        }

        // İlk değerler.
        let mut level = values[0];
        let mut trend = values[1] - values[0];

        // Smoothing.
        for &val in &values[1..] {
            let prev_level = level;
            level = self.alpha * val + (1.0 - self.alpha) * (prev_level + trend);
            trend = self.beta * (level - prev_level) + (1.0 - self.beta) * trend;
        }

        // Tahmin.
        let prediction = level + trend * steps_ahead as f64;

        // Güven: veri miktarına bağlı (daha çok veri = daha yüksek güven).
        let confidence = (values.len() as f64 / 30.0).min(1.0);

        (prediction.max(0.0), confidence)
    }

    /// Node'un gelecek yük tahmini.
    pub fn predict(&self, buffer: &MetricsRingBuffer, horizon_minutes: u32) -> LoadForecast {
        let samples = buffer.samples();
        if samples.is_empty() {
            return LoadForecast {
                predicted_cpu: 50.0,
                predicted_ram_mb: 0.0,
                predicted_tasks: 0.0,
                confidence: 0.0,
                horizon_minutes,
            };
        }

        // 10 saniyelik sample → 5 dakika = 30 sample ileri.
        let steps = (horizon_minutes as usize * 6).max(1);

        let cpu_vals: Vec<f64> = samples.iter().map(|s| s.cpu_percent).collect();
        let ram_vals: Vec<f64> = samples.iter().map(|s| s.ram_used_mb).collect();
        let task_vals: Vec<f64> = samples.iter().map(|s| s.active_tasks as f64).collect();

        let (pred_cpu, cpu_conf) = self.forecast_series(&cpu_vals, steps);
        let (pred_ram, _) = self.forecast_series(&ram_vals, steps);
        let (pred_tasks, _) = self.forecast_series(&task_vals, steps);

        LoadForecast {
            predicted_cpu: pred_cpu.clamp(0.0, 100.0),
            predicted_ram_mb: pred_ram,
            predicted_tasks: pred_tasks.max(0.0),
            confidence: cpu_conf,
            horizon_minutes,
        }
    }
}

impl Default for LoadPredictor {
    fn default() -> Self {
        Self::new()
    }
}

// ===========================================================================
// PredictiveScheduler — tahmine dayalı görev + veri yerleşimi
// ===========================================================================

/// Proaktif veri yerleşimi kararı.
#[derive(Debug, Clone)]
pub struct PlacementDecision {
    /// Görevin atanacağı node.
    pub target_node: NodeId,
    /// Tahmini CPU yükü (görev atanma anındaki tahmin).
    pub predicted_load: f64,
    /// Mevcut CPU yükü.
    pub current_load: f64,
    /// Veri pre-positioning gerekli mi?
    pub needs_data_migration: bool,
    /// Karar güveni.
    pub confidence: f64,
}

/// Predictive scheduler — AI-driven görev yerleşimi.
#[derive(Debug)]
pub struct PredictiveScheduler {
    /// Node başına metrik buffer'ları.
    buffers: HashMap<NodeId, MetricsRingBuffer>,
    /// Tahmin motoru.
    predictor: LoadPredictor,
    /// Tahmin ufku (dakika).
    horizon_minutes: u32,
}

impl PredictiveScheduler {
    /// Yeni predictive scheduler.
    #[must_use]
    pub fn new() -> Self {
        Self {
            buffers: HashMap::new(),
            predictor: LoadPredictor::new(),
            horizon_minutes: 5,
        }
    }

    /// Özel parametreler ile oluştur.
    #[must_use]
    pub fn with_config(alpha: f64, beta: f64, horizon_minutes: u32) -> Self {
        Self {
            buffers: HashMap::new(),
            predictor: LoadPredictor::with_params(alpha, beta),
            horizon_minutes,
        }
    }

    /// Node metriğini kaydet.
    pub fn record_metrics(&mut self, node_id: NodeId, sample: MetricSample) {
        self.buffers
            .entry(node_id)
            .or_default()
            .push(sample);
    }

    /// Tüm node'ların gelecek yük tahminlerini döner.
    pub fn forecast_all(&self) -> HashMap<NodeId, LoadForecast> {
        self.buffers
            .iter()
            .map(|(&id, buf)| (id, self.predictor.predict(buf, self.horizon_minutes)))
            .collect()
    }

    /// En düşük tahmini yüke sahip node'u seç.
    /// Mevcut yük yerine *gelecekteki* yükü kullanır.
    pub fn select_best_node(&self, candidates: &[NodeId]) -> Option<PlacementDecision> {
        if candidates.is_empty() {
            return None;
        }

        let forecasts = self.forecast_all();
        let mut best: Option<(NodeId, f64, f64, f64)> = None;

        for &node_id in candidates {
            let forecast = forecasts.get(&node_id);
            let predicted = forecast.map_or(50.0, |f| f.predicted_cpu);
            let confidence = forecast.map_or(0.0, |f| f.confidence);
            let current = self
                .buffers
                .get(&node_id)
                .and_then(|b| b.latest_cpu())
                .unwrap_or(50.0);

            match &best {
                None => best = Some((node_id, predicted, current, confidence)),
                Some((_, best_pred, _, _)) if predicted < *best_pred => {
                    best = Some((node_id, predicted, current, confidence));
                }
                _ => {}
            }
        }

        best.map(|(node_id, predicted, current, confidence)| {
            let needs_migration = predicted > 70.0 || (predicted - current).abs() > 20.0;

            debug!(
                %node_id,
                predicted,
                current,
                confidence,
                needs_migration,
                "predictive scheduler: best node selected"
            );

            PlacementDecision {
                target_node: node_id,
                predicted_load: predicted,
                current_load: current,
                needs_data_migration: needs_migration,
                confidence,
            }
        })
    }

    /// İzlenen node sayısı.
    #[must_use]
    pub fn node_count(&self) -> usize {
        self.buffers.len()
    }

    /// Node'un metrik buffer'ındaki sample sayısı.
    pub fn sample_count(&self, node_id: NodeId) -> usize {
        self.buffers.get(&node_id).map_or(0, |b| b.len())
    }
}

impl Default for PredictiveScheduler {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(cpu: f64, tasks: u32) -> MetricSample {
        MetricSample {
            cpu_percent: cpu,
            ram_used_mb: 1024.0,
            active_tasks: tasks,
            net_io_bps: 0.0,
            timestamp: Instant::now(),
        }
    }

    // --- MetricsRingBuffer ---

    #[test]
    fn ring_buffer_push_and_len() {
        let mut buf = MetricsRingBuffer::new();
        assert!(buf.is_empty());
        buf.push(sample(10.0, 1));
        buf.push(sample(20.0, 2));
        assert_eq!(buf.len(), 2);
    }

    #[test]
    fn ring_buffer_wraps_at_capacity() {
        let mut buf = MetricsRingBuffer::new();
        for i in 0..400 {
            buf.push(sample(i as f64 % 100.0, 1));
        }
        assert_eq!(buf.len(), RING_CAPACITY); // 360'ta sabitlenir.
    }

    #[test]
    fn ring_buffer_last_n() {
        let mut buf = MetricsRingBuffer::new();
        for i in 0..10 {
            buf.push(sample(i as f64 * 10.0, 0));
        }
        let last3 = buf.last_n(3);
        assert_eq!(last3.len(), 3);
        assert!((last3[0].cpu_percent - 70.0).abs() < 0.1);
    }

    #[test]
    fn latest_cpu_returns_most_recent() {
        let mut buf = MetricsRingBuffer::new();
        buf.push(sample(25.0, 0));
        buf.push(sample(75.0, 0));
        assert!((buf.latest_cpu().unwrap() - 75.0).abs() < 0.1);
    }

    // --- LoadPredictor ---

    #[test]
    fn predict_stable_load() {
        let predictor = LoadPredictor::new();
        let mut buf = MetricsRingBuffer::new();
        // Sabit 30% CPU.
        for _ in 0..30 {
            buf.push(sample(30.0, 5));
        }
        let forecast = predictor.predict(&buf, 5);
        // Sabit yük → tahmin ~30% civarı olmalı.
        assert!(
            (forecast.predicted_cpu - 30.0).abs() < 5.0,
            "predicted: {}",
            forecast.predicted_cpu
        );
        assert!(forecast.confidence > 0.5);
    }

    #[test]
    fn predict_rising_load() {
        let predictor = LoadPredictor::new();
        let mut buf = MetricsRingBuffer::new();
        // Artan yük: 10, 15, 20, 25, ..., 60.
        for i in 0..11 {
            buf.push(sample(10.0 + i as f64 * 5.0, 0));
        }
        let forecast = predictor.predict(&buf, 5);
        // Trend yukarı → tahmin son değerden (60) yüksek olmalı.
        assert!(
            forecast.predicted_cpu > 60.0,
            "predicted: {}",
            forecast.predicted_cpu
        );
    }

    #[test]
    fn predict_empty_buffer() {
        let predictor = LoadPredictor::new();
        let buf = MetricsRingBuffer::new();
        let forecast = predictor.predict(&buf, 5);
        assert!((forecast.confidence - 0.0).abs() < 0.01);
    }

    // --- PredictiveScheduler ---

    #[test]
    fn scheduler_selects_least_loaded() {
        let mut sched = PredictiveScheduler::new();
        let n1 = NodeId::new();
        let n2 = NodeId::new();

        // Node1: yüksek yük.
        for _ in 0..10 {
            sched.record_metrics(n1, sample(80.0, 10));
        }
        // Node2: düşük yük.
        for _ in 0..10 {
            sched.record_metrics(n2, sample(20.0, 2));
        }

        let decision = sched.select_best_node(&[n1, n2]).unwrap();
        assert_eq!(decision.target_node, n2);
        assert!(decision.predicted_load < 40.0);
    }

    #[test]
    fn scheduler_handles_no_candidates() {
        let sched = PredictiveScheduler::new();
        assert!(sched.select_best_node(&[]).is_none());
    }

    #[test]
    fn scheduler_tracks_node_count() {
        let mut sched = PredictiveScheduler::new();
        let n1 = NodeId::new();
        let n2 = NodeId::new();
        sched.record_metrics(n1, sample(50.0, 0));
        sched.record_metrics(n2, sample(50.0, 0));
        assert_eq!(sched.node_count(), 2);
    }

    #[test]
    fn forecast_all_returns_all_nodes() {
        let mut sched = PredictiveScheduler::new();
        let n1 = NodeId::new();
        let n2 = NodeId::new();
        let n3 = NodeId::new();
        for n in [n1, n2, n3] {
            for _ in 0..5 {
                sched.record_metrics(n, sample(30.0, 2));
            }
        }
        let forecasts = sched.forecast_all();
        assert_eq!(forecasts.len(), 3);
    }
}
