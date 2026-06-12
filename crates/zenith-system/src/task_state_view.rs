//! Cluster-wide task state görünümü — CRDT merge ile conflict-free.
//!
//! Her node, gossip yoluyla aldığı task state güncellemelerini
//! bu yapıda saklar. Generation-aware monotonic merge garantisi
//! sayesinde, farklı node'lardan gelen çelişkili state'ler
//! otomatik olarak çözülür.
//!
//! Bu yapı `TaskTracker`'dan bağımsızdır:
//! - `TaskTracker`: sadece bu node'un oluşturduğu task'ları takip eder
//! - `TaskStateView`: cluster genelindeki tüm task'ların state'ini tutar

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::RwLock;
use tracing::debug;
use zenith_core::{NodeId, TaskId, TaskStatus};

/// Tek bir task'ın CRDT state'i.
#[derive(Debug, Clone, serde::Serialize)]
pub struct CrdtTaskState {
    pub task_id: TaskId,
    /// Retry sayacı — her retry'da artar. Yüksek generation her zaman kazanır.
    pub generation: u32,
    /// Monotonic task phase: Pending < Assigned < Running < Completed/Failed.
    pub status: TaskStatus,
    /// Task'ın atandığı node (varsa).
    pub assigned_to: Option<NodeId>,
    /// Son güncelleme zamanı (epoch ms).
    pub updated_at: u64,
    /// Son güncellemeyi yapan node.
    pub updated_by: NodeId,
}

impl CrdtTaskState {
    /// Phase'in numerik değeri — monotonic karşılaştırma için.
    pub fn phase_ord(&self) -> u8 {
        match &self.status {
            TaskStatus::Pending => 0,
            TaskStatus::Assigned { .. } => 1,
            TaskStatus::Running { .. } => 2,
            TaskStatus::Completed { .. } => 3,
            TaskStatus::Failed { .. } | TaskStatus::TimedOut | TaskStatus::Cancelled => 4,
        }
    }

    /// CRDT merge — generation-aware monotonic lattice.
    ///
    /// Kurallar:
    /// 1. Yüksek generation her zaman kazanır (retry = yeni epoch)
    /// 2. Aynı generation'da yüksek phase kazanır (monotonic ilerleme)
    /// 3. Aynı generation + aynı phase'de yeni timestamp kazanır (tie-break)
    ///
    /// Gemini'nin tespit ettiği bug'ın fix'i: saf monotonic lattice
    /// retry'da Failed(4) → Pending(0) geçişini engellerdi.
    /// Generation counter bu sorunu çözer.
    pub fn merge(&mut self, other: &CrdtTaskState) -> bool {
        // Kural 1: Yüksek generation kazanır.
        if other.generation > self.generation {
            *self = other.clone();
            return true;
        }

        // Farklı generation'da düşük olan reddedilir.
        if other.generation < self.generation {
            return false;
        }

        // Kural 2: Aynı generation, yüksek phase kazanır.
        if other.phase_ord() > self.phase_ord() {
            *self = other.clone();
            return true;
        }

        // Kural 3: Aynı generation + phase, yeni timestamp kazanır.
        if other.phase_ord() == self.phase_ord() && other.updated_at > self.updated_at {
            *self = other.clone();
            return true;
        }

        false
    }
}

/// Cluster-wide task state store — gossip ile senkronize.
#[derive(Debug)]
pub struct TaskStateView {
    states: RwLock<HashMap<TaskId, CrdtTaskState>>,
}

impl TaskStateView {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            states: RwLock::new(HashMap::new()),
        })
    }

    /// Gossip'ten gelen state'i merge et.
    /// `true` döner eğer state güncellendiyse.
    pub async fn merge_remote(
        &self,
        task_id: TaskId,
        generation: u32,
        status: TaskStatus,
        assigned_to: Option<NodeId>,
        updated_at: u64,
        updated_by: NodeId,
    ) -> bool {
        let incoming = CrdtTaskState {
            task_id,
            generation,
            status,
            assigned_to,
            updated_at,
            updated_by,
        };

        let mut states = self.states.write().await;

        match states.get_mut(&task_id) {
            Some(existing) => {
                let merged = existing.merge(&incoming);
                if merged {
                    debug!(
                        %task_id,
                        gen = incoming.generation,
                        "CRDT merge: state güncellendi"
                    );
                }
                merged
            }
            None => {
                // Yeni task — ilk kez görülüyor.
                debug!(
                    %task_id,
                    gen = incoming.generation,
                    "CRDT merge: yeni task eklendi"
                );
                states.insert(task_id, incoming);
                true
            }
        }
    }

    /// Tek bir task'ın state'ini getir.
    pub async fn get(&self, task_id: TaskId) -> Option<CrdtTaskState> {
        self.states.read().await.get(&task_id).cloned()
    }

    /// Tüm task state'lerini listele.
    pub async fn list_all(&self) -> Vec<CrdtTaskState> {
        self.states.read().await.values().cloned().collect()
    }

    /// Toplam tracked task sayısı.
    pub async fn count(&self) -> usize {
        self.states.read().await.len()
    }

    /// Belirli bir status'teki task sayısı.
    pub async fn count_by_phase(&self, phase: u8) -> usize {
        self.states
            .read()
            .await
            .values()
            .filter(|s| s.phase_ord() == phase)
            .count()
    }

    /// Tüm task state'lerinin SHA-256 digest'ini hesapla — anti-entropy karşılaştırması için.
    /// İki node'un digest'i eşleşiyorsa state'leri senkron demektir.
    pub async fn compute_digest(&self) -> Vec<u8> {
        use sha2::{Digest, Sha256};
        let states = self.states.read().await;
        let mut hasher = Sha256::new();

        // Deterministik sıralama — task_id'ye göre sort.
        let mut keys: Vec<_> = states.keys().collect();
        keys.sort_by_key(|k| k.to_string());

        for key in keys {
            if let Some(s) = states.get(key) {
                hasher.update(key.to_string().as_bytes());
                hasher.update(s.generation.to_be_bytes());
                hasher.update([s.phase_ord()]);
                hasher.update(s.updated_at.to_be_bytes());
            }
        }
        hasher.finalize().to_vec()
    }

    /// Digest'i hex string olarak döndür.
    pub async fn digest_hex(&self) -> String {
        self.compute_digest()
            .await
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use zenith_core::TaskId;

    fn make_state(gen: u32, status: TaskStatus, at: u64) -> CrdtTaskState {
        CrdtTaskState {
            task_id: TaskId::default(),
            generation: gen,
            status,
            assigned_to: None,
            updated_at: at,
            updated_by: NodeId::default(),
        }
    }

    #[test]
    fn higher_generation_wins() {
        let _node = NodeId::default();
        let mut s = make_state(
            0,
            TaskStatus::Failed {
                reason: "crash".into(),
            },
            100,
        );
        let other = make_state(1, TaskStatus::Pending, 101);
        assert!(s.merge(&other));
        assert_eq!(s.generation, 1);
        assert!(matches!(s.status, TaskStatus::Pending));
    }

    #[test]
    fn lower_generation_rejected() {
        let mut s = make_state(2, TaskStatus::Pending, 200);
        let other = make_state(
            1,
            TaskStatus::Completed {
                node_id: NodeId::default(),
            },
            300,
        );
        assert!(!s.merge(&other));
        assert_eq!(s.generation, 2);
    }

    #[test]
    fn same_gen_higher_phase_wins() {
        let _node = NodeId::default();
        let mut s = make_state(0, TaskStatus::Pending, 100);
        let other = make_state(
            0,
            TaskStatus::Assigned {
                node_id: NodeId::default(),
            },
            101,
        );
        assert!(s.merge(&other));
        assert!(matches!(s.status, TaskStatus::Assigned { .. }));
    }

    #[test]
    fn same_gen_lower_phase_rejected() {
        let _node = NodeId::default();
        let mut s = make_state(
            0,
            TaskStatus::Running {
                node_id: NodeId::default(),
            },
            100,
        );
        let other = make_state(
            0,
            TaskStatus::Assigned {
                node_id: NodeId::default(),
            },
            101,
        );
        assert!(!s.merge(&other));
        assert!(matches!(s.status, TaskStatus::Running { .. }));
    }

    #[test]
    fn same_gen_same_phase_newer_timestamp_wins() {
        let mut s = make_state(0, TaskStatus::Pending, 100);
        let other = make_state(0, TaskStatus::Pending, 200);
        assert!(s.merge(&other));
        assert_eq!(s.updated_at, 200);
    }

    #[test]
    fn retry_from_failed_to_pending() {
        // Gemini'nin tespit ettiği bug: Failed(4) → Pending(0) geçişi
        // generation artışı ile mümkün olmalı.
        let mut s = make_state(
            0,
            TaskStatus::Failed {
                reason: "timeout".into(),
            },
            100,
        );
        let retry = make_state(1, TaskStatus::Pending, 101);
        assert!(s.merge(&retry));
        assert_eq!(s.generation, 1);
        assert!(matches!(s.status, TaskStatus::Pending));
    }

    #[tokio::test]
    async fn view_merge_and_query() {
        let view = TaskStateView::new();
        let task_id = TaskId::default();
        let node = NodeId::default();

        // İlk ekleme.
        let added = view
            .merge_remote(task_id, 0, TaskStatus::Pending, None, 100, node)
            .await;
        assert!(added);
        assert_eq!(view.count().await, 1);

        // Aynı task, ileri phase.
        let updated = view
            .merge_remote(
                task_id,
                0,
                TaskStatus::Completed { node_id: node },
                None,
                200,
                node,
            )
            .await;
        assert!(updated);

        let state = view.get(task_id).await.unwrap();
        assert!(matches!(state.status, TaskStatus::Completed { .. }));
    }
}
