//! Distributed task sistemi için temel tipler.
//!
//! Zenith'in uzun vadeli hedefi: herhangi bir node'dan gönderilen bir task,
//! cluster'daki en uygun node'da çalıştırılır.
//!
//! Tasarım prensipleri:
//! - Task'lar serileştirilebilir (serde) — wire üzerinden taşınır
//! - Öncelik sistemi: CRITICAL > HIGH > NORMAL > LOW (Python versiyonundan)
//! - Task gereksinimler taşır (capability requirement) — scheduler bunu kullanır
//! - Task state machine: Pending → Assigned → Running → Completed/Failed

use serde::{Deserialize, Serialize};
use std::fmt;

use crate::capability::CapabilityRequirement;
use crate::types::NodeId;

// ---------------------------------------------------------------------------
// TaskId
// ---------------------------------------------------------------------------

/// Unique task tanımlayıcısı.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TaskId(uuid::Uuid);

impl TaskId {
    #[must_use]
    pub fn new() -> Self {
        Self(uuid::Uuid::new_v4())
    }
}

impl Default for TaskId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::str::FromStr for TaskId {
    type Err = uuid::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(s.parse()?))
    }
}

// ---------------------------------------------------------------------------
// TaskPriority
// ---------------------------------------------------------------------------

/// Task önceliği — yüksek öncelikli task'lar kuyrukta öne geçer.
///
/// Python versiyonundaki Priority enum'unun Rust karşılığı.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum TaskPriority {
    Low = 0,
    #[default]
    Normal = 1,
    High = 2,
    Critical = 3,
}

impl fmt::Display for TaskPriority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Low => write!(f, "LOW"),
            Self::Normal => write!(f, "NORMAL"),
            Self::High => write!(f, "HIGH"),
            Self::Critical => write!(f, "CRITICAL"),
        }
    }
}

// ---------------------------------------------------------------------------
// TaskStatus
// ---------------------------------------------------------------------------

/// Task'ın yaşam döngüsü durumu.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    /// Kuyrukta bekliyor — henüz node atanmadı.
    Pending,
    /// Node atandı — çalıştırılmayı bekliyor.
    Assigned { node_id: NodeId },
    /// Çalışıyor.
    Running { node_id: NodeId },
    /// Başarıyla tamamlandı.
    Completed { node_id: NodeId },
    /// Hatayla sonuçlandı.
    Failed { reason: String },
    /// Zaman aşımına uğradı.
    TimedOut,
    /// İptal edildi.
    Cancelled,
}

impl TaskStatus {
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Completed { .. } | Self::Failed { .. } | Self::TimedOut | Self::Cancelled
        )
    }

    #[must_use]
    pub fn is_active(&self) -> bool {
        matches!(self, Self::Assigned { .. } | Self::Running { .. })
    }
}

impl fmt::Display for TaskStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pending => write!(f, "PENDING"),
            Self::Assigned { node_id } => write!(f, "ASSIGNED({node_id})"),
            Self::Running { node_id } => write!(f, "RUNNING({node_id})"),
            Self::Completed { node_id } => write!(f, "COMPLETED({node_id})"),
            Self::Failed { reason } => write!(f, "FAILED({reason})"),
            Self::TimedOut => write!(f, "TIMED_OUT"),
            Self::Cancelled => write!(f, "CANCELLED"),
        }
    }
}

// ---------------------------------------------------------------------------
// Task
// ---------------------------------------------------------------------------

/// Dağıtık görev tanımı.
///
/// `command`: task'ın ne yapacağını tanımlar — şimdilik opaque bytes.
/// İleride: fonksiyon adı + argümanlar (Python'daki TaskRegistry gibi).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Task {
    pub id: TaskId,
    pub priority: TaskPriority,
    /// Task'ın çalışabilmesi için gereken minimum gereksinimler.
    pub requirements: CapabilityRequirement,
    /// Görev komutu — opaque payload. Executor bu veriyi yorumlar.
    pub command: Vec<u8>,
    /// İnsan okunabilir açıklama (log ve debug için).
    pub description: String,
    /// Oluşturulma zamanı (epoch ms).
    pub created_at: u64,
    /// Zaman aşımı süresi (ms). 0 = sınırsız.
    pub timeout_ms: u64,
    /// Görevi oluşturan node.
    pub origin: NodeId,
    /// Retry sayacı — her retry'da artar. Zombi execution'ları reddetmek için.
    #[serde(default)]
    pub generation: u32,
}

impl Task {
    /// Yeni task oluşturur.
    #[must_use]
    pub fn new(
        origin: NodeId,
        command: Vec<u8>,
        description: impl Into<String>,
        priority: TaskPriority,
    ) -> Self {
        Self {
            id: TaskId::new(),
            priority,
            requirements: CapabilityRequirement::any(),
            command,
            description: description.into(),
            created_at: crate::now_epoch_millis(),
            timeout_ms: 30_000, // 30 saniye varsayılan
            origin,
            generation: 0,
        }
    }

    /// Belirli gereksinimler ile task oluşturur.
    #[must_use]
    pub fn with_requirements(mut self, req: CapabilityRequirement) -> Self {
        self.requirements = req;
        self
    }

    /// Timeout ayarlar.
    #[must_use]
    pub fn with_timeout(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }
}

// ---------------------------------------------------------------------------
// TaskResult
// ---------------------------------------------------------------------------

/// Task çalıştırma sonucu.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskResult {
    pub task_id: TaskId,
    pub executor: NodeId,
    pub status: TaskStatus,
    /// Çıktı verisi — başarı durumunda dolu.
    pub output: Vec<u8>,
    /// Hata mesajı — hata durumunda dolu.
    pub error: Option<String>,
    /// Çalışma süresi (ms).
    pub duration_ms: u64,
    /// Tamamlanma zamanı (epoch ms).
    pub completed_at: u64,
    /// Task generation — retry sayacı. Eski generation sonuçları reddedilir.
    #[serde(default)]
    pub generation: u32,
    /// Kriptografik fence token — execution yetkilendirme kanıtı.
    #[serde(default)]
    pub fence_token: Option<Vec<u8>>,
}

impl TaskResult {
    #[must_use]
    pub fn success(task_id: TaskId, executor: NodeId, output: Vec<u8>, duration_ms: u64) -> Self {
        Self {
            task_id,
            executor,
            status: TaskStatus::Completed { node_id: executor },
            output,
            error: None,
            duration_ms,
            completed_at: crate::now_epoch_millis(),
            generation: 0,
            fence_token: None,
        }
    }

    #[must_use]
    pub fn failure(task_id: TaskId, executor: NodeId, reason: String, duration_ms: u64) -> Self {
        Self {
            task_id,
            executor,
            status: TaskStatus::Failed {
                reason: reason.clone(),
            },
            output: vec![],
            error: Some(reason),
            duration_ms,
            completed_at: crate::now_epoch_millis(),
            generation: 0,
            fence_token: None,
        }
    }

    /// Generation (retry sayacı) ayarlar.
    #[must_use]
    pub fn with_generation(mut self, generation: u32) -> Self {
        self.generation = generation;
        self
    }

    /// Kriptografik fence token ekler.
    #[must_use]
    pub fn with_fence_token(mut self, token: Option<Vec<u8>>) -> Self {
        self.fence_token = token;
        self
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_id_is_unique() {
        let a = TaskId::new();
        let b = TaskId::new();
        assert_ne!(a, b);
    }

    #[test]
    fn task_priority_ordering() {
        assert!(TaskPriority::Critical > TaskPriority::High);
        assert!(TaskPriority::High > TaskPriority::Normal);
        assert!(TaskPriority::Normal > TaskPriority::Low);
    }

    #[test]
    fn task_status_terminal() {
        assert!(TaskStatus::Completed {
            node_id: NodeId::new()
        }
        .is_terminal());
        assert!(TaskStatus::Failed {
            reason: "err".into()
        }
        .is_terminal());
        assert!(TaskStatus::TimedOut.is_terminal());
        assert!(TaskStatus::Cancelled.is_terminal());
        assert!(!TaskStatus::Pending.is_terminal());
        assert!(!TaskStatus::Running {
            node_id: NodeId::new()
        }
        .is_terminal());
    }

    #[test]
    fn task_new_has_defaults() {
        let task = Task::new(
            NodeId::new(),
            b"echo hello".to_vec(),
            "test",
            TaskPriority::Normal,
        );
        assert_eq!(task.timeout_ms, 30_000);
        assert_eq!(task.priority, TaskPriority::Normal);
    }

    #[test]
    fn task_result_success() {
        let tid = TaskId::new();
        let nid = NodeId::new();
        let res = TaskResult::success(tid, nid, b"ok".to_vec(), 100);
        assert!(res.status.is_terminal());
        assert!(res.error.is_none());
    }

    #[test]
    fn task_serializes() {
        let task = Task::new(NodeId::new(), b"cmd".to_vec(), "test", TaskPriority::High);
        let json = serde_json::to_string(&task).unwrap();
        let back: Task = serde_json::from_str(&json).unwrap();
        assert_eq!(task.id, back.id);
        assert_eq!(back.priority, TaskPriority::High);
    }
}
