//! Node capability sistemi — distributed task routing'in temeli.
//!
//! Her node sahip olduğu kaynakları ve yetenekleri duyurur.
//! Task scheduler, bu bilgiyi kullanarak "bu görevi kim çalıştırabilir?"
//! sorusunu yanıtlar.
//!
//! Tasarım prensibi: capability'ler immutable snapshot'lardır.
//! Node runtime'da değişse bile (RAM azalsa, CPU yüklense),
//! capability objesi sabit kalır — dinamik yük `NodeLoad` ile ayrı tutulur.

use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// OsKind — işletim sistemi türü
// ---------------------------------------------------------------------------

/// Zenith'in desteklediği işletim sistemi türleri.
///
/// Heterogen cluster desteği için tasarlandı: Linux, Windows ve Android
/// aynı cluster içinde çalışabilir.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OsKind {
    Linux,
    Windows,
    Android,
    MacOs,
    Other,
}

impl OsKind {
    /// Mevcut platformu tespit eder.
    #[must_use]
    pub fn current() -> Self {
        #[cfg(target_os = "linux")]
        {
            // Android da Linux kernel kullanır — /proc/sys/kernel/ostype kontrol et.
            if std::path::Path::new("/proc/sys/kernel/ostype").exists() {
                if let Ok(os) = std::fs::read_to_string("/proc/sys/kernel/ostype") {
                    if os.trim().eq_ignore_ascii_case("Linux") {
                        // Android check: /system/build.prop varlığı
                        if std::path::Path::new("/system/build.prop").exists() {
                            return Self::Android;
                        }
                    }
                }
            }
            Self::Linux
        }
        #[cfg(target_os = "windows")]
        {
            Self::Windows
        }
        #[cfg(target_os = "macos")]
        {
            Self::MacOs
        }
        #[cfg(not(any(target_os = "linux", target_os = "windows", target_os = "macos")))]
        {
            Self::Other
        }
    }
}

impl std::fmt::Display for OsKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Linux => write!(f, "linux"),
            Self::Windows => write!(f, "windows"),
            Self::Android => write!(f, "android"),
            Self::MacOs => write!(f, "macos"),
            Self::Other => write!(f, "other"),
        }
    }
}

// ---------------------------------------------------------------------------
// Arch — CPU mimarisi
// ---------------------------------------------------------------------------

/// CPU mimarisi.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Arch {
    X86_64,
    Aarch64,
    Armv7,
    Riscv64,
    Other,
}

impl Arch {
    /// Mevcut CPU mimarisini tespit eder.
    #[must_use]
    pub fn current() -> Self {
        #[cfg(target_arch = "x86_64")]
        return Self::X86_64;
        #[cfg(target_arch = "aarch64")]
        return Self::Aarch64;
        #[cfg(target_arch = "arm")]
        return Self::Armv7;
        #[cfg(target_arch = "riscv64")]
        return Self::Riscv64;
        #[cfg(not(any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "arm",
            target_arch = "riscv64"
        )))]
        return Self::Other;
    }
}

impl std::fmt::Display for Arch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::X86_64 => write!(f, "x86_64"),
            Self::Aarch64 => write!(f, "aarch64"),
            Self::Armv7 => write!(f, "armv7"),
            Self::Riscv64 => write!(f, "riscv64"),
            Self::Other => write!(f, "other"),
        }
    }
}

// ---------------------------------------------------------------------------
// NodeCapability — bir node'un statik yetenekleri
// ---------------------------------------------------------------------------

/// Bir node'un statik kaynak ve yetenek snapshot'ı.
///
/// Discovery announce'a dahil edilir ve PeerRegistry'de saklanır.
/// Task scheduler, bu bilgiyi kullanarak uygun node'u seçer.
///
/// "Statik" derken: bu bilgiler node restart olmadan değişmez.
/// Dinamik yük (anlık CPU/RAM kullanımı) `NodeLoad` ile ayrı tutulur.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeCapability {
    /// CPU çekirdek sayısı (logical).
    pub cpu_cores: u32,
    /// Toplam RAM — megabyte cinsinden.
    pub ram_mb: u64,
    /// Kullanılabilir disk — megabyte cinsinden.
    pub disk_mb: u64,
    /// İşletim sistemi.
    pub os: OsKind,
    /// CPU mimarisi.
    pub arch: Arch,
    /// Node'un sunduğu özellik bayrakları.
    pub features: CapabilityFlags,
}

impl NodeCapability {
    /// Minimal capability — test ve varsayılan için.
    #[must_use]
    pub fn minimal() -> Self {
        Self {
            cpu_cores: 1,
            ram_mb: 512,
            disk_mb: 1024,
            os: OsKind::current(),
            arch: Arch::current(),
            features: CapabilityFlags::default(),
        }
    }

    /// Bu node verilen capability gereksinimlerini karşılıyor mu?
    #[must_use]
    pub fn satisfies(&self, req: &CapabilityRequirement) -> bool {
        self.cpu_cores >= req.min_cpu_cores
            && self.ram_mb >= req.min_ram_mb
            && self.disk_mb >= req.min_disk_mb
            && (req.os.is_none() || req.os == Some(self.os))
            && (req.arch.is_none() || req.arch == Some(self.arch))
            && self.features.contains(req.required_features)
    }
}

// ---------------------------------------------------------------------------
// CapabilityFlags — özellik bayrakları
// ---------------------------------------------------------------------------

/// Node'un sunduğu özellikler — bit flag olarak tutulur.
///
/// İleride: GPU compute, TPU, specific hardware accelerators eklenebilir.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CapabilityFlags(pub u32);

impl CapabilityFlags {
    /// Chunk storage yapabilir.
    pub const STORAGE: Self = Self(1 << 0);
    /// Compute task çalıştırabilir.
    pub const COMPUTE: Self = Self(1 << 1);
    /// GPU var.
    pub const GPU: Self = Self(1 << 2);
    /// TLS destekli.
    pub const TLS: Self = Self(1 << 3);
    /// Raft consensus'ta OY KULLANABİLİR.
    ///
    /// Raft 3-7 üye için tasarlanmıştır: quorum, üye sayısıyla birlikte
    /// büyür ve seçim/commit gecikmesi artar. Büyük cluster'larda yalnızca
    /// birkaç node bu bayrağı taşımalı; bayrağı olmayanlar learner olur —
    /// replikasyon alır, oy kullanmaz. Bayrak discovery anonsuyla yayılır.
    pub const CONSENSUS_VOTER: Self = Self(1 << 4);

    /// Tüm temel özellikler.
    pub const ALL_BASIC: Self = Self(Self::STORAGE.0 | Self::COMPUTE.0 | Self::TLS.0);

    #[must_use]
    pub fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    #[must_use]
    pub fn with(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

// ---------------------------------------------------------------------------
// NodeLoad — dinamik kaynak kullanımı
// ---------------------------------------------------------------------------

/// Bir node'un anlık kaynak kullanımı.
///
/// `NodeCapability`'den farklı olarak bu değerler sürekli değişir.
/// Her node periyodik olarak kendi yük bilgisini broadcast eder.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct NodeLoad {
    /// CPU kullanımı — yüzde [0.0, 100.0].
    pub cpu_percent: f32,
    /// Kullanılan RAM — megabyte.
    pub ram_used_mb: u64,
    /// Aktif task sayısı.
    pub active_tasks: u32,
    /// Aktif bağlantı sayısı.
    pub active_connections: u32,
    /// Ölçüm zamanı (epoch ms).
    pub measured_at: u64,

    // --- Aşağıdakiler kümedeki her makinenin durumunu dışarıdan
    // görebilmek için yayınlanır. Eski sürümlerden gelen mesajlarda
    // bulunmayabilir; `serde(default)` ile 0 kabul edilir. ---
    /// Bu makinede saklanan toplam veri — bayt.
    #[serde(default)]
    pub bytes_stored: u64,
    /// Bu makinede duran parça sayısı.
    #[serde(default)]
    pub chunks_stored: u64,
    /// Makinenin açık kalma süresi — saniye.
    #[serde(default)]
    pub uptime_secs: u64,
}

impl NodeLoad {
    /// Boş (sıfır yük) — yeni node veya bilinmiyor.
    #[must_use]
    pub fn zero() -> Self {
        Self::default()
    }

    /// Node'un meşgul olup olmadığını döner (CPU > %80 veya task sayısı yüksek).
    #[must_use]
    pub fn is_busy(&self) -> bool {
        self.cpu_percent > 80.0 || self.active_tasks > 100
    }

    /// Node'un yeni task kabul edebilecek kadar boş olup olmadığını döner.
    #[must_use]
    pub fn can_accept_task(&self) -> bool {
        self.cpu_percent < 90.0 && self.active_tasks < 200
    }
}

/// Bir task'ın çalışabilmesi için gereken minimum gereksinimler.
///
/// Task scheduler, cluster'daki node'ları tarar ve bu gereksinimleri
/// karşılayan node'lara task atar.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CapabilityRequirement {
    pub min_cpu_cores: u32,
    pub min_ram_mb: u64,
    pub min_disk_mb: u64,
    /// `None` = herhangi bir OS
    pub os: Option<OsKind>,
    /// `None` = herhangi bir arch
    pub arch: Option<Arch>,
    pub required_features: CapabilityFlags,
}

impl CapabilityRequirement {
    /// Gereksinim yok — herhangi bir node çalıştırabilir.
    #[must_use]
    pub fn any() -> Self {
        Self::default()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn os_kind_current_is_valid() {
        let os = OsKind::current();
        // Sadece geçerli bir varyant döndüğünü doğrula.
        let s = os.to_string();
        assert!(!s.is_empty());
    }

    #[test]
    fn arch_current_is_valid() {
        let arch = Arch::current();
        let s = arch.to_string();
        assert!(!s.is_empty());
    }

    #[test]
    fn minimal_capability_satisfies_any_requirement() {
        let cap = NodeCapability::minimal();
        let req = CapabilityRequirement::any();
        assert!(cap.satisfies(&req));
    }

    #[test]
    fn capability_requirement_cpu_check() {
        let cap = NodeCapability {
            cpu_cores: 4,
            ..NodeCapability::minimal()
        };
        let req_ok = CapabilityRequirement {
            min_cpu_cores: 4,
            ..Default::default()
        };
        let req_fail = CapabilityRequirement {
            min_cpu_cores: 8,
            ..Default::default()
        };
        assert!(cap.satisfies(&req_ok));
        assert!(!cap.satisfies(&req_fail));
    }

    #[test]
    fn capability_requirement_ram_check() {
        let cap = NodeCapability {
            ram_mb: 4096,
            ..NodeCapability::minimal()
        };
        let req_ok = CapabilityRequirement {
            min_ram_mb: 2048,
            ..Default::default()
        };
        let req_fail = CapabilityRequirement {
            min_ram_mb: 8192,
            ..Default::default()
        };
        assert!(cap.satisfies(&req_ok));
        assert!(!cap.satisfies(&req_fail));
    }

    #[test]
    fn capability_flags_contains() {
        let flags = CapabilityFlags::STORAGE.with(CapabilityFlags::COMPUTE);
        assert!(flags.contains(CapabilityFlags::STORAGE));
        assert!(flags.contains(CapabilityFlags::COMPUTE));
        assert!(!flags.contains(CapabilityFlags::GPU));
    }

    #[test]
    fn capability_requirement_os_check() {
        let cap = NodeCapability {
            os: OsKind::Linux,
            ..NodeCapability::minimal()
        };
        let req_ok = CapabilityRequirement {
            os: Some(OsKind::Linux),
            ..Default::default()
        };
        let req_fail = CapabilityRequirement {
            os: Some(OsKind::Windows),
            ..Default::default()
        };
        assert!(cap.satisfies(&req_ok));
        assert!(!cap.satisfies(&req_fail));
    }

    #[test]
    fn capability_serializes_and_deserializes() {
        let cap = NodeCapability {
            cpu_cores: 8,
            ram_mb: 16384,
            disk_mb: 512000,
            os: OsKind::Linux,
            arch: Arch::X86_64,
            features: CapabilityFlags::ALL_BASIC,
        };
        let json = serde_json::to_string(&cap).unwrap();
        let back: NodeCapability = serde_json::from_str(&json).unwrap();
        assert_eq!(cap, back);
    }
}
