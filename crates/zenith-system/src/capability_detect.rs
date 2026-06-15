//! Node capability tespiti — OS kaynaklarını okuyarak `NodeCapability` üretir.
//!
//! Platform bağımsız çalışır: Linux, Windows, Android, macOS.
//! Okuma başarısız olursa güvenli varsayılan değerler kullanılır.

use tracing::warn;
use zenith_core::{Arch, CapabilityFlags, NodeCapability, OsKind};

/// Mevcut sistemin capability'sini tespit eder.
///
/// Hata toleranslıdır: bir değer okunamazsa güvenli minimum kullanılır.
#[must_use]
pub fn detect() -> NodeCapability {
    NodeCapability {
        cpu_cores: detect_cpu_cores(),
        ram_mb: detect_ram_mb(),
        disk_mb: detect_disk_mb(),
        os: OsKind::current(),
        arch: Arch::current(),
        features: detect_features(),
    }
}

fn detect_cpu_cores() -> u32 {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(1);
    cores.max(1)
}

// ═══════════════════════════════════════════════════════════════════════════════
// RAM detection — platform-specific
// ═══════════════════════════════════════════════════════════════════════════════

#[cfg(target_os = "linux")]
fn detect_ram_mb() -> u64 {
    match std::fs::read_to_string("/proc/meminfo") {
        Ok(content) => {
            for line in content.lines() {
                if let Some(rest) = line.strip_prefix("MemTotal:") {
                    let kb: u64 = rest
                        .split_whitespace()
                        .next()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(512 * 1024);
                    return kb / 1024;
                }
            }
            warn!("MemTotal /proc/meminfo'da bulunamadı");
            512
        }
        Err(e) => {
            warn!(error = %e, "/proc/meminfo okunamadı");
            512
        }
    }
}

#[cfg(target_os = "windows")]
fn detect_ram_mb() -> u64 {
    #[repr(C)]
    struct MemoryStatusEx {
        dw_length: u32,
        dw_memory_load: u32,
        ull_total_phys: u64,
        ull_avail_phys: u64,
        ull_total_page_file: u64,
        ull_avail_page_file: u64,
        ull_total_virtual: u64,
        ull_avail_virtual: u64,
        ull_avail_extended_virtual: u64,
    }

    extern "system" {
        fn GlobalMemoryStatusEx(buf: *mut MemoryStatusEx) -> i32;
    }

    unsafe {
        let mut status: MemoryStatusEx = std::mem::zeroed();
        status.dw_length = std::mem::size_of::<MemoryStatusEx>() as u32;
        if GlobalMemoryStatusEx(&mut status) != 0 {
            status.ull_total_phys / (1024 * 1024)
        } else {
            warn!("GlobalMemoryStatusEx başarısız");
            512
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
fn detect_ram_mb() -> u64 {
    512
}

// ═══════════════════════════════════════════════════════════════════════════════
// Disk detection — platform-specific
// ═══════════════════════════════════════════════════════════════════════════════

#[cfg(target_os = "linux")]
fn detect_disk_mb() -> u64 {
    use std::ffi::CString;

    let paths = ["/data", "/"];
    for path in &paths {
        if let Ok(cpath) = CString::new(*path) {
            let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
            let ret = unsafe { libc::statvfs(cpath.as_ptr(), &mut stat) };
            if ret == 0 {
                let available_bytes = stat.f_bavail as u64 * stat.f_frsize as u64;
                return available_bytes / (1024 * 1024);
            }
        }
    }
    warn!("disk alanı tespit edilemedi");
    1024
}

#[cfg(target_os = "windows")]
fn detect_disk_mb() -> u64 {
    extern "system" {
        fn GetDiskFreeSpaceExW(
            directory: *const u16,
            free_bytes_available: *mut u64,
            total_bytes: *mut u64,
            total_free_bytes: *mut u64,
        ) -> i32;
    }

    // C:\ dizini — UTF-16
    let path: Vec<u16> = "C:\\\0".encode_utf16().collect();
    let mut free_bytes: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut total_free: u64 = 0;

    let ret = unsafe {
        GetDiskFreeSpaceExW(
            path.as_ptr(),
            &mut free_bytes,
            &mut total_bytes,
            &mut total_free,
        )
    };

    if ret != 0 {
        free_bytes / (1024 * 1024)
    } else {
        warn!("GetDiskFreeSpaceExW başarısız");
        1024
    }
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
fn detect_disk_mb() -> u64 {
    1024
}

fn detect_features() -> CapabilityFlags {
    CapabilityFlags::ALL_BASIC
}

// ═══════════════════════════════════════════════════════════════════════════════
// Runtime metrics — anlık CPU/RAM kullanımı
// ═══════════════════════════════════════════════════════════════════════════════

/// Anlık RAM kullanımını MB cinsinden döner.
#[cfg(target_os = "linux")]
#[must_use]
pub fn measure_ram_used_mb() -> u64 {
    match std::fs::read_to_string("/proc/meminfo") {
        Ok(content) => {
            let mut total_kb = 0u64;
            let mut available_kb = 0u64;
            for line in content.lines() {
                if let Some(rest) = line.strip_prefix("MemTotal:") {
                    total_kb = rest
                        .split_whitespace()
                        .next()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
                    available_kb = rest
                        .split_whitespace()
                        .next()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                }
            }
            total_kb.saturating_sub(available_kb) / 1024
        }
        Err(_) => 0,
    }
}

#[cfg(target_os = "windows")]
#[must_use]
pub fn measure_ram_used_mb() -> u64 {
    #[repr(C)]
    struct MemoryStatusEx {
        dw_length: u32,
        dw_memory_load: u32,
        ull_total_phys: u64,
        ull_avail_phys: u64,
        ull_total_page_file: u64,
        ull_avail_page_file: u64,
        ull_total_virtual: u64,
        ull_avail_virtual: u64,
        ull_avail_extended_virtual: u64,
    }

    extern "system" {
        fn GlobalMemoryStatusEx(buf: *mut MemoryStatusEx) -> i32;
    }

    unsafe {
        let mut status: MemoryStatusEx = std::mem::zeroed();
        status.dw_length = std::mem::size_of::<MemoryStatusEx>() as u32;
        if GlobalMemoryStatusEx(&mut status) != 0 {
            (status.ull_total_phys - status.ull_avail_phys) / (1024 * 1024)
        } else {
            0
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
#[must_use]
pub fn measure_ram_used_mb() -> u64 {
    0
}

/// Anlık CPU kullanım yüzdesini döner (0.0–100.0).
#[cfg(target_os = "linux")]
#[must_use]
pub fn measure_cpu_percent() -> f32 {
    use std::sync::Mutex;
    use std::sync::OnceLock;

    static PREV: OnceLock<Mutex<(u64, u64)>> = OnceLock::new();

    let (idle, total) = match read_proc_stat() {
        Some(v) => v,
        None => return 0.0,
    };

    let prev = PREV.get_or_init(|| Mutex::new((idle, total)));
    let mut lock = prev.lock().unwrap_or_else(|e| e.into_inner());
    let (prev_idle, prev_total) = *lock;
    *lock = (idle, total);

    let d_total = total.saturating_sub(prev_total);
    let d_idle = idle.saturating_sub(prev_idle);

    if d_total == 0 {
        return 0.0;
    }

    let usage = 1.0 - (d_idle as f32 / d_total as f32);
    (usage * 100.0).clamp(0.0, 100.0)
}

#[cfg(target_os = "linux")]
fn read_proc_stat() -> Option<(u64, u64)> {
    let content = std::fs::read_to_string("/proc/stat").ok()?;
    let line = content.lines().find(|l| l.starts_with("cpu "))?;
    let vals: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .filter_map(|s| s.parse().ok())
        .collect();
    if vals.len() < 4 {
        return None;
    }
    let idle = vals[3] + vals.get(4).unwrap_or(&0);
    let total: u64 = vals.iter().sum();
    Some((idle, total))
}

#[cfg(target_os = "windows")]
#[must_use]
pub fn measure_cpu_percent() -> f32 {
    use std::sync::Mutex;
    use std::sync::OnceLock;

    #[repr(C)]
    #[derive(Copy, Clone)]
    struct FileTime {
        dw_low: u32,
        dw_high: u32,
    }

    impl FileTime {
        fn to_u64(self) -> u64 {
            ((self.dw_high as u64) << 32) | (self.dw_low as u64)
        }
    }

    extern "system" {
        fn GetSystemTimes(idle: *mut FileTime, kernel: *mut FileTime, user: *mut FileTime) -> i32;
    }

    static PREV: OnceLock<Mutex<(u64, u64)>> = OnceLock::new();

    let mut idle_ft: FileTime = unsafe { std::mem::zeroed() };
    let mut kernel_ft: FileTime = unsafe { std::mem::zeroed() };
    let mut user_ft: FileTime = unsafe { std::mem::zeroed() };

    let ret = unsafe { GetSystemTimes(&mut idle_ft, &mut kernel_ft, &mut user_ft) };
    if ret == 0 {
        return 0.0;
    }

    let idle = idle_ft.to_u64();
    let total = kernel_ft.to_u64() + user_ft.to_u64();

    let prev = PREV.get_or_init(|| Mutex::new((idle, total)));
    let mut lock = prev.lock().unwrap_or_else(|e| e.into_inner());
    let (prev_idle, prev_total) = *lock;
    *lock = (idle, total);

    let d_total = total.saturating_sub(prev_total);
    let d_idle = idle.saturating_sub(prev_idle);

    if d_total == 0 {
        return 0.0;
    }

    let usage = 1.0 - (d_idle as f32 / d_total as f32);
    (usage * 100.0).clamp(0.0, 100.0)
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
#[must_use]
pub fn measure_cpu_percent() -> f32 {
    0.0
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detect_returns_valid_capability() {
        let cap = detect();
        assert!(cap.cpu_cores >= 1, "en az 1 CPU çekirdeği olmalı");
        assert!(cap.ram_mb >= 1, "RAM MB en az 1 olmalı");
        assert!(cap.disk_mb >= 1, "disk MB en az 1 olmalı");
    }

    #[test]
    fn detect_has_basic_features() {
        let cap = detect();
        assert!(cap.features.contains(CapabilityFlags::STORAGE));
        assert!(cap.features.contains(CapabilityFlags::COMPUTE));
    }

    #[test]
    fn detect_arch_matches_compile_target() {
        let cap = detect();
        #[cfg(target_arch = "x86_64")]
        assert_eq!(cap.arch, zenith_core::Arch::X86_64);
        #[cfg(target_arch = "aarch64")]
        assert_eq!(cap.arch, zenith_core::Arch::Aarch64);
    }

    #[test]
    fn detect_os_matches_compile_target() {
        let cap = detect();
        #[cfg(target_os = "linux")]
        assert_eq!(cap.os, zenith_core::OsKind::Linux);
        #[cfg(target_os = "windows")]
        assert_eq!(cap.os, zenith_core::OsKind::Windows);
    }

    #[test]
    fn cpu_percent_in_range() {
        let pct = measure_cpu_percent();
        assert!((0.0..=100.0).contains(&pct));
    }

    #[test]
    fn ram_used_is_reasonable() {
        let used = measure_ram_used_mb();
        // CI'da 0 olabilir (non-Linux), lokal'de 0'dan büyük olmalı
        #[cfg(target_os = "linux")]
        assert!(used > 0, "Linux'ta RAM kullanımı 0'dan büyük olmalı");
        let _ = used; // suppress unused warning on non-Linux
    }
}
