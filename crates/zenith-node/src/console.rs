//! Windows konsol penceresi yönetimi.
//!
//! Masaüstünden çift tıklandığında arkada siyah bir terminal penceresi
//! duruyordu — bir masaüstü uygulamasından beklenmeyen bir görüntü.
//!
//! Pencereyi koşulsuz kapatmak (`windows_subsystem = "windows"`) çözüm
//! değil: o zaman terminalden çalıştıran biri de hiçbir çıktı göremez.
//! Bu yüzden ayrım yapıyoruz — konsola bağlı TEK süreç bizsek pencereyi
//! bize Explorer açmış demektir, gizleriz. Bir kabuktan çalıştırıldıysak
//! konsolu paylaşan başka süreç (kabuk) vardır, dokunmayız.

/// Explorer'dan açıldıysak konsol penceresini gizler.
///
/// Döndürür: pencere gizlendi mi. Gizlendiyse çağıran taraf logları
/// dosyaya yazmalıdır, aksi hâlde çıktı hiçbir yere gitmez.
#[cfg(windows)]
pub fn hide_if_launched_from_explorer() -> bool {
    use core::ffi::c_void;

    extern "system" {
        fn GetConsoleWindow() -> *mut c_void;
        fn GetConsoleProcessList(process_list: *mut u32, count: u32) -> u32;
        fn ShowWindow(hwnd: *mut c_void, cmd: i32) -> i32;
    }
    const SW_HIDE: i32 = 0;

    // SAFETY: her iki çağrı da salt okuma; tampon boyutu doğru verilir.
    unsafe {
        let mut pids = [0u32; 8];
        let attached = GetConsoleProcessList(pids.as_mut_ptr(), pids.len() as u32);

        // 0 = konsol yok (servis/yönlendirme). 1 = yalnızca biz varız,
        // yani pencereyi Explorer bizim için açtı.
        if attached != 1 {
            return false;
        }

        let hwnd = GetConsoleWindow();
        if hwnd.is_null() {
            return false;
        }
        ShowWindow(hwnd, SW_HIDE);
        true
    }
}

#[cfg(not(windows))]
pub fn hide_if_launched_from_explorer() -> bool {
    false
}
