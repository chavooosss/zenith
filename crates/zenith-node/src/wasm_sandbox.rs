//! WASM sandbox — wasmtime ile güvenli untrusted kod çalıştırma.
//!
//! Özellikler:
//! - Epoch-based CPU interruption (sonsuz döngü koruması)
//! - Memory limitleri (OOM koruması)
//! - WASI subset (stdin/stdout I/O, dosya sistemi yok)
//! - Izole execution (ağ erişimi yok)

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use wasmtime::*;
use wasmtime_wasi::pipe::{MemoryInputPipe, MemoryOutputPipe};
use wasmtime_wasi::preview1::{self, WasiP1Ctx};
use wasmtime_wasi::WasiCtxBuilder;

/// Epoch sayacının artırılma sıklığı.
///
/// Timeout bu birim cinsinden ifade edilir: 10 ms'lik tick ile 5 sn'lik bir
/// timeout 500 tick eder. Daha küçük tick = daha hassas kesinti, daha çok
/// uyanma; 10 ms ikisi arasında makul bir denge.
const EPOCH_TICK: Duration = Duration::from_millis(10);

/// Arka plan tick thread'ini sandbox ile birlikte sonlandıran nöbetçi.
///
/// Sandbox düştüğünde bayrak kalkar ve thread bir sonraki tick'te çıkar;
/// aksi hâlde süreç boyunca yaşayan bir thread kalırdı.
#[derive(Debug)]
struct TickerGuard {
    stop: Arc<AtomicBool>,
}

impl Drop for TickerGuard {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

/// WASM execution sandbox.
///
/// Tek bir motor ve ona bağlı TEK bir tick thread'i tutar; birden çok
/// `execute` çağrısı için güvenle yeniden kullanılabilir.
///
/// # Neden çalıştırma başına thread değil?
///
/// Önceden her `execute` çağrısı, timeout süresi kadar uyuyup epoch'u artıran
/// bir thread açıyordu. `drop(JoinHandle)` thread'i durdurmaz — yalnızca
/// bırakır. Modül 1 ms'de bitse bile thread tam timeout boyunca yaşıyordu:
/// her çalıştırma bir thread sızıntısı demekti.
///
/// Daha sinsi olan: epoch sayacı MOTOR genelindedir. Aynı sandbox iki modülü
/// arka arkaya çalıştırırsa, biten ilkinin geciken thread'i epoch'u artırıp
/// ikinciyi vaktinden önce öldürebilirdi. Şu anki çağıranlar her görev için
/// yeni sandbox kurduğundan bu tetiklenmiyordu, ama API bunu davet ediyordu.
///
/// Tek ticker + tick cinsinden deadline her ikisini de çözer.
pub struct WasmSandbox {
    engine: Engine,
    /// Düşünce tick thread'ini durdurur.
    _ticker: TickerGuard,
}

impl std::fmt::Debug for WasmSandbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WasmSandbox").finish()
    }
}

/// WASM store state: WASI context + resource limiter.
struct SandboxState {
    wasi: WasiP1Ctx,
    limits: StoreLimits,
}

impl WasmSandbox {
    /// Yeni sandbox oluştur — epoch interruption aktif.
    ///
    /// Motor kurulumu (JIT hazırlığı) pahalıdır; mümkünse tek bir sandbox
    /// oluşturup tekrar tekrar kullanın.
    pub fn new() -> Result<Self> {
        let mut config = Config::new();
        config.epoch_interruption(true);
        // Cranelift JIT — hızlı execution.
        config.strategy(Strategy::Cranelift);

        let engine = Engine::new(&config)?;

        // Tek arka plan ticker: epoch'u sabit aralıkla artırır. Çalıştırma
        // başına thread açmak yerine bu thread paylaşılır ve sandbox ile
        // birlikte sonlanır.
        let stop = Arc::new(AtomicBool::new(false));
        let ticker_engine = engine.clone();
        let ticker_stop = Arc::clone(&stop);
        std::thread::Builder::new()
            .name("wasm-epoch-ticker".into())
            .spawn(move || {
                while !ticker_stop.load(Ordering::Relaxed) {
                    std::thread::sleep(EPOCH_TICK);
                    ticker_engine.increment_epoch();
                }
            })
            .map_err(|e| anyhow::anyhow!("epoch ticker thread başlatılamadı: {e}"))?;

        Ok(Self {
            engine,
            _ticker: TickerGuard { stop },
        })
    }

    /// WASM modülünü sandbox içinde çalıştır.
    ///
    /// - `wasm_bytes`: derlenmiş .wasm binary
    /// - `input`: WASI stdin'e yazılacak veri
    /// - `timeout`: maksimum execution süresi
    /// - `memory_limit_mb`: maksimum bellek (MB)
    ///
    /// Döndürür: WASI stdout çıktısı.
    pub async fn execute(
        &self,
        wasm_bytes: &[u8],
        input: &[u8],
        timeout: Duration,
        memory_limit_mb: usize,
    ) -> std::result::Result<Vec<u8>, String> {
        let engine = self.engine.clone();
        let wasm = wasm_bytes.to_vec();
        let input = input.to_vec();

        // WASM execution CPU-bound — spawn_blocking ile async worker koruması.
        tokio::task::spawn_blocking(move || {
            Self::execute_sync(&engine, &wasm, &input, timeout, memory_limit_mb)
        })
        .await
        .map_err(|e| format!("wasm task join error: {e}"))?
    }

    fn execute_sync(
        engine: &Engine,
        wasm_bytes: &[u8],
        input: &[u8],
        timeout: Duration,
        memory_limit_mb: usize,
    ) -> std::result::Result<Vec<u8>, String> {
        // 1. WASM modülünü derle.
        let module =
            Module::new(engine, wasm_bytes).map_err(|e| format!("wasm compile error: {e}"))?;

        // 2. stdout capture için pipe oluştur.
        let stdout = MemoryOutputPipe::new(1_048_576); // 1MB output limit

        // 3. WASI context: stdin=input, stdout=capture, stderr=null.
        let wasi = WasiCtxBuilder::new()
            .stdin(MemoryInputPipe::new(input.to_vec()))
            .stdout(stdout.clone())
            .build_p1();

        // 4. Resource limiter — bellek sınırı.
        let limits = StoreLimitsBuilder::new()
            .memory_size(memory_limit_mb * 1024 * 1024)
            .build();

        let state = SandboxState { wasi, limits };

        // 5. Store oluştur — epoch deadline ayarla.
        let mut store = Store::new(engine, state);
        store.limiter(|s| &mut s.limits);
        store.epoch_deadline_trap();

        // 6. Timeout'u tick cinsinden ifade et. Ticker sabit aralıkla epoch'u
        // artırdığından, deadline = timeout / tick. En az 1 tick.
        let ticks = (timeout.as_millis() / EPOCH_TICK.as_millis()).max(1) as u64;
        store.set_epoch_deadline(ticks);

        // 7. WASI + modül bağla.
        let mut linker = Linker::new(engine);
        preview1::add_to_linker_sync(&mut linker, |s: &mut SandboxState| &mut s.wasi)
            .map_err(|e| format!("wasi link error: {e}"))?;

        let instance = linker
            .instantiate(&mut store, &module)
            .map_err(|e| format!("wasm instantiate error: {e}"))?;

        // 8. _start çağır (WASI entry point).
        let start = instance
            .get_typed_func::<(), ()>(&mut store, "_start")
            .map_err(|e| format!("wasm entry point '_start' not found: {e}"))?;

        let exec_result = start.call(&mut store, ());

        match exec_result {
            Ok(()) => {}
            Err(e) => {
                // Epoch deadline kesintisi Trap::Interrupt üretir — mesaj
                // metninde "epoch" geçmez (wasmtime 29), downcast şart.
                if e.downcast_ref::<Trap>() == Some(&Trap::Interrupt) {
                    return Err(format!(
                        "wasm execution timeout ({}ms limit)",
                        timeout.as_millis()
                    ));
                }
                return Err(format!("wasm runtime error: {e}"));
            }
        }

        // 9. stdout'u oku.
        let output = stdout.contents().to_vec();
        Ok(output)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn compile_wat(src: &str) -> Vec<u8> {
        wat::parse_str(src).expect("geçerli wat")
    }

    #[tokio::test]
    async fn runs_module_and_captures_stdout() {
        let sandbox = WasmSandbox::new().unwrap();
        // fd_write ile stdout'a "merhaba" yazan minimal WASI modülü.
        let wasm = compile_wat(
            r#"(module
                (import "wasi_snapshot_preview1" "fd_write"
                    (func $fd_write (param i32 i32 i32 i32) (result i32)))
                (memory (export "memory") 1)
                (data (i32.const 8) "merhaba")
                (func (export "_start")
                    ;; iovec[0] = { ptr: 8, len: 7 }
                    (i32.store (i32.const 0) (i32.const 8))
                    (i32.store (i32.const 4) (i32.const 7))
                    (drop (call $fd_write
                        (i32.const 1)   ;; fd=1 stdout
                        (i32.const 0)   ;; iovec ptr
                        (i32.const 1)   ;; iovec sayısı
                        (i32.const 20)  ;; yazılan bayt sayısı çıkışı
                    ))))"#,
        );
        let out = sandbox
            .execute(&wasm, &[], Duration::from_secs(5), 64)
            .await
            .expect("modül çalışmalı");
        assert_eq!(out, b"merhaba");
    }

    #[tokio::test]
    async fn epoch_limit_kills_infinite_loop() {
        let sandbox = WasmSandbox::new().unwrap();
        let wasm = compile_wat(r#"(module (func (export "_start") (loop (br 0))))"#);
        let started = std::time::Instant::now();
        let res = sandbox
            .execute(&wasm, &[], Duration::from_secs(2), 64)
            .await;
        let msg = res.expect_err("sonsuz döngü kesilmeli");
        assert!(msg.contains("timeout"), "epoch timeout beklenirdi: {msg}");
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "kesinti makul sürede gelmeli"
        );
    }

    #[tokio::test]
    async fn memory_cap_blocks_oversized_module() {
        let sandbox = WasmSandbox::new().unwrap();
        // 2000 sayfa = 125 MB > 64 MB sınırı → instantiation reddedilmeli.
        let wasm = compile_wat(r#"(module (memory 2000) (func (export "_start")))"#);
        let res = sandbox
            .execute(&wasm, &[], Duration::from_secs(2), 64)
            .await;
        assert!(res.is_err(), "bellek sınırını aşan modül reddedilmeli");
    }

    #[tokio::test]
    async fn sandbox_is_reusable_without_interference() {
        // Regresyon: eskiden her çalıştırma, timeout kadar uyuyup epoch'u
        // artıran bir thread bırakıyordu. Aynı sandbox tekrar kullanıldığında
        // önceki çalıştırmanın geciken thread'i sonrakini vaktinden önce
        // öldürebiliyordu.
        let sandbox = WasmSandbox::new().unwrap();
        let quick = compile_wat(r#"(module (func (export "_start")))"#);

        // İlk çalıştırma UZUN timeout ile — eski tasarımda bu, 5 sn sonra
        // epoch'u artıracak bir thread bırakırdı.
        sandbox
            .execute(&quick, &[], Duration::from_secs(5), 64)
            .await
            .expect("ilk çalıştırma başarılı olmalı");

        // Hemen ardından birkaç çalıştırma daha: hiçbiri "timeout" almamalı.
        for i in 0..5 {
            sandbox
                .execute(&quick, &[], Duration::from_secs(5), 64)
                .await
                .unwrap_or_else(|e| panic!("{i}. tekrar başarısız: {e}"));
        }
    }

    #[tokio::test]
    async fn reused_sandbox_still_enforces_timeout() {
        // Yeniden kullanım, sonsuz döngü korumasını zayıflatmamalı.
        let sandbox = WasmSandbox::new().unwrap();
        let quick = compile_wat(r#"(module (func (export "_start")))"#);
        sandbox
            .execute(&quick, &[], Duration::from_secs(5), 64)
            .await
            .unwrap();

        let spin = compile_wat(r#"(module (func (export "_start") (loop (br 0))))"#);
        let started = std::time::Instant::now();
        let msg = sandbox
            .execute(&spin, &[], Duration::from_millis(500), 64)
            .await
            .expect_err("sonsuz döngü kesilmeli");
        assert!(msg.contains("timeout"), "timeout beklenirdi: {msg}");
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "kesinti makul sürede gelmeli"
        );
    }

    #[tokio::test]
    async fn malformed_bytes_rejected() {
        let sandbox = WasmSandbox::new().unwrap();
        let res = sandbox
            .execute(b"bu kesinlikle wasm degil", &[], Duration::from_secs(2), 64)
            .await;
        let msg = res.expect_err("bozuk modül reddedilmeli");
        assert!(msg.contains("compile"), "derleme hatası beklenirdi: {msg}");
    }
}
