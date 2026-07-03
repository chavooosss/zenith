//! WASM sandbox — wasmtime ile güvenli untrusted kod çalıştırma.
//!
//! Özellikler:
//! - Epoch-based CPU interruption (sonsuz döngü koruması)
//! - Memory limitleri (OOM koruması)
//! - WASI subset (stdin/stdout I/O, dosya sistemi yok)
//! - Izole execution (ağ erişimi yok)

use std::time::Duration;

use wasmtime::*;
use wasmtime_wasi::pipe::{MemoryInputPipe, MemoryOutputPipe};
use wasmtime_wasi::preview1::{self, WasiP1Ctx};
use wasmtime_wasi::WasiCtxBuilder;

/// WASM execution sandbox.
pub struct WasmSandbox {
    engine: Engine,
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
    pub fn new() -> Result<Self> {
        let mut config = Config::new();
        config.epoch_interruption(true);
        // Cranelift JIT — hızlı execution.
        config.strategy(Strategy::Cranelift);

        let engine = Engine::new(&config)?;
        Ok(Self { engine })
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
        store.set_epoch_deadline(1);

        // 6. Epoch timer — timeout sonrası epoch artır ve execution durdur.
        let engine_clone = engine.clone();
        let timer = std::thread::spawn(move || {
            std::thread::sleep(timeout);
            engine_clone.increment_epoch();
        });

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

        // Timer'ı temizle (execution bittiğinde).
        drop(timer);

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
    async fn malformed_bytes_rejected() {
        let sandbox = WasmSandbox::new().unwrap();
        let res = sandbox
            .execute(b"bu kesinlikle wasm degil", &[], Duration::from_secs(2), 64)
            .await;
        let msg = res.expect_err("bozuk modül reddedilmeli");
        assert!(msg.contains("compile"), "derleme hatası beklenirdi: {msg}");
    }
}
