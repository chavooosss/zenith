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
                let msg = e.to_string();
                if msg.contains("epoch") {
                    return Err(format!(
                        "wasm execution timeout ({}ms limit)",
                        timeout.as_millis()
                    ));
                }
                return Err(format!("wasm runtime error: {msg}"));
            }
        }

        // 9. stdout'u oku.
        let output = stdout.contents().to_vec();
        Ok(output)
    }
}
