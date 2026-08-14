//! Tracing subscriber initialization.

use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};
use zenith_core::{Result, ZenithError};

/// Logging configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogConfig {
    /// `tracing` directive string (e.g. `zenith_node=debug,info`).
    pub filter: String,
    /// When true, emit JSON log lines instead of plain text.
    pub json: bool,
    /// Ek olarak bu dosyaya da yaz (`ZENITH_LOG_FILE`).
    ///
    /// Masaüstünden çift tıklanarak açıldığında konsol penceresi
    /// gizleniyor; log yalnızca ekrana giderse bir sorun çıktığında
    /// kullanıcının elinde hiçbir iz kalmaz.
    pub file: Option<std::path::PathBuf>,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            filter: "info".into(),
            json: false,
            file: None,
        }
    }
}

impl LogConfig {
    /// Builds config from `RUST_LOG` when set, otherwise uses `default_filter`.
    #[must_use]
    pub fn from_env_or(default_filter: impl Into<String>) -> Self {
        let default = default_filter.into();
        let filter = std::env::var("RUST_LOG").unwrap_or(default);
        Self {
            filter,
            json: std::env::var("ZENITH_LOG_JSON")
                .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                .unwrap_or(false),
            file: std::env::var("ZENITH_LOG_FILE")
                .ok()
                .filter(|s| !s.is_empty())
                .map(std::path::PathBuf::from),
        }
    }
}

/// Initializes the global `tracing` subscriber. Idempotent: second call is a no-op success.
pub fn init_logging(config: &LogConfig) -> Result<()> {
    if tracing::dispatcher::has_been_set() {
        return Ok(());
    }

    let filter = EnvFilter::try_new(&config.filter)
        .map_err(|e| ZenithError::Config(format!("invalid log filter `{}`: {e}", config.filter)))?;

    // İstenirse dosyaya da yaz. Dosya açılamazsa loglama TAMAMEN
    // düşmemeli — ekrana yazmaya devam edilir, sebep de bildirilir.
    let file_layer = match &config.file {
        None => None,
        Some(path) => match std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
        {
            Ok(f) => Some(
                fmt::layer()
                    .with_target(true)
                    .with_ansi(false) // dosyada renk kaçış dizileri okunmaz
                    .with_writer(std::sync::Mutex::new(f)),
            ),
            Err(e) => {
                eprintln!("uyari: log dosyasi acilamadi ({}): {e}", path.display());
                None
            }
        },
    };

    // Dosya katmanı ekran katmanından ÖNCE ekleniyor: böylece iki dalda
    // (json / düz metin) da aynı tipe sahip olur ve tek değişkende
    // tutulabilir.
    let base = tracing_subscriber::registry().with(filter).with(file_layer);

    if config.json {
        base.with(fmt::layer().json())
            .try_init()
            .map_err(|e| ZenithError::Config(format!("failed to init tracing: {e}")))?;
    } else {
        base.with(fmt::layer().with_target(true))
            .try_init()
            .map_err(|e| ZenithError::Config(format!("failed to init tracing: {e}")))?;
    }

    Ok(())
}

/// Initializes logging with defaults (`RUST_LOG` or `info`).
pub fn init_default_logging() -> Result<()> {
    init_logging(&LogConfig::from_env_or("info"))
}
