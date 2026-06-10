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
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            filter: "info".into(),
            json: false,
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

    if config.json {
        tracing_subscriber::registry()
            .with(filter)
            .with(fmt::layer().json())
            .try_init()
            .map_err(|e| ZenithError::Config(format!("failed to init tracing: {e}")))?;
    } else {
        tracing_subscriber::registry()
            .with(filter)
            .with(fmt::layer().with_target(true))
            .try_init()
            .map_err(|e| ZenithError::Config(format!("failed to init tracing: {e}")))?;
    }

    Ok(())
}

/// Initializes logging with defaults (`RUST_LOG` or `info`).
pub fn init_default_logging() -> Result<()> {
    init_logging(&LogConfig::from_env_or("info"))
}
