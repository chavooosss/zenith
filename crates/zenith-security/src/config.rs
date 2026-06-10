//! TLS configuration.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// How TLS credentials are sourced.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum TlsMode {
    /// TLS disabled (plain TCP only).
    #[default]
    Disabled,
    /// Ephemeral self-signed certificate for local development.
    Dev,
    /// PEM certificate files on disk.
    Files {
        cert_path: PathBuf,
        key_path: PathBuf,
        #[serde(default)]
        ca_path: Option<PathBuf>,
    },
}

/// TLS settings for node-to-node communication.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TlsConfig {
    #[serde(default)]
    pub mode: TlsMode,
    /// Server Name Indication / expected peer hostname for verification.
    #[serde(default = "default_server_name")]
    pub server_name: String,
}

fn default_server_name() -> String {
    "zenith.local".into()
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self {
            mode: TlsMode::Disabled,
            server_name: default_server_name(),
        }
    }
}

impl TlsConfig {
    #[must_use]
    pub fn disabled() -> Self {
        Self {
            mode: TlsMode::Disabled,
            server_name: String::new(),
        }
    }

    #[must_use]
    pub fn is_enabled(&self) -> bool {
        !matches!(self.mode, TlsMode::Disabled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_mode_is_not_enabled() {
        let cfg = TlsConfig::disabled();
        assert!(!cfg.is_enabled());
    }

    #[test]
    fn default_config_is_disabled() {
        let cfg = TlsConfig::default();
        assert!(!cfg.is_enabled());
        assert_eq!(cfg.mode, TlsMode::Disabled);
    }

    #[test]
    fn dev_mode_is_enabled() {
        let cfg = TlsConfig {
            mode: TlsMode::Dev,
            server_name: "zenith.local".into(),
        };
        assert!(cfg.is_enabled());
    }

    #[test]
    fn files_mode_is_enabled() {
        let cfg = TlsConfig {
            mode: TlsMode::Files {
                cert_path: "/tmp/cert.pem".into(),
                key_path: "/tmp/key.pem".into(),
                ca_path: None,
            },
            server_name: "zenith.local".into(),
        };
        assert!(cfg.is_enabled());
    }

    #[test]
    fn default_server_name_is_zenith_local() {
        let cfg = TlsConfig::default();
        assert_eq!(cfg.server_name, "zenith.local");
    }

    #[test]
    fn tls_mode_deserializes_disabled() {
        let toml = r#"mode = "disabled""#;
        let cfg: TlsConfig = toml::from_str(toml).expect("parse failed");
        assert_eq!(cfg.mode, TlsMode::Disabled);
    }

    #[test]
    fn tls_mode_deserializes_dev() {
        let toml = r#"mode = "dev""#;
        let cfg: TlsConfig = toml::from_str(toml).expect("parse failed");
        assert_eq!(cfg.mode, TlsMode::Dev);
    }
}
