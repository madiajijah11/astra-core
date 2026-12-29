use anyhow::{Context, Result};
use serde::Deserialize;
use std::{fs, path::Path};

#[derive(Debug, Clone, Deserialize)]
pub struct AstraConfig {
    #[serde(default)]
    pub runtime: RuntimeConfig,
    #[serde(default)]
    pub api: ApiConfig,
    #[serde(default)]
    pub observability: ObservabilityConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RuntimeConfig {
    #[serde(default = "default_name")]
    pub name: String,
    #[serde(default = "default_environment")]
    pub environment: String,
    #[serde(default = "default_shutdown_timeout")]
    pub shutdown_timeout_seconds: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ApiConfig {
    #[serde(default = "default_bind_addr")]
    pub bind_addr: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ObservabilityConfig {
    #[serde(default = "default_log_filter")]
    pub log_filter: String,
}

fn default_name() -> String {
    "astra-core".into()
}

fn default_environment() -> String {
    "development".into()
}

fn default_shutdown_timeout() -> u64 {
    10
}

fn default_bind_addr() -> String {
    "127.0.0.1:8787".into()
}

fn default_log_filter() -> String {
    "info,astra_core=debug".into()
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            name: default_name(),
            environment: default_environment(),
            shutdown_timeout_seconds: default_shutdown_timeout(),
        }
    }
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            bind_addr: default_bind_addr(),
        }
    }
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            log_filter: default_log_filter(),
        }
    }
}

impl Default for AstraConfig {
    fn default() -> Self {
        Self {
            runtime: RuntimeConfig::default(),
            api: ApiConfig::default(),
            observability: ObservabilityConfig::default(),
        }
    }
}

impl AstraConfig {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read config file {}", path.display()))?;

        toml::from_str(&raw)
            .with_context(|| format!("failed to parse config file {}", path.display()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_available() {
        let cfg = AstraConfig::default();

        assert_eq!(cfg.runtime.name, "astra-core");
        assert_eq!(cfg.api.bind_addr, "127.0.0.1:8787");
    }

    #[test]
    fn parses_toml_configuration() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("astra.toml");
        fs::write(
            &path,
            "[runtime]\nname='test-core'\n[api]\nbind_addr='127.0.0.1:9000'",
        )
        .unwrap();

        let cfg = AstraConfig::load(path).unwrap();

        assert_eq!(cfg.runtime.name, "test-core");
        assert_eq!(cfg.api.bind_addr, "127.0.0.1:9000");
    }
}
