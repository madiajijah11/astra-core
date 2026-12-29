use anyhow::{bail, Context, Result};
use serde::Deserialize;
use std::{fs, net::SocketAddr, path::Path};

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct AstraConfig {
    pub runtime: RuntimeConfig,
    pub api: ApiConfig,
    pub observability: ObservabilityConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RuntimeConfig {
    pub name: String,
    pub environment: String,
    pub shutdown_timeout_seconds: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ApiConfig {
    pub bind_addr: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ObservabilityConfig {
    pub log_filter: String,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            name: "astra-core".into(),
            environment: "development".into(),
            shutdown_timeout_seconds: 10,
        }
    }
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:8787".into(),
        }
    }
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            log_filter: "info,astra_core=debug".into(),
        }
    }
}

impl AstraConfig {
    /// Load and validate an Astra Core TOML configuration file.
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let display_path = path.display();
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read config file {display_path}"))?;
        let config: Self = toml::from_str(&raw)
            .with_context(|| format!("failed to parse config file {display_path}"))?;
        config.validate()?;
        Ok(config)
    }

    /// Validate semantic constraints after TOML deserialization.
    pub fn validate(&self) -> Result<()> {
        if self.runtime.name.trim().is_empty() {
            bail!("runtime.name must not be empty");
        }
        if self.runtime.environment.trim().is_empty() {
            bail!("runtime.environment must not be empty");
        }
        if self.runtime.shutdown_timeout_seconds == 0 {
            bail!("runtime.shutdown_timeout_seconds must be greater than zero");
        }

        let bind_addr = &self.api.bind_addr;
        bind_addr.parse::<SocketAddr>().with_context(|| {
            format!("api.bind_addr must be a valid socket address: {bind_addr}")
        })?;

        if self.observability.log_filter.trim().is_empty() {
            bail!("observability.log_filter must not be empty");
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid() {
        let config = AstraConfig::default();

        assert_eq!(config.runtime.name, "astra-core");
        assert_eq!(config.api.bind_addr, "127.0.0.1:8787");
        assert!(config.validate().is_ok());
    }

    #[test]
    fn parses_partial_toml_using_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("astra.toml");
        fs::write(
            &path,
            "[runtime]\nname = 'test-core'\n[api]\nbind_addr = '127.0.0.1:9000'",
        )
        .unwrap();

        let config = AstraConfig::load(path).unwrap();
        assert_eq!(config.runtime.name, "test-core");
        assert_eq!(config.runtime.shutdown_timeout_seconds, 10);
        assert_eq!(config.api.bind_addr, "127.0.0.1:9000");
    }

    #[test]
    fn rejects_unknown_configuration_keys() {
        let result: std::result::Result<AstraConfig, _> = toml::from_str(
            "[runtime]\nname = 'test-core'\nshutown_timeout_seconds = 10",
        );

        assert!(result.is_err());
    }

    #[test]
    fn rejects_invalid_bind_address() {
        let config = AstraConfig {
            api: ApiConfig {
                bind_addr: "not-an-address".into(),
            },
            ..AstraConfig::default()
        };

        assert!(config.validate().is_err());
    }

    #[test]
    fn rejects_zero_shutdown_timeout() {
        let config = AstraConfig {
            runtime: RuntimeConfig {
                shutdown_timeout_seconds: 0,
                ..RuntimeConfig::default()
            },
            ..AstraConfig::default()
        };

        assert!(config.validate().is_err());
    }
}
