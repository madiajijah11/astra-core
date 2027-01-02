use anyhow::{bail, Context, Result};
use serde::Deserialize;
use std::{fs, net::SocketAddr, path::Path};

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct AstraConfig {
    pub runtime: RuntimeConfig,
    pub api: ApiConfig,
    pub memory_maintenance: MemoryMaintenanceConfig,
    pub conversation: ConversationApiConfig,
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

/// Explicit API-host tool capabilities. Empty allowlist disables model tool use.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConversationToolConfig {
    /// Exact registered read-only tool IDs exposed to the configured agent.
    /// V1 currently supports only "memory.search".
    pub allowed_read_only_tools: Vec<String>,
    pub max_tool_rounds: u32,
    pub max_tool_calls: u32,
    pub max_tool_calls_per_round: u32,
}

impl Default for ConversationToolConfig {
    fn default() -> Self {
        Self {
            allowed_read_only_tools: Vec::new(),
            max_tool_rounds: 2,
            max_tool_calls: 4,
            max_tool_calls_per_round: 2,
        }
    }
}

impl ConversationToolConfig {
    pub fn validate(&self) -> Result<()> {
        let mut seen = std::collections::BTreeSet::new();
        for tool_id in &self.allowed_read_only_tools {
            if tool_id != "memory.search" {
                bail!("conversation.tools only supports the host-implemented read-only tool 'memory.search'");
            }
            if !seen.insert(tool_id) {
                bail!("conversation.tools.allowed_read_only_tools contains a duplicate ID");
            }
        }

        crate::AgentToolUseConfig {
            max_tool_rounds: self.max_tool_rounds,
            max_tool_calls: self.max_tool_calls,
            max_tool_calls_per_round: self.max_tool_calls_per_round,
        }
        .validate()?;
        Ok(())
    }
}

/// Optional authenticated HTTP conversation API backed by durable SQLite sessions.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConversationApiConfig {
    /// Enable provider/agent composition and the /v1/sessions endpoints.
    pub enabled: bool,
    pub database_path: String,
    pub agent_profile_path: String,
    pub provider_config_path: String,
    /// Environment variable containing a high-entropy API bearer token.
    pub api_token_env: String,
    /// Maximum completed turns loaded into one model request.
    pub history_turn_limit: u32,
    pub tools: ConversationToolConfig,
}

impl Default for ConversationApiConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            database_path: "data/astra.sqlite".into(),
            agent_profile_path: "config/agents/assistant.example.toml".into(),
            provider_config_path: "config/providers/openai-compatible.example.toml".into(),
            api_token_env: "ASTRA_API_TOKEN".into(),
            history_turn_limit: 20,
            tools: ConversationToolConfig::default(),
        }
    }
}

/// Optional native maintenance service settings.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MemoryMaintenanceConfig {
    pub enabled: bool,
    pub database_path: String,
    pub schedule_id: String,
    pub worker_id: String,
    pub poll_interval_ms: u64,
    pub interval_ms: u64,
    pub batch_size: u32,
    pub max_candidates_per_memory: u32,
    pub max_sources_per_plan: u32,
    pub lease_ttl_ms: u64,
    pub max_attempts: u32,
    pub lifecycle_automation_enabled: bool,
    pub lifecycle_reminder_interval_ms: u64,
    pub lifecycle_max_sources_per_run: u32,
}

impl Default for MemoryMaintenanceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            database_path: "data/astra.sqlite".into(),
            schedule_id: "memory-maintenance-default".into(),
            worker_id: "astra-api".into(),
            poll_interval_ms: 15_000,
            interval_ms: 86_400_000,
            batch_size: 25,
            max_candidates_per_memory: 20,
            max_sources_per_plan: 5,
            lease_ttl_ms: 60_000,
            max_attempts: 3,
            lifecycle_automation_enabled: false,
            lifecycle_reminder_interval_ms: 604_800_000,
            lifecycle_max_sources_per_run: 99,
        }
    }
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

        if self.conversation.enabled {
            for (field, value) in [
                ("database_path", self.conversation.database_path.as_str()),
                (
                    "agent_profile_path",
                    self.conversation.agent_profile_path.as_str(),
                ),
                (
                    "provider_config_path",
                    self.conversation.provider_config_path.as_str(),
                ),
            ] {
                if value.trim().is_empty()
                    || value != value.trim()
                    || value.len() > 1_024
                    || value.chars().any(char::is_control)
                {
                    bail!("conversation.{field} is invalid");
                }
            }
            let token_env = &self.conversation.api_token_env;
            if token_env.is_empty()
                || token_env.len() > 128
                || !token_env
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
                || !token_env.as_bytes()[0].is_ascii_uppercase()
            {
                bail!("conversation.api_token_env must be an uppercase environment variable name");
            }
            if !(1..=100).contains(&self.conversation.history_turn_limit) {
                bail!("conversation.history_turn_limit must be between 1 and 100");
            }
            self.conversation.tools.validate()?;
        }

        if self.memory_maintenance.enabled {
            let maintenance = &self.memory_maintenance;
            if maintenance.database_path.trim().is_empty() {
                bail!("memory_maintenance.database_path must not be empty when enabled");
            }
            for (field, value) in [
                ("schedule_id", maintenance.schedule_id.as_str()),
                ("worker_id", maintenance.worker_id.as_str()),
            ] {
                if value.trim().is_empty()
                    || value != value.trim()
                    || value.len() > 100
                    || value.chars().any(char::is_control)
                {
                    bail!("memory_maintenance.{field} is invalid");
                }
            }
            if !(100..=3_600_000).contains(&maintenance.poll_interval_ms) {
                bail!("memory_maintenance.poll_interval_ms must be between 100 and 3600000");
            }
            if !(1_000..=2_592_000_000).contains(&maintenance.interval_ms) {
                bail!("memory_maintenance.interval_ms is outside the supported range");
            }
            if !(1..=100).contains(&maintenance.batch_size)
                || !(1..=100).contains(&maintenance.max_candidates_per_memory)
            {
                bail!("memory_maintenance batch or candidate limit is outside the supported range");
            }
            if !(2..=10).contains(&maintenance.max_sources_per_plan) {
                bail!("memory_maintenance.max_sources_per_plan must be between 2 and 10");
            }
            if !(1_000..=86_400_000).contains(&maintenance.lease_ttl_ms) {
                bail!("memory_maintenance.lease_ttl_ms is outside the supported range");
            }
            if !(1..=10).contains(&maintenance.max_attempts) {
                bail!("memory_maintenance.max_attempts must be between 1 and 10");
            }
            if maintenance.lifecycle_automation_enabled {
                if !(60_000..=31_536_000_000).contains(&maintenance.lifecycle_reminder_interval_ms)
                {
                    bail!("memory_maintenance.lifecycle_reminder_interval_ms is outside the supported range");
                }
                if !(1..=99).contains(&maintenance.lifecycle_max_sources_per_run) {
                    bail!(
                        "memory_maintenance.lifecycle_max_sources_per_run must be between 1 and 99"
                    );
                }
            }
        } else if self.memory_maintenance.lifecycle_automation_enabled {
            bail!("memory lifecycle automation requires memory_maintenance.enabled = true");
        }

        if self.conversation.enabled
            && self.memory_maintenance.enabled
            && normalize_database_path(&self.conversation.database_path)
                != normalize_database_path(&self.memory_maintenance.database_path)
        {
            bail!(
                "conversation.database_path and memory_maintenance.database_path must resolve to the same SQLite file when both services are enabled"
            );
        }

        Ok(())
    }
}

fn normalize_database_path(value: &str) -> std::path::PathBuf {
    use std::path::{Component, Path, PathBuf};

    let mut normalized = PathBuf::new();
    for component in Path::new(value).components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() {
                    normalized.push(component.as_os_str());
                }
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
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
        let result: std::result::Result<AstraConfig, _> =
            toml::from_str("[runtime]\nname = 'test-core'\nshutown_timeout_seconds = 10");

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
    fn maintenance_is_disabled_by_default_and_enabled_config_is_validated() {
        let config = AstraConfig::default();
        assert!(!config.memory_maintenance.enabled);
        assert!(config.validate().is_ok());

        let enabled: AstraConfig = toml::from_str(
            r#"
            [memory_maintenance]
            enabled = true
            database_path = "data/maintenance.sqlite"
            schedule_id = "daily-memory"
            worker_id = "api-worker"
            poll_interval_ms = 5000
            interval_ms = 86400000
            batch_size = 25
            max_candidates_per_memory = 20
            max_sources_per_plan = 5
            lease_ttl_ms = 60000
            max_attempts = 3
            "#,
        )
        .unwrap();
        assert!(enabled.validate().is_ok());

        let automated: AstraConfig = toml::from_str(
            r#"
            [memory_maintenance]
            enabled = true
            lifecycle_automation_enabled = true
            lifecycle_reminder_interval_ms = 604800000
            lifecycle_max_sources_per_run = 99
            "#,
        )
        .unwrap();
        assert!(automated.validate().is_ok());

        let invalid_automation = AstraConfig {
            memory_maintenance: MemoryMaintenanceConfig {
                enabled: true,
                lifecycle_automation_enabled: true,
                lifecycle_max_sources_per_run: 100,
                ..MemoryMaintenanceConfig::default()
            },
            ..AstraConfig::default()
        };
        assert!(invalid_automation.validate().is_err());

        let invalid = AstraConfig {
            memory_maintenance: MemoryMaintenanceConfig {
                enabled: true,
                database_path: " ".into(),
                ..MemoryMaintenanceConfig::default()
            },
            ..AstraConfig::default()
        };
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn conversation_api_is_disabled_by_default_and_validates_enabled_configuration() {
        let defaults = AstraConfig::default();
        assert!(!defaults.conversation.enabled);
        assert!(defaults.validate().is_ok());

        let enabled: AstraConfig = toml::from_str(
            r#"
            [conversation]
            enabled = true
            database_path = "data/conversation.sqlite"
            agent_profile_path = "config/agents/assistant.toml"
            provider_config_path = "config/providers/openai.toml"
            api_token_env = "ASTRA_API_TOKEN"
            history_turn_limit = 20
            "#,
        )
        .unwrap();
        assert!(enabled.validate().is_ok());

        let invalid_token = AstraConfig {
            conversation: ConversationApiConfig {
                enabled: true,
                api_token_env: "api-token".into(),
                ..ConversationApiConfig::default()
            },
            ..AstraConfig::default()
        };
        assert!(invalid_token.validate().is_err());

        let invalid_history = AstraConfig {
            conversation: ConversationApiConfig {
                enabled: true,
                history_turn_limit: 101,
                ..ConversationApiConfig::default()
            },
            ..AstraConfig::default()
        };
        assert!(invalid_history.validate().is_err());
    }

    #[test]
    fn conversation_tools_are_disabled_by_default_and_require_explicit_read_only_allowlist() {
        let defaults = ConversationToolConfig::default();
        assert!(defaults.allowed_read_only_tools.is_empty());
        assert!(defaults.validate().is_ok());

        let enabled: AstraConfig = toml::from_str(
            r#"
            [conversation]
            enabled = true

            [conversation.tools]
            allowed_read_only_tools = ["memory.search"]
            max_tool_rounds = 2
            max_tool_calls = 4
            max_tool_calls_per_round = 2
            "#,
        )
        .unwrap();
        assert!(enabled.validate().is_ok());

        let unknown = ConversationToolConfig {
            allowed_read_only_tools: vec!["shell.exec".into()],
            ..ConversationToolConfig::default()
        };
        assert!(unknown.validate().is_err());

        let duplicate = ConversationToolConfig {
            allowed_read_only_tools: vec!["memory.search".into(), "memory.search".into()],
            ..ConversationToolConfig::default()
        };
        assert!(duplicate.validate().is_err());

        let invalid_bounds = ConversationToolConfig {
            max_tool_calls: 1,
            max_tool_calls_per_round: 2,
            ..ConversationToolConfig::default()
        };
        assert!(invalid_bounds.validate().is_err());
    }

    #[test]
    fn conversation_and_maintenance_must_share_one_sqlite_path() {
        let config: AstraConfig = toml::from_str(
            r#"
            [conversation]
            enabled = true
            database_path = "data/astra.sqlite"

            [memory_maintenance]
            enabled = true
            database_path = "data/maintenance.sqlite"
            "#,
        )
        .unwrap();
        assert!(config.validate().is_err());

        let equivalent: AstraConfig = toml::from_str(
            r#"
            [conversation]
            enabled = true
            database_path = "./data/../data/astra.sqlite"

            [memory_maintenance]
            enabled = true
            database_path = "data/astra.sqlite"
            "#,
        )
        .unwrap();
        assert!(equivalent.validate().is_ok());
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
