//! Explicit source trust registry and immutable trust-decision history.
//!
//! Trust authorizes an integration source to submit imports; it does not certify
//! that claims contained in that source are factually true. Unregistered,
//! untrusted, and blocked sources are denied by the import authorization gate.

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const MAX_SOURCE_KEY_CHARS: usize = 96;
const MAX_SOURCE_LABEL_CHARS: usize = 128;
const MAX_ACTOR_CHARS: usize = 128;
const MAX_REASON_CHARS: usize = 1_000;
pub const MAX_MEMORY_SOURCE_RESULTS: u32 = 100;
pub const MAX_MEMORY_SOURCE_EVENTS: u32 = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemorySourceTrust {
    Untrusted,
    Trusted,
    Blocked,
}

impl MemorySourceTrust {
    pub fn as_db_str(self) -> &'static str {
        match self {
            Self::Untrusted => "untrusted",
            Self::Trusted => "trusted",
            Self::Blocked => "blocked",
        }
    }

    pub fn from_db_str(value: &str) -> Result<Self> {
        match value {
            "untrusted" => Ok(Self::Untrusted),
            "trusted" => Ok(Self::Trusted),
            "blocked" => Ok(Self::Blocked),
            _ => bail!("unsupported memory source trust status"),
        }
    }

    pub fn permits_import(self) -> bool {
        self == Self::Trusted
    }
}

/// Current registration and trust state for one logical source identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemorySourceRecord {
    pub source_key: String,
    pub label: String,
    pub trust: MemorySourceTrust,
    pub registered_at_ms: i64,
    pub updated_at_ms: i64,
    pub updated_by: String,
    pub decision_reason: String,
    pub version: u64,
}

impl MemorySourceRecord {
    pub fn validate(&self) -> Result<()> {
        validate_source_key(&self.source_key)?;
        validate_text(&self.label, "memory_source.label", MAX_SOURCE_LABEL_CHARS)?;
        validate_text(
            &self.updated_by,
            "memory_source.updated_by",
            MAX_ACTOR_CHARS,
        )?;
        validate_text(
            &self.decision_reason,
            "memory_source.decision_reason",
            MAX_REASON_CHARS,
        )?;
        if self.registered_at_ms < 0 || self.updated_at_ms < self.registered_at_ms {
            bail!("memory_source timestamps are invalid");
        }
        if self.version == 0 || self.version > i64::MAX as u64 {
            bail!("memory_source.version must be a positive SQLite integer");
        }
        Ok(())
    }
}

/// Append-only record of a source registration or trust transition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemorySourceTrustEvent {
    pub source_key: String,
    pub version: u64,
    pub previous_trust: Option<MemorySourceTrust>,
    pub trust: MemorySourceTrust,
    pub actor_id: String,
    pub reason: String,
    pub changed_at_ms: i64,
}

impl MemorySourceTrustEvent {
    pub fn validate(&self) -> Result<()> {
        validate_source_key(&self.source_key)?;
        validate_text(
            &self.actor_id,
            "memory_source_event.actor_id",
            MAX_ACTOR_CHARS,
        )?;
        validate_text(&self.reason, "memory_source_event.reason", MAX_REASON_CHARS)?;
        if self.version == 0 || self.version > i64::MAX as u64 || self.changed_at_ms < 0 {
            bail!("memory_source_event version or timestamp is invalid");
        }
        match (self.version, self.previous_trust) {
            (1, None) if self.trust == MemorySourceTrust::Untrusted => {}
            (1, _) => bail!("initial memory source event must register an untrusted source"),
            (_, Some(previous)) if previous != self.trust => {}
            _ => bail!("memory source trust event must record a real trust transition"),
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisterMemorySourceRequest {
    pub source_key: String,
    pub label: String,
    pub actor_id: String,
    pub reason: String,
    pub registered_at_ms: i64,
}

impl RegisterMemorySourceRequest {
    pub fn validate(&self) -> Result<()> {
        validate_source_key(&self.source_key)?;
        validate_text(&self.label, "memory_source.label", MAX_SOURCE_LABEL_CHARS)?;
        validate_text(&self.actor_id, "memory_source.actor_id", MAX_ACTOR_CHARS)?;
        validate_text(&self.reason, "memory_source.reason", MAX_REASON_CHARS)?;
        if self.registered_at_ms < 0 {
            bail!("memory_source.registered_at_ms must not be negative");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetMemorySourceTrustRequest {
    pub source_key: String,
    pub expected_version: u64,
    pub trust: MemorySourceTrust,
    pub actor_id: String,
    pub reason: String,
    pub changed_at_ms: i64,
}

impl SetMemorySourceTrustRequest {
    pub fn validate(&self) -> Result<()> {
        validate_source_key(&self.source_key)?;
        if self.expected_version == 0 || self.expected_version > i64::MAX as u64 {
            bail!("memory_source.expected_version must be a positive SQLite integer");
        }
        validate_text(&self.actor_id, "memory_source.actor_id", MAX_ACTOR_CHARS)?;
        validate_text(&self.reason, "memory_source.reason", MAX_REASON_CHARS)?;
        if self.changed_at_ms < 0 {
            bail!("memory_source.changed_at_ms must not be negative");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemorySourceListQuery {
    pub limit: u32,
}

impl MemorySourceListQuery {
    pub fn validate(&self) -> Result<()> {
        if !(1..=MAX_MEMORY_SOURCE_RESULTS).contains(&self.limit) {
            bail!("memory_source.limit must be between 1 and {MAX_MEMORY_SOURCE_RESULTS}");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemorySourceEventListQuery {
    pub source_key: String,
    pub limit: u32,
}

impl MemorySourceEventListQuery {
    pub fn validate(&self) -> Result<()> {
        validate_source_key(&self.source_key)?;
        if !(1..=MAX_MEMORY_SOURCE_EVENTS).contains(&self.limit) {
            bail!("memory_source.event_limit must be between 1 and {MAX_MEMORY_SOURCE_EVENTS}");
        }
        Ok(())
    }
}

#[async_trait]
pub trait MemorySourceGovernanceStore: Send + Sync {
    async fn register_memory_source(
        &self,
        request: RegisterMemorySourceRequest,
    ) -> Result<MemorySourceRecord>;

    async fn get_memory_source(&self, source_key: &str) -> Result<Option<MemorySourceRecord>>;

    async fn list_memory_sources(
        &self,
        query: MemorySourceListQuery,
    ) -> Result<Vec<MemorySourceRecord>>;

    async fn set_memory_source_trust(
        &self,
        request: SetMemorySourceTrustRequest,
    ) -> Result<MemorySourceRecord>;

    async fn list_memory_source_events(
        &self,
        query: MemorySourceEventListQuery,
    ) -> Result<Vec<MemorySourceTrustEvent>>;
}

#[derive(Clone)]
pub struct MemorySourceGovernanceEngine {
    store: Arc<dyn MemorySourceGovernanceStore>,
}

impl MemorySourceGovernanceEngine {
    pub fn new(store: Arc<dyn MemorySourceGovernanceStore>) -> Self {
        Self { store }
    }

    pub async fn register(
        &self,
        request: RegisterMemorySourceRequest,
    ) -> Result<MemorySourceRecord> {
        request.validate()?;
        let record = self
            .store
            .register_memory_source(request)
            .await
            .context("failed to register memory source")?;
        record.validate()?;
        if record.trust != MemorySourceTrust::Untrusted || record.version != 1 {
            bail!("new memory source must begin untrusted at version one");
        }
        Ok(record)
    }

    pub async fn get(&self, source_key: &str) -> Result<Option<MemorySourceRecord>> {
        validate_source_key(source_key)?;
        let record = self.store.get_memory_source(source_key).await?;
        if let Some(record) = &record {
            record.validate()?;
        }
        Ok(record)
    }

    pub async fn list(&self, query: MemorySourceListQuery) -> Result<Vec<MemorySourceRecord>> {
        query.validate()?;
        let records = self.store.list_memory_sources(query).await?;
        for record in &records {
            record.validate()?;
        }
        Ok(records)
    }

    pub async fn set_trust(
        &self,
        request: SetMemorySourceTrustRequest,
    ) -> Result<MemorySourceRecord> {
        request.validate()?;
        let record = self
            .store
            .set_memory_source_trust(request)
            .await
            .context("failed to change memory source trust")?;
        record.validate()?;
        Ok(record)
    }

    pub async fn events(
        &self,
        query: MemorySourceEventListQuery,
    ) -> Result<Vec<MemorySourceTrustEvent>> {
        query.validate()?;
        let events = self.store.list_memory_source_events(query).await?;
        for event in &events {
            event.validate()?;
        }
        Ok(events)
    }

    /// Fail closed unless the source is registered and explicitly trusted.
    /// This is an authorization decision about the source, not a truth score
    /// for the memories it supplies.
    pub async fn authorize_import(&self, source_key: &str) -> Result<()> {
        let record = self
            .get(source_key)
            .await?
            .with_context(|| format!("memory source '{source_key}' is not registered"))?;
        if !record.trust.permits_import() {
            bail!(
                "memory source '{}' is {:?}; import requires explicit Trusted status",
                record.source_key,
                record.trust
            );
        }
        Ok(())
    }
}

fn validate_source_key(value: &str) -> Result<()> {
    if value.trim().is_empty()
        || value != value.trim()
        || value.chars().count() > MAX_SOURCE_KEY_CHARS
        || value.chars().any(char::is_control)
        || value
            .chars()
            .any(|character| matches!(character, '/' | '\\' | ':'))
    {
        bail!("memory_source.source_key must be a logical label, not a filesystem path");
    }
    Ok(())
}

fn validate_text(value: &str, field: &str, max_chars: usize) -> Result<()> {
    if value.trim().is_empty() || value != value.trim() {
        bail!("{field} must not be empty or padded with whitespace");
    }
    if value.chars().count() > max_chars {
        bail!("{field} must not exceed {max_chars} characters");
    }
    if value.chars().any(char::is_control) {
        bail!("{field} must not contain control characters");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_trust_serialization_and_database_values_are_stable() {
        for trust in [
            MemorySourceTrust::Untrusted,
            MemorySourceTrust::Trusted,
            MemorySourceTrust::Blocked,
        ] {
            assert_eq!(
                MemorySourceTrust::from_db_str(trust.as_db_str()).unwrap(),
                trust
            );
        }
        assert!(MemorySourceTrust::Trusted.permits_import());
        assert!(!MemorySourceTrust::Untrusted.permits_import());
        assert!(!MemorySourceTrust::Blocked.permits_import());
    }

    #[test]
    fn source_keys_reject_paths_and_unsafe_values() {
        for value in [
            "",
            " spaced ",
            "../vault",
            "C:\\vault",
            "vault:notes",
            "a\nb",
        ] {
            assert!(validate_source_key(value).is_err(), "accepted {value:?}");
        }
        assert!(validate_source_key("obsidian-main-vault").is_ok());
    }

    #[test]
    fn trust_events_require_initial_registration_and_real_transitions() {
        let initial = MemorySourceTrustEvent {
            source_key: "vault".into(),
            version: 1,
            previous_trust: None,
            trust: MemorySourceTrust::Untrusted,
            actor_id: "operator".into(),
            reason: "registered for later inspection".into(),
            changed_at_ms: 100,
        };
        assert!(initial.validate().is_ok());

        let no_op = MemorySourceTrustEvent {
            version: 2,
            previous_trust: Some(MemorySourceTrust::Trusted),
            trust: MemorySourceTrust::Trusted,
            ..initial.clone()
        };
        assert!(no_op.validate().is_err());

        let transition = MemorySourceTrustEvent {
            version: 2,
            previous_trust: Some(MemorySourceTrust::Untrusted),
            trust: MemorySourceTrust::Trusted,
            ..initial
        };
        assert!(transition.validate().is_ok());
    }

    #[test]
    fn trust_change_requires_a_reason_actor_and_expected_version() {
        let request = SetMemorySourceTrustRequest {
            source_key: "obsidian-main-vault".into(),
            expected_version: 1,
            trust: MemorySourceTrust::Trusted,
            actor_id: "operator".into(),
            reason: "reviewed vault ownership and export controls".into(),
            changed_at_ms: 200,
        };
        assert!(request.validate().is_ok());
        assert!(SetMemorySourceTrustRequest {
            reason: " ".into(),
            ..request.clone()
        }
        .validate()
        .is_err());
        assert!(SetMemorySourceTrustRequest {
            expected_version: 0,
            ..request
        }
        .validate()
        .is_err());
    }
}
