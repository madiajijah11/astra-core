//! Durable, provider-neutral journal contracts for explicit memory imports.
//!
//! The journal stores import metadata and receipts only. It never stores memory
//! payloads, raw notes, credentials, or unredacted error strings.

use crate::{AgentId, MemoryId, MemoryNamespace, MemoryRelationId};
use anyhow::{bail, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt;

const MAX_IMPORT_SOURCE_KEY_CHARS: usize = 96;
const MAX_IMPORT_BATCHES: u32 = 100;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MemoryImportBatchId(String);

impl MemoryImportBatchId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        if value.len() != 68
            || !value.starts_with("imp-")
            || !value[4..]
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            bail!("memory_import.batch_id must be 'imp-' followed by 64 lowercase hexadecimal characters");
        }
        Ok(Self(value))
    }

    pub fn derive(
        source_key: &str,
        agent_id: &str,
        namespace: &MemoryNamespace,
        format_version: u32,
        bundle_sha256: &str,
    ) -> Result<Self> {
        validate_source_key(source_key)?;
        validate_agent_id(agent_id)?;
        validate_sha256(bundle_sha256, "memory_import.bundle_sha256")?;
        if format_version == 0 {
            bail!("memory_import.format_version must be greater than zero");
        }
        namespace.validate()?;
        if let MemoryNamespace::Agent {
            agent_id: target_agent,
        } = namespace
        {
            if target_agent != agent_id {
                bail!("private import namespace must match the authorized agent_id");
            }
        }

        let identity = serde_json::to_vec(&(
            source_key,
            agent_id,
            namespace,
            format_version,
            bundle_sha256,
        ))?;
        let digest = Sha256::digest(identity);
        let mut suffix = String::with_capacity(64);
        for byte in digest {
            use std::fmt::Write as _;
            write!(&mut suffix, "{byte:02x}")?;
        }
        Self::new(format!("imp-{suffix}"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for MemoryImportBatchId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryImportBatchStatus {
    InProgress,
    Completed,
    Blocked,
}

impl MemoryImportBatchStatus {
    pub fn as_db_str(self) -> &'static str {
        match self {
            Self::InProgress => "in_progress",
            Self::Completed => "completed",
            Self::Blocked => "blocked",
        }
    }

    pub fn from_db_str(value: &str) -> Result<Self> {
        match value {
            "in_progress" => Ok(Self::InProgress),
            "completed" => Ok(Self::Completed),
            "blocked" => Ok(Self::Blocked),
            _ => bail!("unsupported memory import batch status"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryImportItemOutcome {
    Created,
    AlreadyPresent,
    Conflict,
}

impl MemoryImportItemOutcome {
    pub fn as_db_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::AlreadyPresent => "already_present",
            Self::Conflict => "conflict",
        }
    }

    pub fn from_db_str(value: &str) -> Result<Self> {
        match value {
            "created" => Ok(Self::Created),
            "already_present" => Ok(Self::AlreadyPresent),
            "conflict" => Ok(Self::Conflict),
            _ => bail!("unsupported memory import item outcome"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryImportRelationshipOutcome {
    Created,
    AlreadyPresent,
}

impl MemoryImportRelationshipOutcome {
    pub fn as_db_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::AlreadyPresent => "already_present",
        }
    }

    pub fn from_db_str(value: &str) -> Result<Self> {
        match value {
            "created" => Ok(Self::Created),
            "already_present" => Ok(Self::AlreadyPresent),
            _ => bail!("unsupported memory import relationship outcome"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryImportConflictCode {
    TargetIdCollision,
    TargetChangedSincePreview,
    TargetArchivedOrExpired,
}

impl MemoryImportConflictCode {
    pub fn as_db_str(self) -> &'static str {
        match self {
            Self::TargetIdCollision => "target_id_collision",
            Self::TargetChangedSincePreview => "target_changed_since_preview",
            Self::TargetArchivedOrExpired => "target_archived_or_expired",
        }
    }

    pub fn from_db_str(value: &str) -> Result<Self> {
        match value {
            "target_id_collision" => Ok(Self::TargetIdCollision),
            "target_changed_since_preview" => Ok(Self::TargetChangedSincePreview),
            "target_archived_or_expired" => Ok(Self::TargetArchivedOrExpired),
            _ => bail!("unsupported memory import conflict code"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryImportJournalErrorCode {
    StorageUnavailable,
    TargetMismatch,
    RelationshipConflict,
    Interrupted,
}

impl MemoryImportJournalErrorCode {
    pub fn as_db_str(self) -> &'static str {
        match self {
            Self::StorageUnavailable => "storage_unavailable",
            Self::TargetMismatch => "target_mismatch",
            Self::RelationshipConflict => "relationship_conflict",
            Self::Interrupted => "interrupted",
        }
    }

    pub fn from_db_str(value: &str) -> Result<Self> {
        match value {
            "storage_unavailable" => Ok(Self::StorageUnavailable),
            "target_mismatch" => Ok(Self::TargetMismatch),
            "relationship_conflict" => Ok(Self::RelationshipConflict),
            "interrupted" => Ok(Self::Interrupted),
            _ => bail!("unsupported memory import journal error code"),
        }
    }
}

/// Trusted inputs used to construct one immutable import manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryImportManifestInput {
    pub source_key: String,
    pub agent_id: AgentId,
    pub namespace: MemoryNamespace,
    pub format_version: u32,
    pub bundle_sha256: String,
    pub expected_memory_count: u32,
    pub expected_relationship_count: u32,
    pub started_at_ms: i64,
}

/// Immutable identity and scope of one explicit import attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryImportManifest {
    pub id: MemoryImportBatchId,
    pub source_key: String,
    pub agent_id: AgentId,
    pub namespace: MemoryNamespace,
    pub format_version: u32,
    pub bundle_sha256: String,
    pub expected_memory_count: u32,
    pub expected_relationship_count: u32,
    pub started_at_ms: i64,
}

impl MemoryImportManifest {
    pub fn new(input: MemoryImportManifestInput) -> Result<Self> {
        let MemoryImportManifestInput {
            source_key,
            agent_id,
            namespace,
            format_version,
            bundle_sha256,
            expected_memory_count,
            expected_relationship_count,
            started_at_ms,
        } = input;
        let id = MemoryImportBatchId::derive(
            &source_key,
            &agent_id,
            &namespace,
            format_version,
            &bundle_sha256,
        )?;
        let manifest = Self {
            id,
            source_key,
            agent_id,
            namespace,
            format_version,
            bundle_sha256,
            expected_memory_count,
            expected_relationship_count,
            started_at_ms,
        };
        manifest.validate()?;
        Ok(manifest)
    }

    pub fn validate(&self) -> Result<()> {
        MemoryImportBatchId::new(self.id.as_str())?;
        validate_source_key(&self.source_key)?;
        validate_agent_id(&self.agent_id)?;
        self.namespace.validate()?;
        if let MemoryNamespace::Agent { agent_id } = &self.namespace {
            if agent_id != &self.agent_id {
                bail!("private import namespace must match the authorized agent_id");
            }
        }
        if self.format_version == 0 {
            bail!("memory_import.format_version must be greater than zero");
        }
        validate_sha256(&self.bundle_sha256, "memory_import.bundle_sha256")?;
        if self.expected_memory_count > 1_000 {
            bail!("memory_import.expected_memory_count exceeds 1000");
        }
        if self.expected_relationship_count > 5_000 {
            bail!("memory_import.expected_relationship_count exceeds 5000");
        }
        if self.started_at_ms < 0 {
            bail!("memory_import.started_at_ms must not be negative");
        }
        let expected_id = MemoryImportBatchId::derive(
            &self.source_key,
            &self.agent_id,
            &self.namespace,
            self.format_version,
            &self.bundle_sha256,
        )?;
        if expected_id != self.id {
            bail!("memory_import.batch_id does not match the manifest identity");
        }
        Ok(())
    }
}

/// Batch summary. Counts are derived from durable item receipts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryImportBatch {
    pub manifest: MemoryImportManifest,
    pub status: MemoryImportBatchStatus,
    pub completed_at_ms: Option<i64>,
    pub created_count: u32,
    pub already_present_count: u32,
    pub conflict_count: u32,
    pub relationships_created_count: u32,
    pub relationships_already_present_count: u32,
    pub last_error_code: Option<MemoryImportJournalErrorCode>,
}

impl MemoryImportBatch {
    pub fn validate(&self) -> Result<()> {
        self.manifest.validate()?;
        let memory_receipt_count = u64::from(self.created_count)
            + u64::from(self.already_present_count)
            + u64::from(self.conflict_count);
        let expected_memory_count = u64::from(self.manifest.expected_memory_count);
        let relationship_receipt_count = u64::from(self.relationships_created_count)
            + u64::from(self.relationships_already_present_count);
        let expected_relationship_count = u64::from(self.manifest.expected_relationship_count);
        if memory_receipt_count > expected_memory_count {
            bail!("memory import receipt counts exceed the manifest record count");
        }
        if relationship_receipt_count > expected_relationship_count {
            bail!("memory import relationship receipt counts exceed the manifest count");
        }
        match self.status {
            MemoryImportBatchStatus::Completed => {
                if self.completed_at_ms.is_none()
                    || u64::from(self.created_count) + u64::from(self.already_present_count)
                        != expected_memory_count
                    || self.conflict_count != 0
                    || relationship_receipt_count != expected_relationship_count
                {
                    bail!("completed memory import batch is missing required receipts");
                }
            }
            MemoryImportBatchStatus::Blocked => {
                if self.completed_at_ms.is_none() || self.last_error_code.is_none() {
                    bail!("blocked memory import batch requires a safe error code and completion timestamp");
                }
            }
            MemoryImportBatchStatus::InProgress => {
                if self.completed_at_ms.is_some() {
                    bail!("in-progress memory import batch cannot have a completion timestamp");
                }
            }
        }
        if self
            .completed_at_ms
            .is_some_and(|at| at < self.manifest.started_at_ms)
        {
            bail!("memory import completion cannot precede its start");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryImportItemReceipt {
    pub batch_id: MemoryImportBatchId,
    /// SHA-256 fingerprint of the source memory ID; raw IDs and paths are not persisted.
    pub source_id: String,
    pub target_id: MemoryId,
    pub outcome: MemoryImportItemOutcome,
    pub conflict_code: Option<MemoryImportConflictCode>,
    pub recorded_at_ms: i64,
}

impl MemoryImportItemReceipt {
    pub fn validate(&self) -> Result<()> {
        MemoryImportBatchId::new(self.batch_id.as_str())?;
        validate_receipt_fingerprint(&self.source_id, "srcm-")?;
        MemoryId::new(self.target_id.as_str())?;
        if self.recorded_at_ms < 0 {
            bail!("memory_import_item.recorded_at_ms must not be negative");
        }
        match (self.outcome, self.conflict_code) {
            (MemoryImportItemOutcome::Conflict, Some(_)) => {}
            (MemoryImportItemOutcome::Conflict, None) => {
                bail!("conflicting memory import item requires a conflict code")
            }
            (_, Some(_)) => bail!("non-conflicting memory import item cannot have a conflict code"),
            (_, None) => {}
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryImportRelationshipReceipt {
    pub batch_id: MemoryImportBatchId,
    /// SHA-256 fingerprint of the source relationship ID; raw IDs are not persisted.
    pub source_id: String,
    pub target_id: MemoryRelationId,
    pub outcome: MemoryImportRelationshipOutcome,
    pub recorded_at_ms: i64,
}

impl MemoryImportRelationshipReceipt {
    pub fn validate(&self) -> Result<()> {
        MemoryImportBatchId::new(self.batch_id.as_str())?;
        validate_receipt_fingerprint(&self.source_id, "srcr-")?;
        MemoryRelationId::new(self.target_id.as_str())?;
        if self.recorded_at_ms < 0 {
            bail!("memory_import_relationship.recorded_at_ms must not be negative");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryImportListQuery {
    pub source_key: Option<String>,
    pub namespace: Option<MemoryNamespace>,
    pub limit: u32,
}

impl MemoryImportListQuery {
    pub fn validate(&self) -> Result<()> {
        if !(1..=MAX_IMPORT_BATCHES).contains(&self.limit) {
            bail!("memory_import.limit must be between 1 and {MAX_IMPORT_BATCHES}");
        }
        if let Some(source_key) = &self.source_key {
            validate_source_key(source_key)?;
        }
        if let Some(namespace) = &self.namespace {
            namespace.validate()?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryImportDetails {
    pub batch: MemoryImportBatch,
    pub memory_items: Vec<MemoryImportItemReceipt>,
    pub relationships: Vec<MemoryImportRelationshipReceipt>,
}

/// Durable receipt store for explicit imports. Implementations must make
/// receipt insertion idempotent and reject conflicting replay of an item key.
#[async_trait]
pub trait MemoryImportJournalStore: Send + Sync {
    async fn begin_memory_import(
        &self,
        manifest: MemoryImportManifest,
    ) -> Result<MemoryImportBatch>;

    async fn get_memory_import_batch(
        &self,
        id: MemoryImportBatchId,
    ) -> Result<Option<MemoryImportBatch>>;

    async fn record_memory_import_item(
        &self,
        receipt: MemoryImportItemReceipt,
    ) -> Result<MemoryImportItemReceipt>;

    async fn record_memory_import_relationship(
        &self,
        receipt: MemoryImportRelationshipReceipt,
    ) -> Result<MemoryImportRelationshipReceipt>;

    async fn mark_memory_import_blocked(
        &self,
        id: MemoryImportBatchId,
        completed_at_ms: i64,
        error_code: MemoryImportJournalErrorCode,
    ) -> Result<MemoryImportBatch>;

    /// Record a safe retry diagnostic without marking the batch terminal.
    async fn mark_memory_import_interrupted(
        &self,
        id: MemoryImportBatchId,
        error_code: MemoryImportJournalErrorCode,
    ) -> Result<MemoryImportBatch>;

    /// Complete only when every expected record and relationship has a receipt.
    async fn complete_memory_import(
        &self,
        id: MemoryImportBatchId,
        completed_at_ms: i64,
    ) -> Result<MemoryImportBatch>;

    async fn list_memory_import_batches(
        &self,
        query: MemoryImportListQuery,
    ) -> Result<Vec<MemoryImportBatch>>;

    async fn get_memory_import_details(
        &self,
        id: MemoryImportBatchId,
    ) -> Result<Option<MemoryImportDetails>>;
}

fn validate_source_key(value: &str) -> Result<()> {
    if value.trim().is_empty()
        || value != value.trim()
        || value.chars().count() > MAX_IMPORT_SOURCE_KEY_CHARS
        || value.chars().any(char::is_control)
        || value
            .chars()
            .any(|character| character == '/' || character == char::from(92) || character == ':')
    {
        bail!("memory_import.source_key must be a logical label, not a filesystem path");
    }
    Ok(())
}

fn validate_agent_id(value: &str) -> Result<()> {
    if value.trim().is_empty()
        || value != value.trim()
        || value.len() > 128
        || value.chars().any(char::is_control)
        || value
            .chars()
            .any(|character| character == '/' || character == char::from(92) || character == ':')
    {
        bail!("memory_import.agent_id must be 1..=128 safe identifier characters");
    }
    Ok(())
}

fn validate_receipt_fingerprint(value: &str, prefix: &str) -> Result<()> {
    if value.len() != prefix.len() + 64
        || !value.starts_with(prefix)
        || !value[prefix.len()..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        bail!("memory import receipt source fingerprint is invalid");
    }
    Ok(())
}

fn validate_sha256(value: &str, field: &str) -> Result<()> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        bail!("{field} must be 64 lowercase hexadecimal characters");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryNamespace;

    fn valid_manifest() -> MemoryImportManifest {
        MemoryImportManifest::new(MemoryImportManifestInput {
            source_key: "obsidian-main-vault".into(),
            agent_id: "assistant".into(),
            namespace: MemoryNamespace::agent("assistant").unwrap(),
            format_version: 1,
            bundle_sha256: "a".repeat(64),
            expected_memory_count: 2,
            expected_relationship_count: 1,
            started_at_ms: 1_000,
        })
        .unwrap()
    }

    #[test]
    fn batch_identity_is_deterministic_and_bound_to_scope_and_digest() {
        let manifest = valid_manifest();
        assert_eq!(
            manifest.id,
            MemoryImportBatchId::derive(
                &manifest.source_key,
                &manifest.agent_id,
                &manifest.namespace,
                manifest.format_version,
                &manifest.bundle_sha256
            )
            .unwrap()
        );

        let changed_digest = MemoryImportBatchId::derive(
            &manifest.source_key,
            &manifest.agent_id,
            &manifest.namespace,
            manifest.format_version,
            &"b".repeat(64),
        )
        .unwrap();
        assert_ne!(manifest.id, changed_digest);

        let changed_namespace = MemoryImportBatchId::derive(
            &manifest.source_key,
            "other-agent",
            &MemoryNamespace::agent("other-agent").unwrap(),
            manifest.format_version,
            &manifest.bundle_sha256,
        )
        .unwrap();
        assert_ne!(manifest.id, changed_namespace);
    }

    #[test]
    fn manifest_rejects_an_id_that_does_not_match_its_inputs() {
        let mut manifest = valid_manifest();
        manifest.id = MemoryImportBatchId::new(format!("imp-{}", "b".repeat(64))).unwrap();
        assert!(manifest.validate().is_err());
    }

    #[test]
    fn receipt_requires_a_conflict_code_only_for_conflicts() {
        let manifest = valid_manifest();
        let good = MemoryImportItemReceipt {
            batch_id: manifest.id.clone(),
            source_id: "srcm-".to_owned() + &"a".repeat(64),
            target_id: MemoryId::new("target-1").unwrap(),
            outcome: MemoryImportItemOutcome::Created,
            conflict_code: None,
            recorded_at_ms: 1_001,
        };
        assert!(good.validate().is_ok());

        let bad = MemoryImportItemReceipt {
            outcome: MemoryImportItemOutcome::Conflict,
            ..good
        };
        assert!(bad.validate().is_err());
    }

    #[test]
    fn completed_batch_requires_all_memory_and_relationship_receipts() {
        let manifest = valid_manifest();
        let incomplete = MemoryImportBatch {
            manifest,
            status: MemoryImportBatchStatus::Completed,
            completed_at_ms: Some(1_100),
            created_count: 1,
            already_present_count: 0,
            conflict_count: 0,
            relationships_created_count: 1,
            relationships_already_present_count: 0,
            last_error_code: None,
        };
        assert!(incomplete.validate().is_err());
    }

    #[test]
    fn list_query_is_bounded() {
        assert!(MemoryImportListQuery {
            source_key: None,
            namespace: None,
            limit: 0,
        }
        .validate()
        .is_err());
    }

    #[test]
    fn receipt_validation_rejects_raw_external_ids() {
        let manifest = valid_manifest();
        let memory = MemoryImportItemReceipt {
            batch_id: manifest.id.clone(),
            source_id: "folder/secret-note.md".into(),
            target_id: MemoryId::new("target-1").unwrap(),
            outcome: MemoryImportItemOutcome::Created,
            conflict_code: None,
            recorded_at_ms: 1_001,
        };
        assert!(memory.validate().is_err());

        let relation = MemoryImportRelationshipReceipt {
            batch_id: manifest.id,
            source_id: "relation-source-id".into(),
            target_id: MemoryRelationId::new("relation-target-1").unwrap(),
            outcome: MemoryImportRelationshipOutcome::Created,
            recorded_at_ms: 1_001,
        };
        assert!(relation.validate().is_err());
    }

    #[test]
    fn source_key_rejects_filesystem_paths() {
        assert!(MemoryImportManifest::new(MemoryImportManifestInput {
            source_key: "../private-vault".into(),
            agent_id: "assistant".into(),
            namespace: MemoryNamespace::agent("assistant").unwrap(),
            format_version: 1,
            bundle_sha256: "a".repeat(64),
            expected_memory_count: 0,
            expected_relationship_count: 0,
            started_at_ms: 1_000,
        })
        .is_err());
    }

    #[test]
    fn aggregate_receipt_count_validation_cannot_overflow() {
        let mut batch = MemoryImportBatch {
            manifest: valid_manifest(),
            status: MemoryImportBatchStatus::InProgress,
            completed_at_ms: None,
            created_count: u32::MAX,
            already_present_count: u32::MAX,
            conflict_count: u32::MAX,
            relationships_created_count: 0,
            relationships_already_present_count: 0,
            last_error_code: None,
        };
        assert!(batch.validate().is_err());

        batch.created_count = 1;
        batch.already_present_count = 1;
        batch.conflict_count = 0;
        batch.relationships_created_count = 1;
        assert!(batch.validate().is_ok());
    }

    #[test]
    fn relation_receipt_validates_typed_relation_id() {
        let manifest = valid_manifest();
        let receipt = MemoryImportRelationshipReceipt {
            batch_id: manifest.id,
            source_id: "srcr-".to_owned() + &"b".repeat(64),
            target_id: MemoryRelationId::new("relation-target-1").unwrap(),
            outcome: MemoryImportRelationshipOutcome::Created,
            recorded_at_ms: 1_001,
        };
        assert!(receipt.validate().is_ok());
    }
}
