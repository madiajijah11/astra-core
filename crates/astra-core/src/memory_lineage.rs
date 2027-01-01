//! Durable source-to-memory and source-to-relationship lineage contracts.
//!
//! The ledger stores logical source keys, opaque source-ID fingerprints, Astra
//! target IDs, and optional import-batch references. It never stores raw source
//! IDs, paths, note contents, or credentials.

use crate::{MemoryId, MemoryImportBatchId, MemoryRelationId};
use anyhow::{bail, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const MAX_SOURCE_KEY_CHARS: usize = 96;
pub const MAX_MEMORY_SOURCE_LINEAGE_RESULTS: u32 = 100;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub enum MemorySourceLineageTarget {
    Memory(MemoryId),
    Relationship(MemoryRelationId),
}

impl MemorySourceLineageTarget {
    pub fn object_kind(&self) -> MemorySourceLineageObjectKind {
        match self {
            Self::Memory(_) => MemorySourceLineageObjectKind::Memory,
            Self::Relationship(_) => MemorySourceLineageObjectKind::Relationship,
        }
    }

    pub fn id(&self) -> &str {
        match self {
            Self::Memory(id) => id.as_str(),
            Self::Relationship(id) => id.as_str(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemorySourceLineageObjectKind {
    Memory,
    Relationship,
}

impl MemorySourceLineageObjectKind {
    pub fn as_db_str(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Relationship => "relationship",
        }
    }

    pub fn from_db_str(value: &str) -> Result<Self> {
        match value {
            "memory" => Ok(Self::Memory),
            "relationship" => Ok(Self::Relationship),
            _ => bail!("unsupported memory source lineage object kind"),
        }
    }

    pub fn fingerprint_prefix(self) -> &'static str {
        match self {
            Self::Memory => "srcm-",
            Self::Relationship => "srcr-",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemorySourceLineageOutcome {
    Created,
    AlreadyPresent,
}

impl MemorySourceLineageOutcome {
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
            _ => bail!("unsupported memory source lineage outcome"),
        }
    }
}

/// First durable mapping from one external source item to one Astra object.
/// The first batch/outcome is retained on idempotent replays.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemorySourceLineageRecord {
    pub source_key: String,
    pub batch_id: Option<MemoryImportBatchId>,
    pub source_fingerprint: String,
    pub target: MemorySourceLineageTarget,
    pub outcome: MemorySourceLineageOutcome,
    pub recorded_at_ms: i64,
}

impl MemorySourceLineageRecord {
    pub fn validate(&self) -> Result<()> {
        validate_source_key(&self.source_key)?;
        if let Some(batch_id) = &self.batch_id {
            MemoryImportBatchId::new(batch_id.as_str())?;
        }
        if self.recorded_at_ms < 0 {
            bail!("memory_source_lineage.recorded_at_ms must not be negative");
        }
        let kind = self.target.object_kind();
        validate_fingerprint(&self.source_fingerprint, kind.fingerprint_prefix())?;
        match &self.target {
            MemorySourceLineageTarget::Memory(id) => {
                MemoryId::new(id.as_str())?;
            }
            MemorySourceLineageTarget::Relationship(id) => {
                MemoryRelationId::new(id.as_str())?;
            }
        }
        Ok(())
    }

    /// Stable source-item mapping identity. The first outcome and batch are
    /// retained when the same source item is observed again.
    pub fn same_mapping(&self, other: &Self) -> bool {
        self.source_key == other.source_key
            && self.source_fingerprint == other.source_fingerprint
            && self.target == other.target
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemorySourceLineageQuery {
    pub source_key: Option<String>,
    pub batch_id: Option<MemoryImportBatchId>,
    pub target: Option<MemorySourceLineageTarget>,
    pub limit: u32,
}

impl MemorySourceLineageQuery {
    pub fn validate(&self) -> Result<()> {
        if self.source_key.is_none() && self.batch_id.is_none() && self.target.is_none() {
            bail!("memory_source_lineage requires a source_key, batch_id, or target filter");
        }
        if let Some(source_key) = &self.source_key {
            validate_source_key(source_key)?;
        }
        if let Some(batch_id) = &self.batch_id {
            MemoryImportBatchId::new(batch_id.as_str())?;
        }
        if !(1..=MAX_MEMORY_SOURCE_LINEAGE_RESULTS).contains(&self.limit) {
            bail!(
                "memory_source_lineage.limit must be between 1 and {MAX_MEMORY_SOURCE_LINEAGE_RESULTS}"
            );
        }
        Ok(())
    }
}

#[async_trait]
pub trait MemorySourceLineageStore: Send + Sync {
    /// Insert the first mapping or return the identical pre-existing mapping.
    /// An existing source item mapped to another Astra target is a conflict.
    async fn record_memory_source_lineage(
        &self,
        record: MemorySourceLineageRecord,
    ) -> Result<MemorySourceLineageRecord>;

    /// Queries must be bounded and include at least one identity filter.
    async fn list_memory_source_lineage(
        &self,
        query: MemorySourceLineageQuery,
    ) -> Result<Vec<MemorySourceLineageRecord>>;
}

#[derive(Clone)]
pub struct MemorySourceLineageEngine {
    store: Arc<dyn MemorySourceLineageStore>,
}

impl MemorySourceLineageEngine {
    pub fn new(store: Arc<dyn MemorySourceLineageStore>) -> Self {
        Self { store }
    }

    pub async fn record(
        &self,
        record: MemorySourceLineageRecord,
    ) -> Result<MemorySourceLineageRecord> {
        record.validate()?;
        let stored = self
            .store
            .record_memory_source_lineage(record.clone())
            .await?;
        stored.validate()?;
        if !stored.same_mapping(&record) {
            bail!("memory source lineage store returned a different source-to-target mapping");
        }
        Ok(stored)
    }

    pub async fn list(
        &self,
        query: MemorySourceLineageQuery,
    ) -> Result<Vec<MemorySourceLineageRecord>> {
        query.validate()?;
        let records = self.store.list_memory_source_lineage(query.clone()).await?;
        if records.len() > query.limit as usize {
            bail!("memory source lineage store exceeded the requested result limit");
        }
        for record in &records {
            record.validate()?;
            if query
                .source_key
                .as_ref()
                .is_some_and(|source_key| source_key != &record.source_key)
                || query
                    .batch_id
                    .as_ref()
                    .is_some_and(|batch_id| record.batch_id.as_ref() != Some(batch_id))
                || query
                    .target
                    .as_ref()
                    .is_some_and(|target| target != &record.target)
            {
                bail!("memory source lineage store returned a record outside the requested filter");
            }
        }
        Ok(records)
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
        bail!("memory_source_lineage.source_key must be a logical label, not a filesystem path");
    }
    Ok(())
}

fn validate_fingerprint(value: &str, prefix: &str) -> Result<()> {
    if value.len() != prefix.len() + 64
        || !value.starts_with(prefix)
        || !value[prefix.len()..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        bail!("memory_source_lineage.source_fingerprint is invalid");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory_record() -> MemorySourceLineageRecord {
        MemorySourceLineageRecord {
            source_key: "obsidian-main-vault".into(),
            batch_id: Some(MemoryImportBatchId::new(format!("imp-{}", "a".repeat(64))).unwrap()),
            source_fingerprint: format!("srcm-{}", "b".repeat(64)),
            target: MemorySourceLineageTarget::Memory(
                MemoryId::new("imported-memory-1").unwrap(),
            ),
            outcome: MemorySourceLineageOutcome::Created,
            recorded_at_ms: 1_000,
        }
    }

    #[test]
    fn lineage_validates_kind_specific_fingerprints_and_target_ids() {
        let record = memory_record();
        assert!(record.validate().is_ok());
        assert!(MemorySourceLineageRecord {
            source_fingerprint: format!("srcr-{}", "b".repeat(64)),
            ..record.clone()
        }
        .validate()
        .is_err());

        let relation = MemorySourceLineageRecord {
            source_fingerprint: format!("srcr-{}", "c".repeat(64)),
            target: MemorySourceLineageTarget::Relationship(
                MemoryRelationId::new("imported-relation-1").unwrap(),
            ),
            ..record
        };
        assert!(relation.validate().is_ok());
    }

    #[test]
    fn lineage_queries_require_a_filter_and_a_bounded_limit() {
        assert!(MemorySourceLineageQuery {
            source_key: None,
            batch_id: None,
            target: None,
            limit: 10,
        }
        .validate()
        .is_err());
        assert!(MemorySourceLineageQuery {
            source_key: Some("../vault".into()),
            batch_id: None,
            target: None,
            limit: 10,
        }
        .validate()
        .is_err());
        assert!(MemorySourceLineageQuery {
            source_key: Some("obsidian-main-vault".into()),
            batch_id: None,
            target: None,
            limit: 101,
        }
        .validate()
        .is_err());
    }

    #[test]
    fn lineage_replay_identity_ignores_first_batch_and_outcome() {
        let first = memory_record();
        let mut retry = first.clone();
        retry.batch_id = None;
        retry.outcome = MemorySourceLineageOutcome::AlreadyPresent;
        retry.recorded_at_ms += 500;
        assert!(first.same_mapping(&retry));
    }
}
