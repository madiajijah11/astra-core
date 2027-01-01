//! Explicit memory graph relationships and atomic supersession contracts.

use crate::{MemoryId, MemoryRecord};
use anyhow::{bail, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::fmt;

const MAX_RELATION_ID_BYTES: usize = 128;

/// Stable identifier for one memory relationship.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MemoryRelationId(String);

impl MemoryRelationId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_relation_identifier(&value, "memory_relation.id")?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for MemoryRelationId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Meaning and direction of an explicit relationship.
///
/// RelatedTo and Contradicts are symmetric. DerivedFrom and Supersedes are
/// directed from source to target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MemoryRelationKind {
    RelatedTo,
    Contradicts,
    DerivedFrom,
    Supersedes,
}

impl MemoryRelationKind {
    pub fn is_symmetric(self) -> bool {
        matches!(self, Self::RelatedTo | Self::Contradicts)
    }

    pub fn as_db_str(self) -> &'static str {
        match self {
            Self::RelatedTo => "related_to",
            Self::Contradicts => "contradicts",
            Self::DerivedFrom => "derived_from",
            Self::Supersedes => "supersedes",
        }
    }

    pub fn from_db_str(value: &str) -> Result<Self> {
        match value {
            "related_to" => Ok(Self::RelatedTo),
            "contradicts" => Ok(Self::Contradicts),
            "derived_from" => Ok(Self::DerivedFrom),
            "supersedes" => Ok(Self::Supersedes),
            _ => bail!("unsupported memory relation kind"),
        }
    }
}

/// Insert-only relationship request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewMemoryRelation {
    pub id: MemoryRelationId,
    pub source_id: MemoryId,
    pub target_id: MemoryId,
    pub kind: MemoryRelationKind,
    pub created_at_ms: i64,
}

impl NewMemoryRelation {
    pub fn validate(&self) -> Result<()> {
        validate_relation_identifier(self.id.as_str(), "memory_relation.id")?;
        validate_memory_id(&self.source_id)?;
        validate_memory_id(&self.target_id)?;
        if self.source_id == self.target_id {
            bail!("memory relationship cannot point to itself");
        }
        if self.created_at_ms < 0 {
            bail!("memory_relation.created_at_ms must not be negative");
        }
        Ok(())
    }

    /// Canonicalize symmetric endpoints so a reverse duplicate is identical.
    pub fn normalized(mut self) -> Result<Self> {
        self.validate()?;
        if self.kind.is_symmetric() && self.target_id < self.source_id {
            std::mem::swap(&mut self.source_id, &mut self.target_id);
        }
        Ok(self)
    }
}

/// Persisted memory relationship.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryRelation {
    pub id: MemoryRelationId,
    pub source_id: MemoryId,
    pub target_id: MemoryId,
    pub kind: MemoryRelationKind,
    pub created_at_ms: i64,
}

impl MemoryRelation {
    pub fn validate(&self) -> Result<()> {
        NewMemoryRelation {
            id: self.id.clone(),
            source_id: self.source_id.clone(),
            target_id: self.target_id.clone(),
            kind: self.kind,
            created_at_ms: self.created_at_ms,
        }
        .validate()?;
        if self.kind.is_symmetric() && self.target_id < self.source_id {
            bail!("symmetric memory relationship endpoints are not canonical");
        }
        Ok(())
    }
}

/// Explicit request to replace one active memory with another active memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupersedeMemoryRequest {
    pub relation_id: MemoryRelationId,
    pub source_id: MemoryId,
    pub target_id: MemoryId,
    pub expected_target_version: u64,
    pub superseded_at_ms: i64,
}

impl SupersedeMemoryRequest {
    pub fn validate(&self) -> Result<()> {
        validate_relation_identifier(self.relation_id.as_str(), "memory_relation.id")?;
        validate_memory_id(&self.source_id)?;
        validate_memory_id(&self.target_id)?;
        if self.source_id == self.target_id {
            bail!("a memory cannot supersede itself");
        }
        if self.expected_target_version == 0 {
            bail!("memory.expected_target_version must be greater than zero");
        }
        if self.superseded_at_ms < 0 {
            bail!("memory.superseded_at_ms must not be negative");
        }
        Ok(())
    }
}

/// Result of atomic supersession: relation plus the now-archived target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemorySupersession {
    pub relation: MemoryRelation,
    pub archived_memory: MemoryRecord,
}

/// Storage contract for explicit memory relationships.
#[async_trait]
pub trait MemoryRelationStore: Send + Sync {
    async fn create_memory_relation(&self, relation: NewMemoryRelation) -> Result<MemoryRelation>;

    /// Return both inbound and outbound relationships in deterministic order.
    async fn list_memory_relations(&self, memory_id: MemoryId) -> Result<Vec<MemoryRelation>>;

    /// Atomically create Supersedes and archive the target using its expected
    /// version. An exact retry with the same relation ID is idempotent.
    async fn supersede_memory(&self, request: SupersedeMemoryRequest)
        -> Result<MemorySupersession>;
}

fn validate_memory_id(id: &MemoryId) -> Result<()> {
    if id.as_str().trim().is_empty()
        || id.as_str().len() > MAX_RELATION_ID_BYTES
        || id.as_str().chars().any(char::is_control)
    {
        bail!("memory relationship endpoint ID is invalid");
    }
    Ok(())
}

fn validate_relation_identifier(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() || value != value.trim() {
        bail!("{field} must not be empty or padded with whitespace");
    }
    if value.len() > MAX_RELATION_ID_BYTES {
        bail!("{field} must not exceed {MAX_RELATION_ID_BYTES} bytes");
    }
    if value.chars().any(char::is_control) {
        bail!("{field} must not contain control characters");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory_id(value: &str) -> MemoryId {
        MemoryId::new(value).unwrap()
    }

    #[test]
    fn symmetric_relationships_are_canonicalized() {
        let forward = NewMemoryRelation {
            id: MemoryRelationId::new("relation-1").unwrap(),
            source_id: memory_id("memory-a"),
            target_id: memory_id("memory-b"),
            kind: MemoryRelationKind::RelatedTo,
            created_at_ms: 1_000,
        }
        .normalized()
        .unwrap();
        let reverse = NewMemoryRelation {
            id: MemoryRelationId::new("relation-2").unwrap(),
            source_id: memory_id("memory-b"),
            target_id: memory_id("memory-a"),
            kind: MemoryRelationKind::RelatedTo,
            created_at_ms: 1_000,
        }
        .normalized()
        .unwrap();
        assert_eq!(forward.source_id, reverse.source_id);
        assert_eq!(forward.target_id, reverse.target_id);
    }

    #[test]
    fn directed_relationships_preserve_source_and_target() {
        let relation = NewMemoryRelation {
            id: MemoryRelationId::new("relation-1").unwrap(),
            source_id: memory_id("newer"),
            target_id: memory_id("older"),
            kind: MemoryRelationKind::Supersedes,
            created_at_ms: 1_000,
        }
        .normalized()
        .unwrap();
        assert_eq!(relation.source_id.as_str(), "newer");
        assert_eq!(relation.target_id.as_str(), "older");
    }

    #[test]
    fn rejects_self_links_and_negative_timestamps() {
        let self_link = NewMemoryRelation {
            id: MemoryRelationId::new("relation-1").unwrap(),
            source_id: memory_id("same"),
            target_id: memory_id("same"),
            kind: MemoryRelationKind::DerivedFrom,
            created_at_ms: 1_000,
        };
        assert!(self_link.normalized().is_err());

        let invalid_time = NewMemoryRelation {
            id: MemoryRelationId::new("relation-2").unwrap(),
            source_id: memory_id("a"),
            target_id: memory_id("b"),
            kind: MemoryRelationKind::Contradicts,
            created_at_ms: -1,
        };
        assert!(invalid_time.normalized().is_err());
        assert!(MemoryRelationId::new("  ").is_err());
    }

    #[test]
    fn supersession_requires_distinct_ids_positive_version_and_valid_time() {
        let request = SupersedeMemoryRequest {
            relation_id: MemoryRelationId::new("supersede-1").unwrap(),
            source_id: memory_id("new"),
            target_id: memory_id("old"),
            expected_target_version: 1,
            superseded_at_ms: 2_000,
        };
        assert!(request.validate().is_ok());

        let mut invalid = request;
        invalid.expected_target_version = 0;
        assert!(invalid.validate().is_err());
    }
}
