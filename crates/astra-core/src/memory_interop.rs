//! Inspectable, one-way memory interchange for Astra and external knowledge stores.
//!
//! Import/export is an explicit host operation. External namespaces and
//! provenance are never trusted as authorization inputs. Imports are
//! insert-only, idempotent by deterministic source identity, and require the
//! host-provided MemoryWriteGate before persistence.

use crate::{
    AgentId, HostMemoryWriteGate, HostMemoryWriteRequest, MemoryEngine, MemoryId,
    MemoryImportBatchId, MemoryImportBatchStatus, MemoryImportConflictCode,
    MemoryImportItemOutcome, MemoryImportItemReceipt, MemoryImportJournalErrorCode,
    MemoryImportJournalStore, MemoryImportManifest, MemoryImportManifestInput,
    MemoryImportRelationshipOutcome, MemoryImportRelationshipReceipt, MemoryKind, MemoryNamespace,
    MemoryOrigin, MemoryProvenance, MemoryRecord, MemoryRelation, MemoryRelationId,
    MemoryRelationKind, MemoryRelationStore, MemoryScanQuery, MemoryScanStore,
    MemorySourceGovernanceEngine, MemorySourceLineageEngine, MemorySourceLineageOutcome,
    MemorySourceLineageRecord, MemorySourceLineageStore, MemorySourceLineageTarget, MemoryStatus,
    NewMemory, NewMemoryRelation, MAX_MEMORY_CONTENT_BYTES,
};
use anyhow::{bail, Context, Result};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub const MEMORY_INTERCHANGE_FORMAT_VERSION: u32 = 1;
pub const MAX_MEMORY_INTERCHANGE_RECORDS: usize = 1_000;
pub const MAX_MEMORY_INTERCHANGE_RELATIONS: usize = 5_000;
pub const MAX_MEMORY_INTERCHANGE_BYTES: usize = 32 * 1024 * 1024;
pub const MEMORY_INTERCHANGE_SCAN_PAGE: u32 = 100;
const MAX_MEMORY_INTERCHANGE_SCAN_RECORDS: usize = 10_000;
const MAX_SOURCE_KEY_CHARS: usize = 96;

/// Host-selected export visibility. Agent-private records are never exported
/// by an implicit default; callers must choose an explicit scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemoryExportScope {
    Shared,
    Agent {
        agent_id: AgentId,
        include_shared: bool,
    },
}

impl MemoryExportScope {
    fn validate(&self) -> Result<()> {
        if let Self::Agent { agent_id, .. } = self {
            validate_interchange_key(agent_id, "memory_export.agent_id", 128)?;
        }
        Ok(())
    }

    fn includes(&self, namespace: &MemoryNamespace) -> bool {
        match (self, namespace) {
            (Self::Shared, MemoryNamespace::Shared) => true,
            (
                Self::Agent {
                    agent_id,
                    include_shared: _,
                },
                MemoryNamespace::Agent {
                    agent_id: record_agent,
                },
            ) => agent_id == record_agent,
            (
                Self::Agent {
                    include_shared: true,
                    ..
                },
                MemoryNamespace::Shared,
            ) => true,
            _ => false,
        }
    }
}

/// Explicit, bounded export request. Export contains active, unexpired records
/// only; archived records remain in Astra and are not silently reactivated by
/// an external import.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryExportRequest {
    pub scope: MemoryExportScope,
    pub as_of_ms: i64,
    pub max_records: u32,
}

impl MemoryExportRequest {
    pub fn validate(&self) -> Result<()> {
        self.scope.validate()?;
        if self.as_of_ms < 0 {
            bail!("memory_export.as_of_ms must not be negative");
        }
        if !(1..=MAX_MEMORY_INTERCHANGE_RECORDS as u32).contains(&self.max_records) {
            bail!(
                "memory_export.max_records must be between 1 and {}",
                MAX_MEMORY_INTERCHANGE_RECORDS
            );
        }
        Ok(())
    }
}

/// Portable record payload. Namespace is deliberately omitted: import target
/// visibility is chosen by the trusted host, not by the external document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryInterchangeRecord {
    pub id: String,
    pub kind: MemoryKind,
    pub title: Option<String>,
    pub content: String,
    pub tags: Vec<String>,
    pub provenance: MemoryProvenance,
    pub confidence: u8,
    pub importance: u8,
    pub created_at_ms: i64,
    pub expires_at_ms: Option<i64>,
}

impl From<&MemoryRecord> for MemoryInterchangeRecord {
    fn from(record: &MemoryRecord) -> Self {
        Self {
            id: record.id.as_str().to_owned(),
            kind: record.kind,
            title: record.title.clone(),
            content: record.content.clone(),
            tags: record.tags.clone(),
            provenance: record.provenance.clone(),
            confidence: record.confidence,
            importance: record.importance,
            created_at_ms: record.created_at_ms,
            expires_at_ms: record.expires_at_ms,
        }
    }
}

/// Portable relationship. Endpoints reference record IDs inside the same
/// bundle. Relationships that cross the selected export scope are omitted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryInterchangeRelation {
    pub id: String,
    pub source_id: String,
    pub target_id: String,
    pub kind: String,
    pub created_at_ms: i64,
}

/// Versioned canonical JSON interchange envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryInterchangeBundle {
    pub format_version: u32,
    pub exporter: String,
    pub exported_at_ms: i64,
    pub records: Vec<MemoryInterchangeRecord>,
    #[serde(default)]
    pub relationships: Vec<MemoryInterchangeRelation>,
}

impl MemoryInterchangeBundle {
    pub fn validate(&self) -> Result<()> {
        if self.format_version != MEMORY_INTERCHANGE_FORMAT_VERSION {
            bail!(
                "unsupported memory interchange format version {}; expected {}",
                self.format_version,
                MEMORY_INTERCHANGE_FORMAT_VERSION
            );
        }
        if self.exporter.trim().is_empty() || self.exporter.chars().count() > 128 {
            bail!("memory interchange exporter is invalid");
        }
        if self.exported_at_ms < 0 {
            bail!("memory interchange exported_at_ms must not be negative");
        }
        if self.records.len() > MAX_MEMORY_INTERCHANGE_RECORDS {
            bail!(
                "memory interchange records exceed the maximum of {}",
                MAX_MEMORY_INTERCHANGE_RECORDS
            );
        }
        if self.relationships.len() > MAX_MEMORY_INTERCHANGE_RELATIONS {
            bail!(
                "memory interchange relationships exceed the maximum of {}",
                MAX_MEMORY_INTERCHANGE_RELATIONS
            );
        }

        let mut record_ids = BTreeSet::new();
        for record in &self.records {
            validate_interchange_key(&record.id, "memory_interchange.id", 128)?;
            if !record_ids.insert(record.id.as_str()) {
                bail!(
                    "memory interchange contains duplicate record ID '{}'",
                    record.id
                );
            }
            // Validate all user-controlled fields using the canonical domain
            // rules before planning any write.
            NewMemory {
                id: MemoryId::new("interchange-validation")?,
                namespace: MemoryNamespace::Shared,
                kind: record.kind,
                title: record.title.clone(),
                content: record.content.clone(),
                tags: record.tags.clone(),
                provenance: record.provenance.clone(),
                confidence: record.confidence,
                importance: record.importance,
                created_at_ms: record.created_at_ms,
                expires_at_ms: record.expires_at_ms,
            }
            .validate()
            .with_context(|| format!("invalid imported memory '{}'", record.id))?;
        }

        let mut relation_ids = BTreeSet::new();
        for relation in &self.relationships {
            validate_interchange_key(&relation.id, "memory_interchange.relationship.id", 128)?;
            validate_interchange_key(
                &relation.source_id,
                "memory_interchange.relationship.source_id",
                128,
            )?;
            validate_interchange_key(
                &relation.target_id,
                "memory_interchange.relationship.target_id",
                128,
            )?;
            if relation.source_id == relation.target_id {
                bail!("memory interchange relationship cannot point to itself");
            }
            if relation.created_at_ms < 0 {
                bail!("memory interchange relationship timestamp must not be negative");
            }
            if !record_ids.contains(relation.source_id.as_str())
                || !record_ids.contains(relation.target_id.as_str())
            {
                bail!(
                    "memory interchange relationship '{}' references a record outside the bundle",
                    relation.id
                );
            }
            if !relation_ids.insert(relation.id.as_str()) {
                bail!(
                    "memory interchange contains duplicate relationship ID '{}'",
                    relation.id
                );
            }
            let kind = MemoryRelationKind::from_db_str(&relation.kind)?;
            if kind == MemoryRelationKind::Supersedes {
                // Supersedes is a lifecycle operation (it archives its target),
                // not a passive relationship import.
                bail!(
                    "relationship '{}' uses Supersedes; lifecycle transitions require a separate explicit operation",
                    relation.id
                );
            }
        }
        Ok(())
    }

    pub fn to_json(&self) -> Result<String> {
        self.validate()?;
        let output = serde_json::to_string_pretty(self)
            .context("failed to serialize memory interchange bundle")?;
        if output.len() > MAX_MEMORY_INTERCHANGE_BYTES {
            bail!("serialized memory interchange bundle exceeds the byte limit");
        }
        Ok(output)
    }

    pub fn from_json(input: &str) -> Result<Self> {
        if input.len() > MAX_MEMORY_INTERCHANGE_BYTES {
            bail!("memory interchange input exceeds the byte limit");
        }
        let bundle: Self =
            serde_json::from_str(input).context("invalid memory interchange JSON")?;
        bundle.validate()?;
        Ok(bundle)
    }
}

/// One Obsidian-compatible Markdown file returned by the core formatter.
/// The CLI or another host owns filesystem paths and permissions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObsidianMemoryNote {
    pub filename: String,
    pub markdown: String,
}

/// Trusted destination chosen for an import. All imported rows receive this
/// namespace, regardless of any namespace metadata in the source bundle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryImportTarget {
    /// Stable name for the external source, e.g. obsidian-main-vault.
    pub source_key: String,
    /// Trusted agent identity authorizing the import operation.
    pub agent_id: AgentId,
    pub namespace: MemoryNamespace,
}

impl MemoryImportTarget {
    pub fn validate(&self) -> Result<()> {
        validate_interchange_key(
            &self.source_key,
            "memory_import.source_key",
            MAX_SOURCE_KEY_CHARS,
        )?;
        validate_interchange_key(&self.agent_id, "memory_import.agent_id", 128)?;
        if self
            .agent_id
            .chars()
            .any(|character| character == '/' || character == char::from(92) || character == ':')
        {
            bail!("memory_import.agent_id must be a logical identifier, not a filesystem path");
        }
        if self
            .source_key
            .chars()
            .any(|character| character == '/' || character == char::from(92) || character == ':')
        {
            bail!("memory_import.source_key must be a logical label, not a filesystem path");
        }
        self.namespace.validate()?;
        if let MemoryNamespace::Agent { agent_id } = &self.namespace {
            if agent_id != &self.agent_id {
                bail!("private import namespace must match the host-authorized agent_id");
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryImportItemStatus {
    Create,
    AlreadyPresent,
    Conflict,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryImportPlanItem {
    pub source_id: String,
    pub target_id: MemoryId,
    pub status: MemoryImportItemStatus,
    pub conflict_reason: Option<String>,
    pub memory: Option<NewMemory>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryImportPlanRelation {
    pub source_id: String,
    pub relation: NewMemoryRelation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryImportPlan {
    pub source_key: String,
    pub agent_id: AgentId,
    pub namespace: MemoryNamespace,
    pub format_version: u32,
    pub bundle_sha256: String,
    pub items: Vec<MemoryImportPlanItem>,
    pub relationships: Vec<MemoryImportPlanRelation>,
    pub skipped_relationships: u32,
    // Seal the public preview fields to the exact source bundle and trusted
    // target selected by the engine. Callers may review a plan but cannot
    // retarget or substitute its payload before apply.
    authorized_target: MemoryImportTarget,
    source_bundle: MemoryInterchangeBundle,
}

impl MemoryImportPlan {
    pub fn validate(&self) -> Result<()> {
        self.authorized_target.validate()?;
        if self.source_key != self.authorized_target.source_key
            || self.agent_id != self.authorized_target.agent_id
            || self.namespace != self.authorized_target.namespace
        {
            bail!("memory import plan target was modified after preview");
        }
        self.source_bundle.validate()?;
        if self.format_version != self.source_bundle.format_version
            || canonical_bundle_sha256(&self.source_bundle)? != self.bundle_sha256
        {
            bail!("memory import plan no longer matches its canonical source bundle");
        }
        if self.source_bundle.records.len() != self.items.len() {
            bail!("memory import plan record set differs from its source bundle");
        }
        let mut source_records = BTreeMap::new();
        let mut mapped_source_ids = BTreeMap::new();
        for record in &self.source_bundle.records {
            if source_records.insert(record.id.as_str(), record).is_some() {
                bail!("source bundle contains duplicate memory IDs");
            }
            mapped_source_ids.insert(
                record.id.clone(),
                imported_memory_id(&self.source_key, &record.id)?,
            );
        }
        if self.format_version != MEMORY_INTERCHANGE_FORMAT_VERSION {
            bail!("memory import plan uses an unsupported format version");
        }
        if self.bundle_sha256.len() != 64
            || !self
                .bundle_sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            bail!("memory import plan has an invalid bundle SHA-256 digest");
        }
        if self.items.len() > MAX_MEMORY_INTERCHANGE_RECORDS
            || self.relationships.len() > MAX_MEMORY_INTERCHANGE_RELATIONS
        {
            bail!("memory import plan exceeds the supported batch limits");
        }

        let mut source_ids = BTreeSet::new();
        let mut target_ids = BTreeSet::new();
        for item in &self.items {
            validate_interchange_key(&item.source_id, "memory_import.source_id", 128)?;
            if !source_ids.insert(item.source_id.clone()) {
                bail!("memory import plan contains duplicate source memory IDs");
            }
            let expected_id = imported_memory_id(&self.source_key, &item.source_id)?;
            if item.target_id != expected_id {
                bail!("memory import plan contains a non-deterministic target memory ID");
            }
            if !target_ids.insert(item.target_id.as_str().to_owned()) {
                bail!("memory import plan maps multiple source records to one target ID");
            }
            let source_record = source_records
                .get(item.source_id.as_str())
                .context("memory import plan contains a record outside its source bundle")?;
            let expected_memory =
                imported_memory_from_record(source_record, &self.source_key, &self.namespace)?;
            let memory = item
                .memory
                .as_ref()
                .context("memory import plan is missing a record payload")?;
            if memory != &expected_memory {
                bail!("memory import plan payload differs from its source bundle");
            }
            let expected_reference = format!("astra-import:{}:{}", self.source_key, item.source_id);
            if memory.provenance.origin != MemoryOrigin::Imported
                || memory.provenance.reference.as_deref() != Some(expected_reference.as_str())
            {
                bail!("memory import plan payload has invalid imported provenance");
            }
            if memory.clone().normalized()? != *memory {
                bail!("memory import plan payload must be normalized before apply");
            }
            match item.status {
                MemoryImportItemStatus::Conflict if item.conflict_reason.is_none() => {
                    bail!("conflicting memory import plan item requires a conflict reason")
                }
                MemoryImportItemStatus::Create | MemoryImportItemStatus::AlreadyPresent
                    if item.conflict_reason.is_some() =>
                {
                    bail!("non-conflicting memory import plan item cannot have a conflict reason")
                }
                _ => {}
            }
        }

        let mut expected_relationships = BTreeMap::new();
        let mut expected_skipped_relationships = 0_u32;
        for relation in &self.source_bundle.relationships {
            match imported_relation_from_bundle(relation, &self.source_key, &mapped_source_ids)? {
                Some(expected) => {
                    expected_relationships.insert(expected.source_id.clone(), expected.relation);
                }
                None => {
                    expected_skipped_relationships =
                        expected_skipped_relationships.saturating_add(1);
                }
            }
        }
        if self.skipped_relationships != expected_skipped_relationships
            || self.relationships.len() != expected_relationships.len()
        {
            bail!("memory import plan relationship set differs from its source bundle");
        }

        let mut relationship_sources = BTreeSet::new();
        let mut relationship_targets = BTreeSet::new();
        for item in &self.relationships {
            validate_interchange_key(&item.source_id, "memory_import.relationship.source_id", 128)?;
            if !relationship_sources.insert(item.source_id.clone()) {
                bail!("memory import plan contains duplicate source relationship IDs");
            }
            let expected_id = imported_relation_id(&self.source_key, &item.source_id)?;
            if item.relation.id.as_str() != expected_id.as_str() {
                bail!("memory import plan contains a non-deterministic target relationship ID");
            }
            let expected_relation = expected_relationships
                .get(&item.source_id)
                .context("memory import plan contains a relationship outside its source bundle")?;
            if &item.relation != expected_relation {
                bail!("memory import plan relationship differs from its source bundle");
            }
            if !relationship_targets.insert(item.relation.id.as_str().to_owned()) {
                bail!("memory import plan maps multiple source relationships to one target ID");
            }
            if !target_ids.contains(item.relation.source_id.as_str())
                || !target_ids.contains(item.relation.target_id.as_str())
            {
                bail!("memory import plan relationship endpoint is outside its target memory set");
            }
            if item.relation.kind == MemoryRelationKind::Supersedes {
                bail!("Supersedes relationships require an explicit lifecycle operation");
            }
            if item.relation.clone().normalized()? != item.relation {
                bail!("memory import plan relationship must be normalized before apply");
            }
        }
        Ok(())
    }

    pub fn create_count(&self) -> usize {
        self.items
            .iter()
            .filter(|item| item.status == MemoryImportItemStatus::Create)
            .count()
    }

    pub fn already_present_count(&self) -> usize {
        self.items
            .iter()
            .filter(|item| item.status == MemoryImportItemStatus::AlreadyPresent)
            .count()
    }

    pub fn conflict_count(&self) -> usize {
        self.items
            .iter()
            .filter(|item| item.status == MemoryImportItemStatus::Conflict)
            .count()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MemoryImportReport {
    pub memories_created: u32,
    pub memories_already_present: u32,
    pub relationships_applied: u32,
    pub relationships_skipped: u32,
}

/// Coordinates bounded export, pure preview/planning, and host-authorized
/// insert-only import. It does not start a watcher or keep an external store
/// open as a runtime dependency.
#[derive(Clone)]
pub struct MemoryInteroperabilityEngine {
    memory: MemoryEngine,
    scan_store: std::sync::Arc<dyn MemoryScanStore>,
    relation_store: Option<std::sync::Arc<dyn MemoryRelationStore>>,
    write_gate: HostMemoryWriteGate,
    import_journal: Option<std::sync::Arc<dyn MemoryImportJournalStore>>,
    source_governance: Option<MemorySourceGovernanceEngine>,
    source_lineage: Option<MemorySourceLineageEngine>,
}

impl MemoryInteroperabilityEngine {
    pub fn new(
        memory: MemoryEngine,
        scan_store: std::sync::Arc<dyn MemoryScanStore>,
        relation_store: Option<std::sync::Arc<dyn MemoryRelationStore>>,
        write_gate: HostMemoryWriteGate,
    ) -> Self {
        Self {
            memory,
            scan_store,
            relation_store,
            write_gate,
            import_journal: None,
            source_governance: None,
            source_lineage: None,
        }
    }

    /// Enable durable, metadata-only journaling for explicit import batches.
    pub fn with_import_journal(
        mut self,
        journal: std::sync::Arc<dyn MemoryImportJournalStore>,
    ) -> Self {
        self.import_journal = Some(journal);
        self
    }

    /// Attach the host-owned trust registry required for every import write.
    /// Import fails closed when no registry is configured.
    pub fn with_source_governance(mut self, governance: MemorySourceGovernanceEngine) -> Self {
        self.source_governance = Some(governance);
        self
    }

    /// Attach the durable source-to-target lineage store required for import.
    /// Import fails closed when this adapter is not configured.
    pub fn with_source_lineage(
        mut self,
        store: std::sync::Arc<dyn MemorySourceLineageStore>,
    ) -> Self {
        self.source_lineage = Some(MemorySourceLineageEngine::new(store));
        self
    }

    /// Export active, unexpired records in stable ID order. The scan has a
    /// separate hard ceiling so filtering another agent's records cannot
    /// accidentally turn into an unbounded database walk.
    pub async fn export_bundle(
        &self,
        request: MemoryExportRequest,
        exported_at_ms: i64,
    ) -> Result<MemoryInterchangeBundle> {
        request.validate()?;
        if exported_at_ms < 0 {
            bail!("memory_export.exported_at_ms must not be negative");
        }

        let mut records = Vec::new();
        let mut after_id: Option<MemoryId> = None;
        let mut scanned = 0_usize;

        loop {
            let page = self
                .scan_store
                .scan_active_memories(MemoryScanQuery {
                    after_id: after_id.clone(),
                    as_of_ms: request.as_of_ms,
                    limit: MEMORY_INTERCHANGE_SCAN_PAGE,
                })
                .await
                .context("failed to scan memories for export")?;
            if page.is_empty() {
                break;
            }
            if page.len() > MEMORY_INTERCHANGE_SCAN_PAGE as usize {
                bail!("memory scan adapter exceeded its requested page limit");
            }

            let page_len = page.len();
            for record in page {
                after_id = Some(record.id.clone());
                scanned = scanned.saturating_add(1);
                if scanned > MAX_MEMORY_INTERCHANGE_SCAN_RECORDS {
                    bail!(
                        "memory export scan exceeded the safety ceiling of {} records",
                        MAX_MEMORY_INTERCHANGE_SCAN_RECORDS
                    );
                }
                record.validate()?;
                if record.status != MemoryStatus::Active
                    || record
                        .expires_at_ms
                        .is_some_and(|expires_at| expires_at <= request.as_of_ms)
                    || !request.scope.includes(&record.namespace)
                {
                    continue;
                }
                records.push(MemoryInterchangeRecord::from(&record));
                if records.len() > request.max_records as usize {
                    bail!(
                        "memory export exceeds the requested maximum of {} records; no partial export was produced",
                        request.max_records
                    );
                }
            }

            if page_len < MEMORY_INTERCHANGE_SCAN_PAGE as usize {
                break;
            }
        }

        let exported_ids: BTreeSet<String> =
            records.iter().map(|record| record.id.clone()).collect();
        let mut relationships = BTreeMap::new();
        if let Some(relation_store) = &self.relation_store {
            for record_id in &exported_ids {
                let id = MemoryId::new(record_id.clone())?;
                for relation in relation_store
                    .list_memory_relations(id)
                    .await
                    .context("failed to scan memory relationships for export")?
                {
                    if !exported_ids.contains(relation.source_id.as_str())
                        || !exported_ids.contains(relation.target_id.as_str())
                        || relation.kind == MemoryRelationKind::Supersedes
                    {
                        continue;
                    }
                    relationships.insert(
                        relation.id.as_str().to_owned(),
                        MemoryInterchangeRelation {
                            id: relation.id.as_str().to_owned(),
                            source_id: relation.source_id.as_str().to_owned(),
                            target_id: relation.target_id.as_str().to_owned(),
                            kind: relation.kind.as_db_str().to_owned(),
                            created_at_ms: relation.created_at_ms,
                        },
                    );
                }
            }
        }

        let bundle = MemoryInterchangeBundle {
            format_version: MEMORY_INTERCHANGE_FORMAT_VERSION,
            exporter: "astra-core".into(),
            exported_at_ms,
            records,
            relationships: relationships.into_values().collect(),
        };
        bundle.validate()?;
        Ok(bundle)
    }

    /// Produce one Markdown note per record. The frontmatter is a strict YAML
    /// subset using JSON-quoted scalars/arrays, so strings are escaped safely
    /// and the same parser can read the exact format back without a YAML
    /// implementation becoming a runtime dependency.
    pub fn to_obsidian_notes(bundle: &MemoryInterchangeBundle) -> Result<Vec<ObsidianMemoryNote>> {
        bundle.validate()?;
        let mut notes = Vec::with_capacity(bundle.records.len());
        for record in &bundle.records {
            let related = bundle
                .relationships
                .iter()
                .filter(|relation| {
                    relation.source_id == record.id || relation.target_id == record.id
                })
                .cloned()
                .collect::<Vec<_>>();
            let fields = vec![
                format!(
                    "astra_memory_version: {}",
                    MEMORY_INTERCHANGE_FORMAT_VERSION
                ),
                format!("id: {}", serde_json::to_string(&record.id)?),
                format!("kind: {}", serde_json::to_string(&record.kind)?),
                format!("title: {}", serde_json::to_string(&record.title)?),
                format!("tags: {}", serde_json::to_string(&record.tags)?),
                format!("provenance: {}", serde_json::to_string(&record.provenance)?),
                format!("confidence: {}", record.confidence),
                format!("importance: {}", record.importance),
                format!("created_at_ms: {}", record.created_at_ms),
                format!(
                    "expires_at_ms: {}",
                    serde_json::to_string(&record.expires_at_ms)?
                ),
                format!("relationships: {}", serde_json::to_string(&related)?),
            ];
            let markdown = format!("---\n{}\n---\n{}", fields.join("\n"), record.content);
            notes.push(ObsidianMemoryNote {
                filename: obsidian_filename(&record.id),
                markdown,
            });
        }
        Ok(notes)
    }

    /// Parse a directory's Markdown notes into one canonical interchange
    /// bundle. Caller controls which files are read from disk.
    pub fn from_obsidian_notes(
        notes: &[ObsidianMemoryNote],
        exported_at_ms: i64,
    ) -> Result<MemoryInterchangeBundle> {
        if notes.len() > MAX_MEMORY_INTERCHANGE_RECORDS {
            bail!(
                "Obsidian import contains more than {} notes",
                MAX_MEMORY_INTERCHANGE_RECORDS
            );
        }
        let mut records = Vec::with_capacity(notes.len());
        let mut relationships = BTreeMap::new();
        for note in notes {
            let (record, note_relationships) = parse_obsidian_note(&note.markdown)
                .with_context(|| format!("invalid Obsidian note '{}'", note.filename))?;
            records.push(record);
            for relation in note_relationships {
                if let Some(existing) = relationships.get(&relation.id) {
                    if existing != &relation {
                        bail!(
                            "Obsidian notes contain conflicting definitions for relationship '{}'",
                            relation.id
                        );
                    }
                } else {
                    relationships.insert(relation.id.clone(), relation);
                }
            }
        }
        let bundle = MemoryInterchangeBundle {
            format_version: MEMORY_INTERCHANGE_FORMAT_VERSION,
            exporter: "obsidian".into(),
            exported_at_ms,
            records,
            relationships: relationships.into_values().collect(),
        };
        bundle.validate()?;
        Ok(bundle)
    }

    /// Build a no-write import plan. The external record's namespace and
    /// provenance are display metadata only; target namespace and import
    /// provenance are rebuilt from trusted host input.
    pub async fn plan_import(
        &self,
        bundle: &MemoryInterchangeBundle,
        target: MemoryImportTarget,
    ) -> Result<MemoryImportPlan> {
        bundle.validate()?;
        target.validate()?;

        let mut mapped_ids = BTreeMap::new();
        let mut items = Vec::with_capacity(bundle.records.len());
        for record in &bundle.records {
            let target_id = imported_memory_id(&target.source_key, &record.id)?;
            if mapped_ids
                .insert(record.id.clone(), target_id.clone())
                .is_some()
            {
                bail!("duplicate source memory ID '{}'", record.id);
            }
            let memory =
                imported_memory_from_record(record, &target.source_key, &target.namespace)?;

            let (status, conflict_reason) = match self.memory.get(target_id.clone()).await? {
                None => (MemoryImportItemStatus::Create, None),
                Some(existing) if imported_record_matches(&existing, &memory) => {
                    (MemoryImportItemStatus::AlreadyPresent, None)
                }
                Some(existing) => (
                    MemoryImportItemStatus::Conflict,
                    Some(format!(
                        "target ID already exists with different content or lifecycle (status={:?}, version={})",
                        existing.status, existing.version
                    )),
                ),
            };
            items.push(MemoryImportPlanItem {
                source_id: record.id.clone(),
                target_id,
                status,
                conflict_reason,
                memory: Some(memory),
            });
        }

        let mut relationships = Vec::new();
        let mut skipped_relationships = 0_u32;
        for relation in &bundle.relationships {
            match imported_relation_from_bundle(relation, &target.source_key, &mapped_ids)? {
                Some(mapped) => relationships.push(mapped),
                None => skipped_relationships = skipped_relationships.saturating_add(1),
            }
        }

        let bundle_sha256 = canonical_bundle_sha256(bundle)?;
        Ok(MemoryImportPlan {
            source_key: target.source_key.clone(),
            agent_id: target.agent_id.clone(),
            namespace: target.namespace.clone(),
            format_version: bundle.format_version,
            bundle_sha256,
            items,
            relationships,
            skipped_relationships,
            authorized_target: target,
            source_bundle: bundle.clone(),
        })
    }

    /// Apply a previously reviewed plan. Conflicts abort before the first write.
    /// If interrupted midway, retrying the same plan is safe: record IDs and
    /// relationship IDs are deterministic and exact creates are idempotent.
    pub async fn apply_import_plan(&self, plan: MemoryImportPlan) -> Result<MemoryImportReport> {
        plan.validate()?;
        let governance = self
            .source_governance
            .as_ref()
            .context("memory source governance must be configured before import")?;
        governance.authorize_import(&plan.source_key).await?;
        let lineage = self
            .source_lineage
            .as_ref()
            .context("memory source lineage store must be configured before import")?;
        if let Some(journal) = &self.import_journal {
            return self
                .apply_import_plan_journaled(plan, journal.as_ref(), lineage)
                .await;
        }
        self.apply_import_plan_without_journal(plan, lineage).await
    }

    async fn apply_import_plan_without_journal(
        &self,
        plan: MemoryImportPlan,
        lineage: &MemorySourceLineageEngine,
    ) -> Result<MemoryImportReport> {
        if plan.conflict_count() > 0 {
            bail!(
                "memory import has {} conflicts; no writes were attempted",
                plan.conflict_count()
            );
        }
        if !plan.relationships.is_empty() && self.relation_store.is_none() {
            bail!("memory relationship import requires a configured relation store");
        }

        let mut report = MemoryImportReport {
            relationships_skipped: plan.skipped_relationships,
            ..MemoryImportReport::default()
        };

        for item in &plan.items {
            let expected = item
                .memory
                .as_ref()
                .context("memory import plan is missing its expected memory payload")?;
            let outcome = match item.status {
                MemoryImportItemStatus::Conflict => {
                    bail!("memory import plan unexpectedly contains a conflict");
                }
                MemoryImportItemStatus::AlreadyPresent => {
                    match self.memory.get(item.target_id.clone()).await? {
                        Some(existing) if imported_record_matches(&existing, expected) => {
                            MemorySourceLineageOutcome::AlreadyPresent
                        }
                        _ => {
                            bail!(
                                "memory '{}' changed after preview; rebuild the import plan",
                                item.source_id
                            );
                        }
                    }
                }
                MemoryImportItemStatus::Create => {
                    match self
                        .write_gate
                        .remember_from_host(HostMemoryWriteRequest {
                            agent_id: plan.agent_id.clone(),
                            memory: expected.clone(),
                        })
                        .await
                    {
                        Ok(_) => MemorySourceLineageOutcome::Created,
                        Err(error) => match self.memory.get(item.target_id.clone()).await? {
                            Some(existing) if imported_record_matches(&existing, expected) => {
                                MemorySourceLineageOutcome::AlreadyPresent
                            }
                            _ => {
                                return Err(error).context(format!(
                                    "failed to import memory '{}'; completed inserts are safe to retry",
                                    item.source_id
                                ));
                            }
                        },
                    }
                }
            };
            match outcome {
                MemorySourceLineageOutcome::Created => {
                    report.memories_created = report.memories_created.saturating_add(1);
                }
                MemorySourceLineageOutcome::AlreadyPresent => {
                    report.memories_already_present =
                        report.memories_already_present.saturating_add(1);
                }
            }
            record_memory_source_lineage(
                lineage,
                &plan.source_key,
                None,
                &item.source_id,
                item.target_id.clone(),
                outcome,
                memory_import_now_ms()?,
            )
            .await?;
        }

        if let Some(relation_store) = &self.relation_store {
            for item in &plan.relationships {
                let expected = item.relation.clone().normalized()?;
                let relations = relation_store
                    .list_memory_relations(expected.source_id.clone())
                    .await?;
                let existing = relations.iter().find(|relation| relation.id == expected.id);
                let outcome = if let Some(existing) = existing {
                    if !imported_relation_matches(existing, &expected) {
                        bail!(
                            "relationship '{}' conflicts with an existing row",
                            item.source_id
                        );
                    }
                    MemorySourceLineageOutcome::AlreadyPresent
                } else {
                    match relation_store
                        .create_memory_relation(expected.clone())
                        .await
                    {
                        Ok(_) => MemorySourceLineageOutcome::Created,
                        Err(error) => {
                            let retry = relation_store
                                .list_memory_relations(expected.source_id.clone())
                                .await?;
                            match retry.iter().find(|relation| relation.id == expected.id) {
                                Some(existing)
                                    if imported_relation_matches(existing, &expected) =>
                                {
                                    MemorySourceLineageOutcome::AlreadyPresent
                                }
                                _ => {
                                    return Err(error).context(format!(
                                        "failed to import relationship '{}'; retry is safe",
                                        item.source_id
                                    ));
                                }
                            }
                        }
                    }
                };
                report.relationships_applied = report.relationships_applied.saturating_add(1);
                record_relationship_source_lineage(
                    lineage,
                    &plan.source_key,
                    None,
                    &item.source_id,
                    expected.id,
                    outcome,
                    memory_import_now_ms()?,
                )
                .await?;
            }
        }

        Ok(report)
    }

    async fn apply_import_plan_journaled(
        &self,
        plan: MemoryImportPlan,
        journal: &dyn MemoryImportJournalStore,
        lineage: &MemorySourceLineageEngine,
    ) -> Result<MemoryImportReport> {
        if !plan.relationships.is_empty() && self.relation_store.is_none() {
            bail!("memory relationship import requires a configured relation store");
        }

        let manifest = MemoryImportManifest::new(MemoryImportManifestInput {
            source_key: plan.source_key.clone(),
            agent_id: plan.agent_id.clone(),
            namespace: plan.namespace.clone(),
            format_version: plan.format_version,
            bundle_sha256: plan.bundle_sha256.clone(),
            expected_memory_count: u32::try_from(plan.items.len())?,
            expected_relationship_count: u32::try_from(plan.relationships.len())?,
            started_at_ms: memory_import_now_ms()?,
        })?;
        let batch = journal.begin_memory_import(manifest).await?;
        if batch.status == MemoryImportBatchStatus::Blocked {
            bail!("memory import batch '{}' is blocked", batch.manifest.id);
        }

        let batch_id = batch.manifest.id.clone();
        let details = journal
            .get_memory_import_details(batch_id.clone())
            .await?
            .context("memory import journal batch disappeared after begin")?;
        let mut memory_receipts = BTreeMap::new();
        for receipt in details.memory_items {
            memory_receipts.insert(receipt.source_id.clone(), receipt);
        }
        let mut relationship_receipts = BTreeMap::new();
        for receipt in details.relationships {
            relationship_receipts.insert(receipt.source_id.clone(), receipt);
        }

        if batch.status == MemoryImportBatchStatus::Completed {
            self.reconcile_import_lineage(
                &plan,
                Some(batch_id.clone()),
                lineage,
                &memory_receipts,
                &relationship_receipts,
            )
            .await?;
            return Ok(MemoryImportReport {
                memories_created: batch.created_count,
                memories_already_present: batch.already_present_count,
                relationships_applied: batch.relationships_created_count
                    + batch.relationships_already_present_count,
                relationships_skipped: plan.skipped_relationships,
            });
        }

        if memory_receipts
            .values()
            .any(|receipt| receipt.outcome == MemoryImportItemOutcome::Conflict)
        {
            journal
                .mark_memory_import_blocked(
                    batch_id,
                    memory_import_now_ms()?,
                    MemoryImportJournalErrorCode::TargetMismatch,
                )
                .await?;
            bail!("memory import already has a conflict receipt; batch is blocked");
        }

        if plan.conflict_count() > 0 {
            for item in &plan.items {
                if item.status != MemoryImportItemStatus::Conflict {
                    continue;
                }
                let fingerprint =
                    memory_import_receipt_fingerprint("srcm-", &plan.source_key, &item.source_id)?;
                if memory_receipts.contains_key(&fingerprint) {
                    continue;
                }
                let receipt = MemoryImportItemReceipt {
                    batch_id: batch_id.clone(),
                    source_id: fingerprint.clone(),
                    target_id: item.target_id.clone(),
                    outcome: MemoryImportItemOutcome::Conflict,
                    conflict_code: Some(MemoryImportConflictCode::TargetIdCollision),
                    recorded_at_ms: memory_import_now_ms()?,
                };
                let saved = journal.record_memory_import_item(receipt).await?;
                memory_receipts.insert(saved.source_id.clone(), saved);
            }
            journal
                .mark_memory_import_blocked(
                    batch_id,
                    memory_import_now_ms()?,
                    MemoryImportJournalErrorCode::TargetMismatch,
                )
                .await?;
            bail!(
                "memory import contains {} conflicts; no new writes were attempted",
                plan.conflict_count()
            );
        }

        for item in &plan.items {
            let fingerprint =
                memory_import_receipt_fingerprint("srcm-", &plan.source_key, &item.source_id)?;
            let expected = item
                .memory
                .as_ref()
                .context("memory import plan is missing its expected memory payload")?;
            let previous = memory_receipts.get(&fingerprint).cloned();
            let existing = self.memory.get(item.target_id.clone()).await?;

            if let Some(receipt) = previous {
                if receipt.target_id != item.target_id {
                    journal
                        .mark_memory_import_blocked(
                            batch_id.clone(),
                            memory_import_now_ms()?,
                            MemoryImportJournalErrorCode::TargetMismatch,
                        )
                        .await?;
                    bail!("memory receipt target does not match the import plan");
                }
                match existing {
                    Some(existing) if imported_record_matches(&existing, expected) => continue,
                    _ => {
                        journal
                            .mark_memory_import_blocked(
                                batch_id.clone(),
                                memory_import_now_ms()?,
                                MemoryImportJournalErrorCode::TargetMismatch,
                            )
                            .await?;
                        bail!(
                            "memory '{}' changed or disappeared after its receipt; batch is blocked",
                            item.source_id
                        );
                    }
                }
            }

            match existing {
                Some(existing) if imported_record_matches(&existing, expected) => {
                    let receipt = MemoryImportItemReceipt {
                        batch_id: batch_id.clone(),
                        source_id: fingerprint.clone(),
                        target_id: item.target_id.clone(),
                        outcome: MemoryImportItemOutcome::AlreadyPresent,
                        conflict_code: None,
                        recorded_at_ms: memory_import_now_ms()?,
                    };
                    let saved = journal.record_memory_import_item(receipt).await?;
                    memory_receipts.insert(saved.source_id.clone(), saved);
                }
                Some(existing) => {
                    let conflict_code = if existing.status != MemoryStatus::Active {
                        MemoryImportConflictCode::TargetArchivedOrExpired
                    } else {
                        MemoryImportConflictCode::TargetIdCollision
                    };
                    let receipt = MemoryImportItemReceipt {
                        batch_id: batch_id.clone(),
                        source_id: fingerprint.clone(),
                        target_id: item.target_id.clone(),
                        outcome: MemoryImportItemOutcome::Conflict,
                        conflict_code: Some(conflict_code),
                        recorded_at_ms: memory_import_now_ms()?,
                    };
                    let saved = journal.record_memory_import_item(receipt).await?;
                    memory_receipts.insert(saved.source_id.clone(), saved);
                    journal
                        .mark_memory_import_blocked(
                            batch_id.clone(),
                            memory_import_now_ms()?,
                            MemoryImportJournalErrorCode::TargetMismatch,
                        )
                        .await?;
                    bail!(
                        "memory '{}' collides with an existing row; batch is blocked",
                        item.source_id
                    );
                }
                None if item.status == MemoryImportItemStatus::AlreadyPresent => {
                    journal
                        .mark_memory_import_blocked(
                            batch_id.clone(),
                            memory_import_now_ms()?,
                            MemoryImportJournalErrorCode::TargetMismatch,
                        )
                        .await?;
                    bail!(
                        "memory '{}' disappeared after preview; batch is blocked",
                        item.source_id
                    );
                }
                None => {
                    match self
                        .write_gate
                        .remember_from_host(HostMemoryWriteRequest {
                            agent_id: plan.agent_id.clone(),
                            memory: expected.clone(),
                        })
                        .await
                    {
                        Ok(_) => {
                            let receipt = MemoryImportItemReceipt {
                                batch_id: batch_id.clone(),
                                source_id: fingerprint.clone(),
                                target_id: item.target_id.clone(),
                                outcome: MemoryImportItemOutcome::Created,
                                conflict_code: None,
                                recorded_at_ms: memory_import_now_ms()?,
                            };
                            let saved = journal.record_memory_import_item(receipt).await?;
                            memory_receipts.insert(saved.source_id.clone(), saved);
                        }
                        Err(error) => match self.memory.get(item.target_id.clone()).await? {
                            Some(existing) if imported_record_matches(&existing, expected) => {
                                let receipt = MemoryImportItemReceipt {
                                    batch_id: batch_id.clone(),
                                    source_id: fingerprint.clone(),
                                    target_id: item.target_id.clone(),
                                    outcome: MemoryImportItemOutcome::AlreadyPresent,
                                    conflict_code: None,
                                    recorded_at_ms: memory_import_now_ms()?,
                                };
                                let saved = journal.record_memory_import_item(receipt).await?;
                                memory_receipts.insert(saved.source_id.clone(), saved);
                            }
                            Some(_) => {
                                let receipt = MemoryImportItemReceipt {
                                    batch_id: batch_id.clone(),
                                    source_id: fingerprint.clone(),
                                    target_id: item.target_id.clone(),
                                    outcome: MemoryImportItemOutcome::Conflict,
                                    conflict_code: Some(
                                        MemoryImportConflictCode::TargetIdCollision,
                                    ),
                                    recorded_at_ms: memory_import_now_ms()?,
                                };
                                let saved = journal.record_memory_import_item(receipt).await?;
                                memory_receipts.insert(saved.source_id.clone(), saved);
                                journal
                                    .mark_memory_import_blocked(
                                        batch_id.clone(),
                                        memory_import_now_ms()?,
                                        MemoryImportJournalErrorCode::TargetMismatch,
                                    )
                                    .await?;
                                return Err(error)
                                    .context("memory target collision; batch is blocked");
                            }
                            None => {
                                let _ = journal
                                    .mark_memory_import_interrupted(
                                        batch_id.clone(),
                                        MemoryImportJournalErrorCode::StorageUnavailable,
                                    )
                                    .await;
                                return Err(error)
                                    .context("memory import failed; batch remains resumable");
                            }
                        },
                    }
                }
            }
        }

        if let Some(relation_store) = &self.relation_store {
            for item in &plan.relationships {
                let fingerprint =
                    memory_import_receipt_fingerprint("srcr-", &plan.source_key, &item.source_id)?;
                let expected = item.relation.clone().normalized()?;
                let previous = relationship_receipts.get(&fingerprint).cloned();
                let relations = relation_store
                    .list_memory_relations(expected.source_id.clone())
                    .await?;
                let existing = relations.iter().find(|relation| relation.id == expected.id);

                if let Some(receipt) = previous {
                    if receipt.target_id != expected.id
                        || !existing
                            .is_some_and(|relation| imported_relation_matches(relation, &expected))
                    {
                        journal
                            .mark_memory_import_blocked(
                                batch_id.clone(),
                                memory_import_now_ms()?,
                                MemoryImportJournalErrorCode::RelationshipConflict,
                            )
                            .await?;
                        bail!(
                            "relationship '{}' changed after receipt; batch is blocked",
                            item.source_id
                        );
                    }
                    continue;
                }

                if let Some(existing) = existing {
                    if imported_relation_matches(existing, &expected) {
                        let receipt = MemoryImportRelationshipReceipt {
                            batch_id: batch_id.clone(),
                            source_id: fingerprint.clone(),
                            target_id: expected.id.clone(),
                            outcome: MemoryImportRelationshipOutcome::AlreadyPresent,
                            recorded_at_ms: memory_import_now_ms()?,
                        };
                        let saved = journal.record_memory_import_relationship(receipt).await?;
                        relationship_receipts.insert(saved.source_id.clone(), saved);
                        continue;
                    }
                    journal
                        .mark_memory_import_blocked(
                            batch_id.clone(),
                            memory_import_now_ms()?,
                            MemoryImportJournalErrorCode::RelationshipConflict,
                        )
                        .await?;
                    bail!(
                        "relationship '{}' conflicts with an existing row; batch is blocked",
                        item.source_id
                    );
                }

                match relation_store
                    .create_memory_relation(expected.clone())
                    .await
                {
                    Ok(_) => {
                        let receipt = MemoryImportRelationshipReceipt {
                            batch_id: batch_id.clone(),
                            source_id: fingerprint.clone(),
                            target_id: expected.id.clone(),
                            outcome: MemoryImportRelationshipOutcome::Created,
                            recorded_at_ms: memory_import_now_ms()?,
                        };
                        let saved = journal.record_memory_import_relationship(receipt).await?;
                        relationship_receipts.insert(saved.source_id.clone(), saved);
                    }
                    Err(error) => {
                        let retry = relation_store
                            .list_memory_relations(expected.source_id.clone())
                            .await?;
                        if retry
                            .iter()
                            .any(|relation| imported_relation_matches(relation, &expected))
                        {
                            let receipt = MemoryImportRelationshipReceipt {
                                batch_id: batch_id.clone(),
                                source_id: fingerprint.clone(),
                                target_id: expected.id.clone(),
                                outcome: MemoryImportRelationshipOutcome::AlreadyPresent,
                                recorded_at_ms: memory_import_now_ms()?,
                            };
                            let saved = journal.record_memory_import_relationship(receipt).await?;
                            relationship_receipts.insert(saved.source_id.clone(), saved);
                        } else if retry.iter().any(|relation| relation.id == expected.id) {
                            journal
                                .mark_memory_import_blocked(
                                    batch_id.clone(),
                                    memory_import_now_ms()?,
                                    MemoryImportJournalErrorCode::RelationshipConflict,
                                )
                                .await?;
                            return Err(error)
                                .context("relationship target mismatch; batch is blocked");
                        } else {
                            let _ = journal
                                .mark_memory_import_interrupted(
                                    batch_id.clone(),
                                    MemoryImportJournalErrorCode::Interrupted,
                                )
                                .await;
                            return Err(error)
                                .context("relationship import failed; batch remains resumable");
                        }
                    }
                }
            }
        }

        self.reconcile_import_lineage(
            &plan,
            Some(batch_id.clone()),
            lineage,
            &memory_receipts,
            &relationship_receipts,
        )
        .await?;

        let completed = journal
            .complete_memory_import(batch_id, memory_import_now_ms()?)
            .await?;
        completed.validate()?;
        Ok(MemoryImportReport {
            memories_created: completed.created_count,
            memories_already_present: completed.already_present_count,
            relationships_applied: completed.relationships_created_count
                + completed.relationships_already_present_count,
            relationships_skipped: plan.skipped_relationships,
        })
    }

    /// Reconcile lineage only from successful durable receipts and revalidated
    /// targets. This also repairs the narrow crash window after a receipt was
    /// committed but before its lineage row was written.
    async fn reconcile_import_lineage(
        &self,
        plan: &MemoryImportPlan,
        batch_id: Option<MemoryImportBatchId>,
        lineage: &MemorySourceLineageEngine,
        memory_receipts: &BTreeMap<String, MemoryImportItemReceipt>,
        relationship_receipts: &BTreeMap<String, MemoryImportRelationshipReceipt>,
    ) -> Result<()> {
        for item in &plan.items {
            let fingerprint =
                memory_import_receipt_fingerprint("srcm-", &plan.source_key, &item.source_id)?;
            let receipt = memory_receipts
                .get(&fingerprint)
                .context("memory import completed without an item receipt")?;
            if receipt.target_id != item.target_id {
                bail!("memory import receipt target does not match the lineage plan");
            }
            let outcome = match receipt.outcome {
                MemoryImportItemOutcome::Created => MemorySourceLineageOutcome::Created,
                MemoryImportItemOutcome::AlreadyPresent => {
                    MemorySourceLineageOutcome::AlreadyPresent
                }
                MemoryImportItemOutcome::Conflict => {
                    bail!("conflicting memory receipt cannot create source lineage");
                }
            };
            let expected = item
                .memory
                .as_ref()
                .context("memory import plan is missing its lineage payload")?;
            match self.memory.get(item.target_id.clone()).await? {
                Some(existing) if imported_record_matches(&existing, expected) => {}
                _ => bail!("memory import target changed before lineage reconciliation"),
            }
            record_memory_source_lineage(
                lineage,
                &plan.source_key,
                batch_id.clone(),
                &item.source_id,
                item.target_id.clone(),
                outcome,
                receipt.recorded_at_ms,
            )
            .await?;
        }

        if !plan.relationships.is_empty() && self.relation_store.is_none() {
            bail!("memory relationship lineage requires a configured relation store");
        }
        if let Some(relation_store) = &self.relation_store {
            for item in &plan.relationships {
                let fingerprint =
                    memory_import_receipt_fingerprint("srcr-", &plan.source_key, &item.source_id)?;
                let receipt = relationship_receipts
                    .get(&fingerprint)
                    .context("memory import completed without a relationship receipt")?;
                let expected = item.relation.clone().normalized()?;
                if receipt.target_id != expected.id {
                    bail!("relationship import receipt target does not match the lineage plan");
                }
                let outcome = match receipt.outcome {
                    MemoryImportRelationshipOutcome::Created => MemorySourceLineageOutcome::Created,
                    MemoryImportRelationshipOutcome::AlreadyPresent => {
                        MemorySourceLineageOutcome::AlreadyPresent
                    }
                };
                let relations = relation_store
                    .list_memory_relations(expected.source_id.clone())
                    .await?;
                if !relations
                    .iter()
                    .any(|relation| imported_relation_matches(relation, &expected))
                {
                    bail!("relationship import target changed before lineage reconciliation");
                }
                record_relationship_source_lineage(
                    lineage,
                    &plan.source_key,
                    batch_id.clone(),
                    &item.source_id,
                    expected.id,
                    outcome,
                    receipt.recorded_at_ms,
                )
                .await?;
            }
        }
        Ok(())
    }
}

fn imported_memory_from_record(
    record: &MemoryInterchangeRecord,
    source_key: &str,
    namespace: &MemoryNamespace,
) -> Result<NewMemory> {
    let target_id = imported_memory_id(source_key, &record.id)?;
    let reference = format!("astra-import:{source_key}:{}", record.id);
    NewMemory {
        id: target_id,
        namespace: namespace.clone(),
        kind: record.kind,
        title: record.title.clone(),
        content: record.content.clone(),
        tags: record.tags.clone(),
        provenance: MemoryProvenance {
            origin: MemoryOrigin::Imported,
            reference: Some(reference),
        },
        confidence: record.confidence,
        importance: record.importance,
        created_at_ms: record.created_at_ms,
        expires_at_ms: record.expires_at_ms,
    }
    .normalized()
}

fn imported_relation_from_bundle(
    relation: &MemoryInterchangeRelation,
    source_key: &str,
    mapped_ids: &BTreeMap<String, MemoryId>,
) -> Result<Option<MemoryImportPlanRelation>> {
    let (Some(source_id), Some(target_id)) = (
        mapped_ids.get(&relation.source_id),
        mapped_ids.get(&relation.target_id),
    ) else {
        return Ok(None);
    };
    let kind = MemoryRelationKind::from_db_str(&relation.kind)?;
    if kind == MemoryRelationKind::Supersedes {
        bail!("Supersedes relationships require an explicit lifecycle operation");
    }
    let relation_id = imported_relation_id(source_key, &relation.id)?;
    let mapped = NewMemoryRelation {
        id: MemoryRelationId::new(relation_id)?,
        source_id: source_id.clone(),
        target_id: target_id.clone(),
        kind,
        created_at_ms: relation.created_at_ms,
    }
    .normalized()?;
    Ok(Some(MemoryImportPlanRelation {
        source_id: relation.id.clone(),
        relation: mapped,
    }))
}

fn memory_import_receipt_fingerprint(
    prefix: &str,
    source_key: &str,
    source_id: &str,
) -> Result<String> {
    validate_interchange_key(source_key, "memory_import.source_key", MAX_SOURCE_KEY_CHARS)?;
    validate_interchange_key(source_id, "memory_import.source_id", 128)?;
    let identity = serde_json::to_vec(&(
        "astra-memory-import-receipt-v1",
        prefix,
        source_key,
        source_id,
    ))?;
    let digest = Sha256::digest(identity);
    let mut suffix = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        write!(&mut suffix, "{byte:02x}")?;
    }
    Ok(format!("{prefix}{suffix}"))
}

fn canonical_bundle_sha256(bundle: &MemoryInterchangeBundle) -> Result<String> {
    let mut canonical = bundle.clone();
    canonical.exporter = "astra-memory-interchange".to_owned();
    canonical.exported_at_ms = 0;
    canonical
        .records
        .sort_by(|left, right| left.id.cmp(&right.id));
    canonical
        .relationships
        .sort_by(|left, right| left.id.cmp(&right.id));
    let json = canonical.to_json()?;
    let digest = Sha256::digest(json.as_bytes());
    let mut output = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        write!(&mut output, "{byte:02x}")?;
    }
    Ok(output)
}

async fn record_memory_source_lineage(
    lineage: &MemorySourceLineageEngine,
    source_key: &str,
    batch_id: Option<MemoryImportBatchId>,
    source_id: &str,
    target_id: MemoryId,
    outcome: MemorySourceLineageOutcome,
    recorded_at_ms: i64,
) -> Result<()> {
    let source_fingerprint = memory_import_receipt_fingerprint("srcm-", source_key, source_id)?;
    lineage
        .record(MemorySourceLineageRecord {
            source_key: source_key.to_owned(),
            batch_id,
            source_fingerprint,
            target: MemorySourceLineageTarget::Memory(target_id),
            outcome,
            recorded_at_ms,
        })
        .await?;
    Ok(())
}

async fn record_relationship_source_lineage(
    lineage: &MemorySourceLineageEngine,
    source_key: &str,
    batch_id: Option<MemoryImportBatchId>,
    source_id: &str,
    target_id: MemoryRelationId,
    outcome: MemorySourceLineageOutcome,
    recorded_at_ms: i64,
) -> Result<()> {
    let source_fingerprint = memory_import_receipt_fingerprint("srcr-", source_key, source_id)?;
    lineage
        .record(MemorySourceLineageRecord {
            source_key: source_key.to_owned(),
            batch_id,
            source_fingerprint,
            target: MemorySourceLineageTarget::Relationship(target_id),
            outcome,
            recorded_at_ms,
        })
        .await?;
    Ok(())
}

fn memory_import_now_ms() -> Result<i64> {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .context("system clock is before Unix epoch")?;
    i64::try_from(elapsed.as_millis()).context("system timestamp exceeds signed 64-bit range")
}

fn imported_relation_matches(existing: &MemoryRelation, expected: &NewMemoryRelation) -> bool {
    let Ok(expected) = expected.clone().normalized() else {
        return false;
    };
    existing.id == expected.id
        && existing.source_id == expected.source_id
        && existing.target_id == expected.target_id
        && existing.kind == expected.kind
        && existing.created_at_ms == expected.created_at_ms
}

fn imported_record_matches(existing: &MemoryRecord, expected: &NewMemory) -> bool {
    existing.id == expected.id
        && existing.status == MemoryStatus::Active
        && existing.namespace == expected.namespace
        && existing.kind == expected.kind
        && existing.title == expected.title
        && existing.content == expected.content
        && existing.tags == expected.tags
        && existing.provenance == expected.provenance
        && existing.confidence == expected.confidence
        && existing.importance == expected.importance
        && existing.created_at_ms == expected.created_at_ms
        && existing.updated_at_ms == expected.created_at_ms
        && existing.expires_at_ms == expected.expires_at_ms
        && existing.version == 1
}

fn validate_interchange_key(value: &str, field: &str, max_chars: usize) -> Result<()> {
    if value.trim().is_empty() || value != value.trim() {
        bail!("{field} must not be empty or padded with whitespace");
    }
    if value.chars().count() > max_chars || value.chars().any(char::is_control) {
        bail!("{field} exceeds its length limit or contains control characters");
    }
    Ok(())
}

fn hash_identity(prefix: &str, source_key: &str, source_id: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(b"astra-memory-interchange-v1");
    digest.update([0]);
    digest.update(source_key.as_bytes());
    digest.update([0]);
    digest.update(source_id.as_bytes());
    let bytes = digest.finalize();
    let hex = bytes[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    format!("{prefix}-{hex}")
}

fn imported_memory_id(source_key: &str, source_id: &str) -> Result<MemoryId> {
    validate_interchange_key(source_key, "memory_import.source_key", MAX_SOURCE_KEY_CHARS)?;
    validate_interchange_key(source_id, "memory_import.source_id", 128)?;
    MemoryId::new(hash_identity("imp", source_key, source_id))
}

fn imported_relation_id(source_key: &str, source_id: &str) -> Result<String> {
    validate_interchange_key(source_key, "memory_import.source_key", MAX_SOURCE_KEY_CHARS)?;
    validate_interchange_key(source_id, "memory_import.relationship.source_id", 128)?;
    Ok(hash_identity("impr", source_key, source_id))
}

fn obsidian_filename(memory_id: &str) -> String {
    format!("memory-{}.md", hash_identity("note", "astra", memory_id))
}

fn parse_obsidian_note(
    markdown: &str,
) -> Result<(MemoryInterchangeRecord, Vec<MemoryInterchangeRelation>)> {
    if markdown.len() > MAX_MEMORY_CONTENT_BYTES + 16 * 1024 {
        bail!("Obsidian note exceeds the maximum supported size");
    }
    let normalized = markdown.replace("\r\n", "\n");
    let rest = normalized
        .strip_prefix("---\n")
        .context("Obsidian note must start with YAML frontmatter")?;
    let (frontmatter, content) = rest
        .split_once("\n---\n")
        .context("Obsidian note frontmatter is not terminated")?;

    let mut fields = BTreeMap::new();
    for line in frontmatter.lines() {
        let (key, value) = line
            .split_once(':')
            .context("invalid Obsidian frontmatter field")?;
        if key.trim().is_empty() || fields.insert(key.trim(), value.trim()).is_some() {
            bail!("Obsidian frontmatter contains an empty or duplicate key");
        }
    }

    let version: u32 = parse_frontmatter(&fields, "astra_memory_version")?;
    if version != MEMORY_INTERCHANGE_FORMAT_VERSION {
        bail!("unsupported Obsidian Astra memory version");
    }

    let record = MemoryInterchangeRecord {
        id: parse_frontmatter(&fields, "id")?,
        kind: parse_frontmatter(&fields, "kind")?,
        title: parse_frontmatter(&fields, "title")?,
        content: content.to_owned(),
        tags: parse_frontmatter(&fields, "tags")?,
        provenance: parse_frontmatter(&fields, "provenance")?,
        confidence: parse_frontmatter(&fields, "confidence")?,
        importance: parse_frontmatter(&fields, "importance")?,
        created_at_ms: parse_frontmatter(&fields, "created_at_ms")?,
        expires_at_ms: parse_frontmatter(&fields, "expires_at_ms")?,
    };
    let relationships = match fields.get("relationships") {
        Some(value) => {
            serde_json::from_str(value).context("invalid Obsidian relationships frontmatter")?
        }
        None => Vec::new(),
    };
    Ok((record, relationships))
}

fn parse_frontmatter<T: DeserializeOwned>(fields: &BTreeMap<&str, &str>, key: &str) -> Result<T> {
    let value = fields
        .get(key)
        .with_context(|| format!("Obsidian frontmatter is missing '{key}'"))?;
    serde_json::from_str(value)
        .with_context(|| format!("invalid Obsidian frontmatter value for '{key}'"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        InMemoryMemoryStore, MemorySourceEventListQuery, MemorySourceGovernanceStore,
        MemorySourceLineageQuery, MemorySourceLineageRecord, MemorySourceLineageStore,
        MemorySourceLineageTarget, MemorySourceListQuery, MemorySourceRecord, MemorySourceTrust,
        MemorySourceTrustEvent, MemoryStore, MemoryWritePolicy, RegisterMemorySourceRequest,
        SetMemorySourceTrustRequest,
    };
    use anyhow::{bail, Result};
    use std::sync::{Arc, Mutex};

    #[derive(Clone)]
    struct FixedTrustSourceStore {
        trust: MemorySourceTrust,
    }

    #[async_trait::async_trait]
    impl MemorySourceGovernanceStore for FixedTrustSourceStore {
        async fn register_memory_source(
            &self,
            _request: RegisterMemorySourceRequest,
        ) -> Result<MemorySourceRecord> {
            bail!("unused test operation")
        }

        async fn get_memory_source(&self, source_key: &str) -> Result<Option<MemorySourceRecord>> {
            Ok(Some(MemorySourceRecord {
                source_key: source_key.to_owned(),
                label: "test source".into(),
                trust: self.trust,
                registered_at_ms: 0,
                updated_at_ms: 0,
                updated_by: "test-operator".into(),
                decision_reason: "fixed test trust state".into(),
                version: 1,
            }))
        }

        async fn list_memory_sources(
            &self,
            _query: MemorySourceListQuery,
        ) -> Result<Vec<MemorySourceRecord>> {
            bail!("unused test operation")
        }

        async fn set_memory_source_trust(
            &self,
            _request: SetMemorySourceTrustRequest,
        ) -> Result<MemorySourceRecord> {
            bail!("unused test operation")
        }

        async fn list_memory_source_events(
            &self,
            _query: MemorySourceEventListQuery,
        ) -> Result<Vec<MemorySourceTrustEvent>> {
            bail!("unused test operation")
        }
    }

    #[derive(Default)]
    struct InMemorySourceLineageStore {
        records: Mutex<Vec<MemorySourceLineageRecord>>,
    }

    #[async_trait::async_trait]
    impl MemorySourceLineageStore for InMemorySourceLineageStore {
        async fn record_memory_source_lineage(
            &self,
            record: MemorySourceLineageRecord,
        ) -> Result<MemorySourceLineageRecord> {
            record.validate()?;
            let mut records = self
                .records
                .lock()
                .map_err(|_| anyhow::anyhow!("lineage test lock poisoned"))?;
            if let Some(existing) = records.iter().find(|existing| {
                existing.source_key == record.source_key
                    && existing.target.object_kind() == record.target.object_kind()
                    && existing.source_fingerprint == record.source_fingerprint
            }) {
                if !existing.same_mapping(&record) {
                    bail!("source item cannot be remapped to another target");
                }
                return Ok(existing.clone());
            }
            if records.iter().any(|existing| {
                existing.source_key == record.source_key
                    && existing.target.object_kind() == record.target.object_kind()
                    && existing.target.id() == record.target.id()
            }) {
                bail!("different source items cannot map to the same target");
            }
            records.push(record.clone());
            Ok(record)
        }

        async fn list_memory_source_lineage(
            &self,
            query: MemorySourceLineageQuery,
        ) -> Result<Vec<MemorySourceLineageRecord>> {
            query.validate()?;
            let records = self
                .records
                .lock()
                .map_err(|_| anyhow::anyhow!("lineage test lock poisoned"))?;
            Ok(records
                .iter()
                .filter(|record| {
                    query
                        .source_key
                        .as_ref()
                        .is_none_or(|source| source == &record.source_key)
                        && query
                            .batch_id
                            .as_ref()
                            .is_none_or(|batch| record.batch_id.as_ref() == Some(batch))
                        && query
                            .target
                            .as_ref()
                            .is_none_or(|target| target == &record.target)
                })
                .take(query.limit as usize)
                .cloned()
                .collect())
        }
    }

    fn test_record(id: &str, content: &str) -> MemoryRecord {
        NewMemory {
            id: MemoryId::new(id).unwrap(),
            namespace: MemoryNamespace::agent("assistant").unwrap(),
            kind: MemoryKind::Fact,
            title: Some("Astra Core".into()),
            content: content.into(),
            tags: vec!["agent".into(), "Astra".into()],
            provenance: MemoryProvenance {
                origin: MemoryOrigin::UserProvided,
                reference: Some("test:source".into()),
            },
            confidence: 95,
            importance: 4,
            created_at_ms: 10,
            expires_at_ms: None,
        }
        .into_record()
        .unwrap()
    }

    fn setup() -> (Arc<InMemoryMemoryStore>, MemoryInteroperabilityEngine) {
        setup_with_trust(Some(MemorySourceTrust::Trusted))
    }

    fn setup_with_trust(
        trust: Option<MemorySourceTrust>,
    ) -> (Arc<InMemoryMemoryStore>, MemoryInteroperabilityEngine) {
        let (store, engine, _) = setup_with_trust_and_lineage(trust);
        (store, engine)
    }

    fn setup_with_trust_and_lineage(
        trust: Option<MemorySourceTrust>,
    ) -> (
        Arc<InMemoryMemoryStore>,
        MemoryInteroperabilityEngine,
        Arc<InMemorySourceLineageStore>,
    ) {
        let store = Arc::new(InMemoryMemoryStore::new());
        let memory = MemoryEngine::new(store.clone());
        let gate = HostMemoryWriteGate::new(
            memory.clone(),
            MemoryWritePolicy {
                allow_agent_private: true,
                allow_shared: false,
                allowed_origins: vec![MemoryOrigin::Imported],
            },
        );
        let mut engine = MemoryInteroperabilityEngine::new(memory, store.clone(), None, gate);
        if let Some(trust) = trust {
            let source_store: Arc<dyn MemorySourceGovernanceStore> =
                Arc::new(FixedTrustSourceStore { trust });
            engine = engine.with_source_governance(MemorySourceGovernanceEngine::new(source_store));
        }
        let lineage_store = Arc::new(InMemorySourceLineageStore::default());
        let lineage_port: Arc<dyn MemorySourceLineageStore> = lineage_store.clone();
        engine = engine.with_source_lineage(lineage_port);
        (store, engine, lineage_store)
    }

    fn setup_without_lineage() -> (Arc<InMemoryMemoryStore>, MemoryInteroperabilityEngine) {
        let store = Arc::new(InMemoryMemoryStore::new());
        let memory = MemoryEngine::new(store.clone());
        let gate = HostMemoryWriteGate::new(
            memory.clone(),
            MemoryWritePolicy {
                allow_agent_private: true,
                allow_shared: false,
                allowed_origins: vec![MemoryOrigin::Imported],
            },
        );
        let source_store: Arc<dyn MemorySourceGovernanceStore> = Arc::new(FixedTrustSourceStore {
            trust: MemorySourceTrust::Trusted,
        });
        let engine = MemoryInteroperabilityEngine::new(memory, store.clone(), None, gate)
            .with_source_governance(MemorySourceGovernanceEngine::new(source_store));
        (store, engine)
    }

    fn test_bundle() -> MemoryInterchangeBundle {
        MemoryInterchangeBundle {
            format_version: MEMORY_INTERCHANGE_FORMAT_VERSION,
            exporter: "test".into(),
            exported_at_ms: 50,
            records: vec![MemoryInterchangeRecord::from(&test_record(
                "source-memory-1",
                "Astra Core has native memory.",
            ))],
            relationships: Vec::new(),
        }
    }

    fn import_target() -> MemoryImportTarget {
        MemoryImportTarget {
            source_key: "obsidian-vault".into(),
            agent_id: "assistant".into(),
            namespace: MemoryNamespace::agent("assistant").unwrap(),
        }
    }

    #[tokio::test]
    async fn export_is_scoped_to_host_selected_agent_and_excludes_shared_by_default() {
        let (store, engine) = setup();
        store
            .create_memory(NewMemory {
                id: MemoryId::new("private-a").unwrap(),
                namespace: MemoryNamespace::agent("assistant").unwrap(),
                kind: MemoryKind::Fact,
                title: Some("Private".into()),
                content: "Private Astra note.".into(),
                tags: vec!["astra".into()],
                provenance: MemoryProvenance {
                    origin: MemoryOrigin::UserProvided,
                    reference: None,
                },
                confidence: 90,
                importance: 3,
                created_at_ms: 1,
                expires_at_ms: None,
            })
            .await
            .unwrap();
        store
            .create_memory(NewMemory {
                id: MemoryId::new("private-b").unwrap(),
                namespace: MemoryNamespace::agent("other-agent").unwrap(),
                kind: MemoryKind::Fact,
                title: Some("Other".into()),
                content: "Other Astra note.".into(),
                tags: vec!["astra".into()],
                provenance: MemoryProvenance {
                    origin: MemoryOrigin::UserProvided,
                    reference: None,
                },
                confidence: 90,
                importance: 3,
                created_at_ms: 1,
                expires_at_ms: None,
            })
            .await
            .unwrap();
        store
            .create_memory(NewMemory {
                id: MemoryId::new("shared").unwrap(),
                namespace: MemoryNamespace::Shared,
                kind: MemoryKind::Fact,
                title: Some("Shared".into()),
                content: "Shared Astra note.".into(),
                tags: vec!["astra".into()],
                provenance: MemoryProvenance {
                    origin: MemoryOrigin::UserProvided,
                    reference: None,
                },
                confidence: 90,
                importance: 3,
                created_at_ms: 1,
                expires_at_ms: None,
            })
            .await
            .unwrap();

        let bundle = engine
            .export_bundle(
                MemoryExportRequest {
                    scope: MemoryExportScope::Agent {
                        agent_id: "assistant".into(),
                        include_shared: false,
                    },
                    as_of_ms: 5,
                    max_records: 10,
                },
                10,
            )
            .await
            .unwrap();

        assert_eq!(bundle.records.len(), 1);
        assert_eq!(bundle.records[0].id, "private-a");
    }

    #[test]
    fn canonical_json_round_trips_and_rejects_future_versions() {
        let bundle = test_bundle();
        let json = bundle.to_json().unwrap();
        let restored = MemoryInterchangeBundle::from_json(&json).unwrap();
        assert_eq!(restored, bundle);

        let future = json.replace("\"format_version\": 1", "\"format_version\": 99");
        assert!(MemoryInterchangeBundle::from_json(&future).is_err());
    }

    #[test]
    fn obsidian_notes_round_trip_quotes_unicode_and_multiline_content() {
        let mut bundle = test_bundle();
        bundle.records[0].title = Some("Astra: \"Core\" — 猫".into());
        bundle.records[0].content = "First line.\n---\nSecond line with: colon.".into();
        bundle.records[0].tags = vec!["rust".into(), "Obsidian".into()];

        let notes = MemoryInteroperabilityEngine::to_obsidian_notes(&bundle).unwrap();
        assert_eq!(notes.len(), 1);
        assert!(notes[0].filename.starts_with("memory-note-"));
        let restored =
            MemoryInteroperabilityEngine::from_obsidian_notes(&notes, bundle.exported_at_ms)
                .unwrap();
        assert_eq!(restored.records, bundle.records);
        assert_eq!(restored.relationships, bundle.relationships);
    }

    #[tokio::test]
    async fn import_plan_rejects_mutation_after_preview() {
        let (_, engine) = setup();
        let bundle = test_bundle();
        let mut plan = engine.plan_import(&bundle, import_target()).await.unwrap();

        plan.items[0]
            .memory
            .as_mut()
            .unwrap()
            .content
            .push_str(" modified");
        assert!(plan.validate().is_err());

        let mut plan = engine.plan_import(&bundle, import_target()).await.unwrap();
        plan.source_key = "different-vault".into();
        assert!(plan.validate().is_err());

        let mut plan = engine.plan_import(&bundle, import_target()).await.unwrap();
        plan.bundle_sha256 = "b".repeat(64);
        assert!(plan.validate().is_err());
    }

    #[tokio::test]
    async fn import_fails_closed_when_source_governance_is_not_configured() {
        let (store, engine) = setup_with_trust(None);
        let plan = engine
            .plan_import(&test_bundle(), import_target())
            .await
            .unwrap();
        let target_id = plan.items[0].target_id.clone();

        assert!(engine.apply_import_plan(plan).await.is_err());
        assert!(store.get_memory(target_id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn import_rejects_untrusted_or_blocked_sources_before_writes() {
        for trust in [MemorySourceTrust::Untrusted, MemorySourceTrust::Blocked] {
            let (store, engine) = setup_with_trust(Some(trust));
            let plan = engine
                .plan_import(&test_bundle(), import_target())
                .await
                .unwrap();
            let target_id = plan.items[0].target_id.clone();

            assert!(engine.apply_import_plan(plan).await.is_err());
            assert!(store.get_memory(target_id).await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn import_fails_closed_when_source_lineage_store_is_not_configured() {
        let (store, engine) = setup_without_lineage();
        let plan = engine
            .plan_import(&test_bundle(), import_target())
            .await
            .unwrap();
        let target_id = plan.items[0].target_id.clone();
        assert!(engine.apply_import_plan(plan).await.is_err());
        assert!(store.get_memory(target_id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn successful_import_persists_a_source_to_memory_lineage_mapping() {
        let (store, engine, lineage_store) =
            setup_with_trust_and_lineage(Some(MemorySourceTrust::Trusted));
        let plan = engine
            .plan_import(&test_bundle(), import_target())
            .await
            .unwrap();
        let expected_target = plan.items[0].target_id.clone();
        engine.apply_import_plan(plan).await.unwrap();

        let lineage = lineage_store
            .list_memory_source_lineage(MemorySourceLineageQuery {
                source_key: Some("obsidian-vault".into()),
                batch_id: None,
                target: Some(MemorySourceLineageTarget::Memory(expected_target.clone())),
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(lineage.len(), 1);
        assert_eq!(lineage[0].outcome, MemorySourceLineageOutcome::Created);
        assert_eq!(lineage[0].batch_id, None);
        assert!(store.get_memory(expected_target).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn import_preview_is_read_only_and_apply_is_idempotent() {
        let (store, engine) = setup();
        let bundle = test_bundle();
        let target = import_target();

        let plan = engine.plan_import(&bundle, target.clone()).await.unwrap();
        assert_eq!(plan.create_count(), 1);
        assert_eq!(plan.conflict_count(), 0);
        assert!(store
            .get_memory(plan.items[0].target_id.clone())
            .await
            .unwrap()
            .is_none());

        let first = engine.apply_import_plan(plan).await.unwrap();
        assert_eq!(first.memories_created, 1);

        let second_plan = engine.plan_import(&bundle, target.clone()).await.unwrap();
        assert_eq!(second_plan.already_present_count(), 1);
        let second = engine.apply_import_plan(second_plan).await.unwrap();
        assert_eq!(second.memories_created, 0);
        assert_eq!(second.memories_already_present, 1);
    }

    #[tokio::test]
    async fn import_maps_all_records_to_host_namespace_and_imported_provenance() {
        let (store, engine) = setup();
        let plan = engine
            .plan_import(&test_bundle(), import_target())
            .await
            .unwrap();
        let id = plan.items[0].target_id.clone();
        engine.apply_import_plan(plan).await.unwrap();

        let imported = store.get_memory(id).await.unwrap().unwrap();
        assert_eq!(
            imported.namespace,
            MemoryNamespace::agent("assistant").unwrap()
        );
        assert_eq!(imported.provenance.origin, MemoryOrigin::Imported);
        assert_eq!(
            imported.provenance.reference.as_deref(),
            Some("astra-import:obsidian-vault:source-memory-1")
        );
    }

    #[tokio::test]
    async fn conflicting_import_aborts_before_any_write() {
        let (store, engine) = setup();
        let bundle = test_bundle();
        let target = import_target();
        let target_id = imported_memory_id(&target.source_key, "source-memory-1").unwrap();

        store
            .create_memory(NewMemory {
                id: target_id.clone(),
                namespace: target.namespace.clone(),
                kind: MemoryKind::Fact,
                title: Some("Different content".into()),
                content: "Different content.".into(),
                tags: vec!["different".into()],
                provenance: MemoryProvenance {
                    origin: MemoryOrigin::Imported,
                    reference: Some("astra-import:obsidian-vault:source-memory-1".into()),
                },
                confidence: 95,
                importance: 4,
                created_at_ms: 10,
                expires_at_ms: None,
            })
            .await
            .unwrap();

        let plan = engine.plan_import(&bundle, target).await.unwrap();
        assert_eq!(plan.conflict_count(), 1);
        assert!(engine.apply_import_plan(plan).await.is_err());
        assert_eq!(
            store.get_memory(target_id).await.unwrap().unwrap().content,
            "Different content."
        );
    }

    #[test]
    fn imported_ids_are_stable_and_do_not_expose_external_path_names() {
        let one = imported_memory_id("obsidian-vault", "folder/note.md").unwrap();
        let two = imported_memory_id("obsidian-vault", "folder/note.md").unwrap();
        assert_eq!(one, two);
        assert!(one.as_str().starts_with("imp-"));
        assert!(!one.as_str().contains('/'));
        assert_ne!(
            imported_memory_id("another-vault", "folder/note.md").unwrap(),
            one
        );
    }

    #[test]
    fn rejects_relationships_outside_bundle_and_silent_supersession() {
        let mut bundle = test_bundle();
        bundle.relationships.push(MemoryInterchangeRelation {
            id: "relation-1".into(),
            source_id: "source-memory-1".into(),
            target_id: "not-in-bundle".into(),
            kind: "related_to".into(),
            created_at_ms: 50,
        });
        assert!(bundle.validate().is_err());

        bundle.relationships[0].target_id = "source-memory-1".into();
        assert!(bundle.validate().is_err());
    }
}
