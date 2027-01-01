//! Explicit lifecycle governance for memories imported from external sources.
//!
//! Retention and blocked-source reviews produce immutable snapshots. They never
//! mutate active memories on their own. A reviewer must explicitly choose
//! Retain or Archive for each item; the SQLite adapter applies an Archive and
//! persists its decision in one transaction.

use crate::{
    MemoryEngine, MemoryId, MemoryOrigin, MemorySourceGovernanceEngine, MemorySourceLineageEngine,
    MemorySourceLineageQuery, MemorySourceLineageTarget, MemorySourceTrust, MemoryStatus,
};
use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{fmt, sync::Arc};

pub const MAX_MEMORY_SOURCE_LIFECYCLE_ITEMS: u32 = 100;
pub const MAX_MEMORY_SOURCE_LIFECYCLE_CASES: u32 = 100;
const MAX_POLICY_RETENTION_MS: i64 = 10 * 365 * 24 * 60 * 60 * 1_000;
const MAX_ACTOR_CHARS: usize = 128;
const MAX_REASON_CHARS: usize = 1_000;

/// Versioned source policy. Retention age is measured from the first durable
/// source-lineage timestamp, never from a later retry/import replay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemorySourceRetentionPolicy {
    pub source_key: String,
    pub retention_ms: Option<i64>,
    pub review_on_block: bool,
    pub updated_at_ms: i64,
    pub updated_by: String,
    pub reason: String,
    pub version: u64,
}

impl MemorySourceRetentionPolicy {
    pub fn validate(&self) -> Result<()> {
        validate_source_key(&self.source_key)?;
        validate_retention(self.retention_ms)?;
        validate_timestamp(self.updated_at_ms, "retention_policy.updated_at_ms")?;
        validate_text(
            &self.updated_by,
            "retention_policy.updated_by",
            MAX_ACTOR_CHARS,
        )?;
        validate_text(&self.reason, "retention_policy.reason", MAX_REASON_CHARS)?;
        if self.version == 0 {
            bail!("retention_policy.version must be greater than zero");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetMemorySourceRetentionPolicyRequest {
    pub source_key: String,
    /// None disables age-based review; it does not change memory expiry fields.
    pub retention_ms: Option<i64>,
    pub review_on_block: bool,
    pub expected_version: Option<u64>,
    pub actor_id: String,
    pub reason: String,
    pub updated_at_ms: i64,
}

impl SetMemorySourceRetentionPolicyRequest {
    pub fn validate(&self) -> Result<()> {
        validate_source_key(&self.source_key)?;
        validate_retention(self.retention_ms)?;
        if self.expected_version == Some(0) {
            bail!("retention_policy.expected_version must be greater than zero");
        }
        validate_text(&self.actor_id, "retention_policy.actor_id", MAX_ACTOR_CHARS)?;
        validate_text(&self.reason, "retention_policy.reason", MAX_REASON_CHARS)?;
        validate_timestamp(self.updated_at_ms, "retention_policy.updated_at_ms")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemorySourceRetentionPolicyEvent {
    pub source_key: String,
    pub version: u64,
    pub retention_ms: Option<i64>,
    pub review_on_block: bool,
    pub actor_id: String,
    pub reason: String,
    pub changed_at_ms: i64,
}

impl MemorySourceRetentionPolicyEvent {
    pub fn validate(&self) -> Result<()> {
        validate_source_key(&self.source_key)?;
        validate_retention(self.retention_ms)?;
        if self.version == 0 {
            bail!("retention_policy_event.version must be greater than zero");
        }
        validate_text(
            &self.actor_id,
            "retention_policy_event.actor_id",
            MAX_ACTOR_CHARS,
        )?;
        validate_text(
            &self.reason,
            "retention_policy_event.reason",
            MAX_REASON_CHARS,
        )?;
        validate_timestamp(self.changed_at_ms, "retention_policy_event.changed_at_ms")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MemoryLifecycleCaseId(String);

impl MemoryLifecycleCaseId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        if value.len() != 68
            || !value.starts_with("lcs-")
            || !value[4..]
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            bail!("memory_lifecycle.case_id is invalid");
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for MemoryLifecycleCaseId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryLifecycleTrigger {
    SourceBlocked,
    RetentionDue,
}

impl MemoryLifecycleTrigger {
    pub fn as_db_str(self) -> &'static str {
        match self {
            Self::SourceBlocked => "source_blocked",
            Self::RetentionDue => "retention_due",
        }
    }

    pub fn from_db_str(value: &str) -> Result<Self> {
        match value {
            "source_blocked" => Ok(Self::SourceBlocked),
            "retention_due" => Ok(Self::RetentionDue),
            _ => bail!("unsupported memory lifecycle trigger"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryLifecycleDecisionKind {
    Retain,
    Archive,
}

impl MemoryLifecycleDecisionKind {
    pub fn as_db_str(self) -> &'static str {
        match self {
            Self::Retain => "retain",
            Self::Archive => "archive",
        }
    }

    pub fn from_db_str(value: &str) -> Result<Self> {
        match value {
            "retain" => Ok(Self::Retain),
            "archive" => Ok(Self::Archive),
            _ => bail!("unsupported memory lifecycle decision"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryLifecycleCaseManifest {
    pub id: MemoryLifecycleCaseId,
    pub source_key: String,
    pub trigger: MemoryLifecycleTrigger,
    pub source_trust: MemorySourceTrust,
    pub source_trust_version: u64,
    pub policy_version: u64,
    pub created_at_ms: i64,
}

impl MemoryLifecycleCaseManifest {
    pub fn validate(&self) -> Result<()> {
        MemoryLifecycleCaseId::new(self.id.as_str())?;
        validate_source_key(&self.source_key)?;
        if self.source_trust_version == 0 || self.policy_version == 0 {
            bail!("memory_lifecycle case versions must be greater than zero");
        }
        validate_timestamp(self.created_at_ms, "memory_lifecycle.created_at_ms")?;
        if self.trigger == MemoryLifecycleTrigger::SourceBlocked
            && self.source_trust != MemorySourceTrust::Blocked
        {
            bail!("source-blocked lifecycle case requires a Blocked source snapshot");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryLifecycleCaseItem {
    pub source_fingerprint: String,
    pub memory_id: MemoryId,
    pub expected_memory_version: u64,
    pub source_recorded_at_ms: i64,
    pub decision: Option<MemoryLifecycleDecision>,
}

impl MemoryLifecycleCaseItem {
    pub fn validate(&self, case_id: &MemoryLifecycleCaseId) -> Result<()> {
        validate_memory_fingerprint(&self.source_fingerprint)?;
        MemoryId::new(self.memory_id.as_str())?;
        if self.expected_memory_version == 0 {
            bail!("memory_lifecycle.expected_memory_version must be greater than zero");
        }
        validate_timestamp(
            self.source_recorded_at_ms,
            "memory_lifecycle.source_recorded_at_ms",
        )?;
        if let Some(decision) = &self.decision {
            decision.validate()?;
            if decision.case_id != *case_id
                || decision.source_fingerprint != self.source_fingerprint
                || decision.target_memory_id != self.memory_id
            {
                bail!("memory lifecycle decision identity does not match its case item");
            }
            if decision.decision == MemoryLifecycleDecisionKind::Archive
                && Some(decision.resulting_memory_version)
                    != self.expected_memory_version.checked_add(1)
            {
                bail!("archived memory lifecycle item has an unexpected resulting version");
            }
            if decision.decision == MemoryLifecycleDecisionKind::Retain
                && decision.resulting_memory_version != self.expected_memory_version
            {
                bail!("retained memory lifecycle item must preserve its memory version");
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryLifecycleCase {
    pub manifest: MemoryLifecycleCaseManifest,
    pub items: Vec<MemoryLifecycleCaseItem>,
}

impl MemoryLifecycleCase {
    pub fn validate(&self) -> Result<()> {
        self.manifest.validate()?;
        if self.items.len() > MAX_MEMORY_SOURCE_LIFECYCLE_ITEMS as usize {
            bail!("memory lifecycle case exceeds the item limit");
        }
        let mut fingerprints = std::collections::BTreeSet::new();
        let mut memory_ids = std::collections::BTreeSet::new();
        for item in &self.items {
            item.validate(&self.manifest.id)?;
            if !fingerprints.insert(item.source_fingerprint.clone())
                || !memory_ids.insert(item.memory_id.clone())
            {
                bail!("memory lifecycle case contains duplicate items");
            }
        }
        Ok(())
    }

    pub fn pending_count(&self) -> usize {
        self.items
            .iter()
            .filter(|item| item.decision.is_none())
            .count()
    }

    pub fn resolved_count(&self) -> usize {
        self.items.len().saturating_sub(self.pending_count())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryLifecycleDecisionRequest {
    pub case_id: MemoryLifecycleCaseId,
    pub source_fingerprint: String,
    pub expected_memory_version: u64,
    pub decision: MemoryLifecycleDecisionKind,
    pub actor_id: String,
    pub reason: String,
    pub decided_at_ms: i64,
}

impl MemoryLifecycleDecisionRequest {
    pub fn validate(&self) -> Result<()> {
        MemoryLifecycleCaseId::new(self.case_id.as_str())?;
        validate_memory_fingerprint(&self.source_fingerprint)?;
        if self.expected_memory_version == 0 {
            bail!("memory_lifecycle.expected_memory_version must be greater than zero");
        }
        validate_text(&self.actor_id, "memory_lifecycle.actor_id", MAX_ACTOR_CHARS)?;
        validate_text(&self.reason, "memory_lifecycle.reason", MAX_REASON_CHARS)?;
        validate_timestamp(self.decided_at_ms, "memory_lifecycle.decided_at_ms")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryLifecycleDecision {
    pub case_id: MemoryLifecycleCaseId,
    pub source_fingerprint: String,
    pub target_memory_id: MemoryId,
    pub decision: MemoryLifecycleDecisionKind,
    pub actor_id: String,
    pub reason: String,
    pub decided_at_ms: i64,
    pub resulting_memory_version: u64,
}

impl MemoryLifecycleDecision {
    pub fn validate(&self) -> Result<()> {
        MemoryLifecycleCaseId::new(self.case_id.as_str())?;
        validate_memory_fingerprint(&self.source_fingerprint)?;
        MemoryId::new(self.target_memory_id.as_str())?;
        validate_text(&self.actor_id, "memory_lifecycle.actor_id", MAX_ACTOR_CHARS)?;
        validate_text(&self.reason, "memory_lifecycle.reason", MAX_REASON_CHARS)?;
        validate_timestamp(self.decided_at_ms, "memory_lifecycle.decided_at_ms")?;
        if self.resulting_memory_version == 0 {
            bail!("memory_lifecycle.resulting_memory_version must be greater than zero");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryLifecycleCaseListQuery {
    pub source_key: String,
    pub limit: u32,
}

impl MemoryLifecycleCaseListQuery {
    pub fn validate(&self) -> Result<()> {
        validate_source_key(&self.source_key)?;
        if !(1..=MAX_MEMORY_SOURCE_LIFECYCLE_CASES).contains(&self.limit) {
            bail!(
                "memory_lifecycle.limit must be between 1 and {MAX_MEMORY_SOURCE_LIFECYCLE_CASES}"
            );
        }
        Ok(())
    }
}

#[async_trait]
pub trait MemorySourceLifecycleStore: Send + Sync {
    async fn set_source_retention_policy(
        &self,
        request: SetMemorySourceRetentionPolicyRequest,
    ) -> Result<MemorySourceRetentionPolicy>;

    async fn get_source_retention_policy(
        &self,
        source_key: &str,
    ) -> Result<Option<MemorySourceRetentionPolicy>>;

    async fn list_source_retention_events(
        &self,
        source_key: &str,
        limit: u32,
    ) -> Result<Vec<MemorySourceRetentionPolicyEvent>>;

    async fn create_memory_lifecycle_case(
        &self,
        manifest: MemoryLifecycleCaseManifest,
        items: Vec<MemoryLifecycleCaseItem>,
    ) -> Result<MemoryLifecycleCase>;

    async fn get_memory_lifecycle_case(
        &self,
        id: MemoryLifecycleCaseId,
    ) -> Result<Option<MemoryLifecycleCase>>;

    async fn list_memory_lifecycle_cases(
        &self,
        query: MemoryLifecycleCaseListQuery,
    ) -> Result<Vec<MemoryLifecycleCase>>;

    /// Implementations must archive the memory and append its decision in one
    /// transaction. Retain decisions append a receipt without mutating memory.
    async fn decide_memory_lifecycle_item(
        &self,
        request: MemoryLifecycleDecisionRequest,
    ) -> Result<MemoryLifecycleDecision>;
}

#[derive(Clone)]
pub struct MemorySourceLifecycleEngine {
    store: Arc<dyn MemorySourceLifecycleStore>,
    governance: MemorySourceGovernanceEngine,
    lineage: MemorySourceLineageEngine,
    memory: MemoryEngine,
}

impl MemorySourceLifecycleEngine {
    pub fn new(
        store: Arc<dyn MemorySourceLifecycleStore>,
        governance: MemorySourceGovernanceEngine,
        lineage: MemorySourceLineageEngine,
        memory: MemoryEngine,
    ) -> Self {
        Self {
            store,
            governance,
            lineage,
            memory,
        }
    }

    pub async fn set_policy(
        &self,
        request: SetMemorySourceRetentionPolicyRequest,
    ) -> Result<MemorySourceRetentionPolicy> {
        request.validate()?;
        self.governance
            .get(&request.source_key)
            .await?
            .with_context(|| format!("memory source '{}' is not registered", request.source_key))?;
        let policy = self.store.set_source_retention_policy(request).await?;
        policy.validate()?;
        Ok(policy)
    }

    pub async fn get_policy(
        &self,
        source_key: &str,
    ) -> Result<Option<MemorySourceRetentionPolicy>> {
        validate_source_key(source_key)?;
        let policy = self.store.get_source_retention_policy(source_key).await?;
        if let Some(policy) = &policy {
            policy.validate()?;
        }
        Ok(policy)
    }

    pub async fn policy_events(
        &self,
        source_key: &str,
        limit: u32,
    ) -> Result<Vec<MemorySourceRetentionPolicyEvent>> {
        validate_source_key(source_key)?;
        if !(1..=MAX_MEMORY_SOURCE_LIFECYCLE_CASES).contains(&limit) {
            bail!("memory_lifecycle.event_limit is invalid");
        }
        let events = self
            .store
            .list_source_retention_events(source_key, limit)
            .await?;
        if events.len() > limit as usize {
            bail!("retention policy store exceeded the requested event limit");
        }
        for event in &events {
            event.validate()?;
            if event.source_key != source_key {
                bail!("retention policy store returned an event for another source");
            }
        }
        Ok(events)
    }

    /// Create a read-only review snapshot for a Blocked source or for imported
    /// memories whose first lineage timestamp has passed the configured age.
    pub async fn open_review(
        &self,
        source_key: &str,
        trigger: MemoryLifecycleTrigger,
        created_at_ms: i64,
    ) -> Result<MemoryLifecycleCase> {
        self.open_review_internal(
            source_key,
            trigger,
            created_at_ms,
            &std::collections::BTreeSet::new(),
            false,
        )
        .await?
        .context("manual lifecycle review did not produce a case")
    }

    /// Open a case containing only source items not already covered by a
    /// previous lifecycle case. Empty sets are skipped for recurring automation.
    pub async fn open_review_excluding(
        &self,
        source_key: &str,
        trigger: MemoryLifecycleTrigger,
        created_at_ms: i64,
        excluded_fingerprints: &std::collections::BTreeSet<String>,
    ) -> Result<Option<MemoryLifecycleCase>> {
        self.open_review_internal(
            source_key,
            trigger,
            created_at_ms,
            excluded_fingerprints,
            true,
        )
        .await
    }

    async fn open_review_internal(
        &self,
        source_key: &str,
        trigger: MemoryLifecycleTrigger,
        created_at_ms: i64,
        excluded_fingerprints: &std::collections::BTreeSet<String>,
        skip_empty: bool,
    ) -> Result<Option<MemoryLifecycleCase>> {
        validate_source_key(source_key)?;
        validate_timestamp(created_at_ms, "memory_lifecycle.created_at_ms")?;
        let source = self
            .governance
            .get(source_key)
            .await?
            .with_context(|| format!("memory source '{}' is not registered", source_key))?;
        let policy = self
            .get_policy(source_key)
            .await?
            .context("source retention policy must be configured before lifecycle review")?;

        match trigger {
            MemoryLifecycleTrigger::SourceBlocked => {
                if source.trust != MemorySourceTrust::Blocked {
                    bail!("source-blocked review requires the source to be Blocked");
                }
                if !policy.review_on_block {
                    bail!("source retention policy disables review on source block");
                }
            }
            MemoryLifecycleTrigger::RetentionDue => {
                if source.trust == MemorySourceTrust::Blocked {
                    bail!("use a source-blocked review for a Blocked source");
                }
                if policy.retention_ms.is_none() {
                    bail!("age-based retention is disabled for this source");
                }
            }
        }

        let lineage = self
            .lineage
            .list(MemorySourceLineageQuery {
                source_key: Some(source_key.to_owned()),
                batch_id: None,
                target: None,
                limit: MAX_MEMORY_SOURCE_LIFECYCLE_ITEMS,
            })
            .await?;
        if lineage.len() == MAX_MEMORY_SOURCE_LIFECYCLE_ITEMS as usize {
            bail!(
                "source lineage reached the per-case limit; a complete lifecycle snapshot cannot be guaranteed"
            );
        }
        let mut items = Vec::new();
        for entry in lineage {
            if excluded_fingerprints.contains(&entry.source_fingerprint) {
                continue;
            }
            let MemorySourceLineageTarget::Memory(memory_id) = entry.target else {
                continue;
            };
            if trigger == MemoryLifecycleTrigger::RetentionDue {
                let retention_ms = policy
                    .retention_ms
                    .context("retention period disappeared")?;
                let due_at = entry
                    .recorded_at_ms
                    .checked_add(retention_ms)
                    .context("source retention timestamp overflow")?;
                if due_at > created_at_ms {
                    continue;
                }
            }
            let Some(memory) = self.memory.get(memory_id.clone()).await? else {
                continue;
            };
            if memory.status != MemoryStatus::Active
                || memory.provenance.origin != MemoryOrigin::Imported
                || !memory
                    .provenance
                    .reference
                    .as_deref()
                    .is_some_and(|reference| {
                        reference.starts_with(&format!("astra-import:{source_key}:"))
                    })
            {
                continue;
            }
            items.push(MemoryLifecycleCaseItem {
                source_fingerprint: entry.source_fingerprint,
                memory_id,
                expected_memory_version: memory.version,
                source_recorded_at_ms: entry.recorded_at_ms,
                decision: None,
            });
        }
        items.sort_by(|left, right| left.memory_id.cmp(&right.memory_id));
        if items.len() > MAX_MEMORY_SOURCE_LIFECYCLE_ITEMS as usize {
            bail!("source lifecycle review exceeds the bounded item limit");
        }

        if skip_empty && items.is_empty() {
            return Ok(None);
        }

        let manifest = MemoryLifecycleCaseManifest {
            id: derive_case_id(
                source_key,
                trigger,
                source.version,
                policy.version,
                created_at_ms,
            )?,
            source_key: source_key.to_owned(),
            trigger,
            source_trust: source.trust,
            source_trust_version: source.version,
            policy_version: policy.version,
            created_at_ms,
        };
        let case = self
            .store
            .create_memory_lifecycle_case(manifest, items)
            .await?;
        case.validate()?;
        Ok(Some(case))
    }

    pub async fn get_case(&self, id: MemoryLifecycleCaseId) -> Result<Option<MemoryLifecycleCase>> {
        let case = self.store.get_memory_lifecycle_case(id).await?;
        if let Some(case) = &case {
            case.validate()?;
        }
        Ok(case)
    }

    pub async fn list_cases(
        &self,
        query: MemoryLifecycleCaseListQuery,
    ) -> Result<Vec<MemoryLifecycleCase>> {
        query.validate()?;
        let cases = self
            .store
            .list_memory_lifecycle_cases(query.clone())
            .await?;
        if cases.len() > query.limit as usize {
            bail!("memory lifecycle store exceeded the requested case limit");
        }
        for case in &cases {
            case.validate()?;
            if case.manifest.source_key != query.source_key {
                bail!("memory lifecycle store returned a case for another source");
            }
        }
        Ok(cases)
    }

    pub async fn decide(
        &self,
        request: MemoryLifecycleDecisionRequest,
    ) -> Result<MemoryLifecycleDecision> {
        request.validate()?;
        let case = self
            .get_case(request.case_id.clone())
            .await?
            .context("memory lifecycle case does not exist")?;
        let item = case
            .items
            .iter()
            .find(|item| item.source_fingerprint == request.source_fingerprint)
            .context("memory lifecycle case item does not exist")?;
        if item.decision.is_some() {
            bail!("memory lifecycle case item has already been decided");
        }
        if item.expected_memory_version != request.expected_memory_version {
            bail!("memory lifecycle decision does not match the reviewed memory version");
        }
        let decision = self.store.decide_memory_lifecycle_item(request).await?;
        decision.validate()?;
        Ok(decision)
    }
}

fn derive_case_id(
    source_key: &str,
    trigger: MemoryLifecycleTrigger,
    source_version: u64,
    policy_version: u64,
    created_at_ms: i64,
) -> Result<MemoryLifecycleCaseId> {
    let identity = serde_json::to_vec(&(
        "astra-memory-lifecycle-case-v1",
        source_key,
        trigger,
        source_version,
        policy_version,
        created_at_ms,
    ))?;
    let digest = Sha256::digest(identity);
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        write!(&mut hex, "{byte:02x}")?;
    }
    MemoryLifecycleCaseId::new(format!("lcs-{hex}"))
}

fn validate_memory_fingerprint(value: &str) -> Result<()> {
    if value.len() != 69
        || !value.starts_with("srcm-")
        || !value[5..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        bail!("memory_lifecycle.source_fingerprint is invalid");
    }
    Ok(())
}

fn validate_source_key(value: &str) -> Result<()> {
    if value.trim().is_empty()
        || value != value.trim()
        || value.chars().count() > 96
        || value.chars().any(char::is_control)
        || value
            .chars()
            .any(|character| matches!(character, '/' | '\\' | ':'))
    {
        bail!("memory_lifecycle.source_key must be a logical source key");
    }
    Ok(())
}

fn validate_retention(value: Option<i64>) -> Result<()> {
    if value.is_some_and(|duration| !(1_000..=MAX_POLICY_RETENTION_MS).contains(&duration)) {
        bail!("memory_source_retention.retention_ms must be between 1000 and 315360000000");
    }
    Ok(())
}

fn validate_timestamp(value: i64, field: &str) -> Result<()> {
    if value < 0 {
        bail!("{field} must not be negative");
    }
    Ok(())
}

fn validate_text(value: &str, field: &str, max_chars: usize) -> Result<()> {
    if value.trim().is_empty()
        || value != value.trim()
        || value.chars().count() > max_chars
        || value.chars().any(char::is_control)
    {
        bail!("{field} is invalid");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn case_manifest() -> MemoryLifecycleCaseManifest {
        MemoryLifecycleCaseManifest {
            id: MemoryLifecycleCaseId::new(format!("lcs-{}", "a".repeat(64))).unwrap(),
            source_key: "obsidian-primary".into(),
            trigger: MemoryLifecycleTrigger::SourceBlocked,
            source_trust: MemorySourceTrust::Blocked,
            source_trust_version: 2,
            policy_version: 1,
            created_at_ms: 10_000,
        }
    }

    #[test]
    fn retention_policy_validates_optional_age_and_version() {
        let policy = MemorySourceRetentionPolicy {
            source_key: "obsidian-primary".into(),
            retention_ms: Some(30 * 24 * 60 * 60 * 1_000),
            review_on_block: true,
            updated_at_ms: 1_000,
            updated_by: "operator".into(),
            reason: "initial retention policy".into(),
            version: 1,
        };
        assert!(policy.validate().is_ok());
        assert!(MemorySourceRetentionPolicy {
            retention_ms: Some(-1),
            ..policy.clone()
        }
        .validate()
        .is_err());
        assert!(MemorySourceRetentionPolicy {
            version: 0,
            ..policy
        }
        .validate()
        .is_err());
    }

    #[test]
    fn source_blocked_case_requires_blocked_trust_snapshot() {
        let manifest = case_manifest();
        assert!(manifest.validate().is_ok());
        assert!(MemoryLifecycleCaseManifest {
            source_trust: MemorySourceTrust::Trusted,
            ..manifest
        }
        .validate()
        .is_err());
    }

    #[test]
    fn lifecycle_case_requires_unique_memory_fingerprints_and_targets() {
        let manifest = case_manifest();
        let first = MemoryLifecycleCaseItem {
            source_fingerprint: format!("srcm-{}", "b".repeat(64)),
            memory_id: MemoryId::new("memory-1").unwrap(),
            expected_memory_version: 1,
            source_recorded_at_ms: 100,
            decision: None,
        };
        let case = MemoryLifecycleCase {
            manifest,
            items: vec![first.clone(), first],
        };
        assert!(case.validate().is_err());
    }

    #[test]
    fn archived_and_retained_decisions_have_different_version_rules() {
        let manifest = case_manifest();
        let id = MemoryId::new("memory-1").unwrap();
        let archived = MemoryLifecycleDecision {
            case_id: manifest.id.clone(),
            source_fingerprint: format!("srcm-{}", "b".repeat(64)),
            target_memory_id: id.clone(),
            decision: MemoryLifecycleDecisionKind::Archive,
            actor_id: "operator".into(),
            reason: "source no longer trusted".into(),
            decided_at_ms: 20_000,
            resulting_memory_version: 2,
        };
        let item = MemoryLifecycleCaseItem {
            source_fingerprint: archived.source_fingerprint.clone(),
            memory_id: id,
            expected_memory_version: 1,
            source_recorded_at_ms: 100,
            decision: Some(archived),
        };
        assert!(item.validate(&manifest.id).is_ok());
        let mut stale_item = item.clone();
        stale_item
            .decision
            .as_mut()
            .unwrap()
            .resulting_memory_version = 1;
        assert!(stale_item.validate(&manifest.id).is_err());
    }

    #[test]
    fn case_id_is_stable_for_an_exact_retry_but_changes_for_a_new_snapshot() {
        let first = derive_case_id(
            "obsidian-primary",
            MemoryLifecycleTrigger::SourceBlocked,
            2,
            1,
            10_000,
        )
        .unwrap();
        let retry = derive_case_id(
            "obsidian-primary",
            MemoryLifecycleTrigger::SourceBlocked,
            2,
            1,
            10_000,
        )
        .unwrap();
        let next = derive_case_id(
            "obsidian-primary",
            MemoryLifecycleTrigger::SourceBlocked,
            2,
            1,
            10_001,
        )
        .unwrap();
        assert_eq!(first, retry);
        assert_ne!(first, next);
    }
}
