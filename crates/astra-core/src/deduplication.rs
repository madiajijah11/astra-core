//! Safe duplicate detection and reviewable memory consolidation plans.
//!
//! This module is analysis-only: it never edits, archives, or deletes memory.
//! Callers supply bounded lexical candidates and optional semantic matches
//! retrieved from the existing MemoryStore and MemoryVectorStore contracts.

use crate::{
    memory_content_sha256, memory_query_terms, MemoryId, MemoryKind, MemoryNamespace,
    MemoryProvenance, MemoryRecord, MemoryStatus, MemoryVectorSearchResult, NewMemory,
    MAX_MEMORY_SEARCH_RESULTS,
};
use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_DEDUPLICATION_CANDIDATES: usize = MAX_MEMORY_SEARCH_RESULTS as usize;
pub const MAX_DEDUPLICATION_RESULTS: u32 = 50;
pub const MIN_CONSOLIDATION_SOURCES: usize = 2;
pub const MAX_CONSOLIDATION_SOURCES: usize = 10;

/// Thresholds for duplicate detection. Semantic scores are supplied by the
/// caller from a compatible EmbeddingModel vector space.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryDeduplicationPolicy {
    pub min_content_similarity: f32,
    pub min_semantic_similarity: f32,
    pub max_results: u32,
    pub require_same_kind: bool,
}

impl Default for MemoryDeduplicationPolicy {
    fn default() -> Self {
        Self {
            min_content_similarity: 0.82,
            min_semantic_similarity: 0.92,
            max_results: 20,
            require_same_kind: true,
        }
    }
}

impl MemoryDeduplicationPolicy {
    pub fn validate(&self) -> Result<()> {
        if !self.min_content_similarity.is_finite()
            || !(0.0..=1.0).contains(&self.min_content_similarity)
        {
            bail!("memory_deduplication.min_content_similarity must be between 0 and 1");
        }
        if !self.min_semantic_similarity.is_finite()
            || !(0.0..=1.0).contains(&self.min_semantic_similarity)
        {
            bail!("memory_deduplication.min_semantic_similarity must be between 0 and 1");
        }
        if !(1..=MAX_DEDUPLICATION_RESULTS).contains(&self.max_results) {
            bail!(
                "memory_deduplication.max_results must be between 1 and {MAX_DEDUPLICATION_RESULTS}"
            );
        }
        Ok(())
    }
}

/// Why a record was considered a possible duplicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryDuplicateReason {
    ExactContent,
    LexicalNearDuplicate,
    SemanticNearDuplicate,
}

/// One inspectable duplicate candidate. The complete source record is retained
/// so callers can display its original provenance and compare versions.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryDuplicateMatch {
    pub memory: MemoryRecord,
    pub content_similarity: f32,
    pub title_similarity: f32,
    pub tag_similarity: f32,
    pub semantic_similarity: Option<f32>,
    pub reasons: Vec<MemoryDuplicateReason>,
}

impl MemoryDuplicateMatch {
    pub fn validate(&self) -> Result<()> {
        self.memory.validate()?;
        for (field, score) in [
            ("content_similarity", self.content_similarity),
            ("title_similarity", self.title_similarity),
            ("tag_similarity", self.tag_similarity),
        ] {
            if !score.is_finite() || !(0.0..=1.0).contains(&score) {
                bail!("memory_duplicate.{field} must be finite and between 0 and 1");
            }
        }
        if self
            .semantic_similarity
            .is_some_and(|score| !score.is_finite() || !(-1.0..=1.0).contains(&score))
        {
            bail!("memory_duplicate.semantic_similarity must be between -1 and 1");
        }
        if self.reasons.is_empty() {
            bail!("memory_duplicate.reasons must not be empty");
        }
        Ok(())
    }
}

/// Bounded, non-mutating duplicate analysis request.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryDeduplicationRequest {
    pub proposed_memory: NewMemory,
    /// Candidate pool from lexical retrieval or a caller-selected source.
    pub candidates: Vec<MemoryRecord>,
    /// Optional semantic candidates from the same explicitly declared model space.
    pub semantic_matches: Vec<MemoryVectorSearchResult>,
    pub as_of_ms: i64,
    pub policy: MemoryDeduplicationPolicy,
}

impl MemoryDeduplicationRequest {
    pub fn validate(&self) -> Result<()> {
        self.proposed_memory.validate()?;
        self.policy.validate()?;
        if self.as_of_ms < 0 {
            bail!("memory_deduplication.as_of_ms must not be negative");
        }
        if self.proposed_memory.created_at_ms > self.as_of_ms {
            bail!("proposed memory creation time cannot follow deduplication time");
        }
        if self
            .proposed_memory
            .expires_at_ms
            .is_some_and(|expires_at_ms| expires_at_ms <= self.as_of_ms)
        {
            bail!("an already-expired proposal cannot be deduplicated");
        }
        if self.candidates.len() > MAX_DEDUPLICATION_CANDIDATES {
            bail!("memory_deduplication.candidates must not exceed {MAX_DEDUPLICATION_CANDIDATES}");
        }
        if self.semantic_matches.len() > MAX_DEDUPLICATION_CANDIDATES {
            bail!(
                "memory_deduplication.semantic_matches must not exceed {MAX_DEDUPLICATION_CANDIDATES}"
            );
        }
        Ok(())
    }
}

/// Read-only report for one proposed memory.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryDeduplicationReport {
    pub proposed_memory: NewMemory,
    pub matches: Vec<MemoryDuplicateMatch>,
    pub as_of_ms: i64,
}

impl MemoryDeduplicationReport {
    pub fn validate(&self) -> Result<()> {
        self.proposed_memory.validate()?;
        if self.as_of_ms < 0 {
            bail!("memory_deduplication.as_of_ms must not be negative");
        }
        if self.matches.len() > MAX_DEDUPLICATION_RESULTS as usize {
            bail!("memory_deduplication report exceeds the result limit");
        }
        let mut ids = BTreeSet::new();
        for matched in &self.matches {
            matched.validate()?;
            if matched.memory.id == self.proposed_memory.id {
                bail!("deduplication report cannot include the proposed memory itself");
            }
            if matched.memory.namespace != self.proposed_memory.namespace {
                bail!("deduplication report cannot cross memory namespace boundaries");
            }
            if !ids.insert(matched.memory.id.clone()) {
                bail!("deduplication report contains duplicate memory IDs");
            }
        }
        Ok(())
    }

    /// Build a snapshot plan from explicitly selected matches. At least two
    /// source memories are required; source records are not modified.
    pub fn build_consolidation_plan(
        &self,
        selected_source_ids: &[MemoryId],
        generated_at_ms: i64,
    ) -> Result<MemoryConsolidationPlan> {
        self.validate()?;
        if selected_source_ids.len() < MIN_CONSOLIDATION_SOURCES
            || selected_source_ids.len() > MAX_CONSOLIDATION_SOURCES
        {
            bail!(
                "consolidation requires {MIN_CONSOLIDATION_SOURCES} to {MAX_CONSOLIDATION_SOURCES} source memories"
            );
        }
        if generated_at_ms < self.as_of_ms || generated_at_ms < self.proposed_memory.created_at_ms {
            bail!("consolidation.generated_at_ms must not precede analysis or proposal time");
        }

        let selected: BTreeSet<_> = selected_source_ids.iter().cloned().collect();
        if selected.len() != selected_source_ids.len() {
            bail!("consolidation source IDs must be unique");
        }

        let mut sources = Vec::with_capacity(selected.len());
        let mut evidence = Vec::with_capacity(selected.len());
        for source_id in &selected {
            let matched = self
                .matches
                .iter()
                .find(|matched| &matched.memory.id == source_id)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "memory '{}' is not a duplicate match in this report",
                        source_id
                    )
                })?;
            sources.push(MemoryConsolidationSourceSnapshot::from_match(matched)?);
            evidence.push(matched.clone());
        }

        let plan = MemoryConsolidationPlan {
            proposed_memory: self.proposed_memory.clone().normalized()?,
            sources,
            evidence,
            generated_at_ms,
        };
        plan.validate()?;
        Ok(plan)
    }
}

/// Immutable source snapshot carried forward for optimistic consolidation
/// approval. The source record itself remains stored and unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryConsolidationSourceSnapshot {
    pub memory_id: MemoryId,
    pub expected_version: u64,
    pub source_content_sha256: String,
    pub namespace: MemoryNamespace,
    pub kind: MemoryKind,
    pub provenance: MemoryProvenance,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub content_similarity: f32,
    pub title_similarity: f32,
    pub tag_similarity: f32,
    pub semantic_similarity: Option<f32>,
    pub reasons: Vec<MemoryDuplicateReason>,
}

impl MemoryConsolidationSourceSnapshot {
    pub fn from_match(matched: &MemoryDuplicateMatch) -> Result<Self> {
        matched.validate()?;
        if matched.memory.status != MemoryStatus::Active {
            bail!("archived memories cannot be consolidation sources");
        }
        Ok(Self {
            memory_id: matched.memory.id.clone(),
            expected_version: matched.memory.version,
            source_content_sha256: memory_content_sha256(&matched.memory.content),
            namespace: matched.memory.namespace.clone(),
            kind: matched.memory.kind,
            provenance: matched.memory.provenance.clone(),
            created_at_ms: matched.memory.created_at_ms,
            updated_at_ms: matched.memory.updated_at_ms,
            content_similarity: matched.content_similarity,
            title_similarity: matched.title_similarity,
            tag_similarity: matched.tag_similarity,
            semantic_similarity: matched.semantic_similarity,
            reasons: matched.reasons.clone(),
        })
    }

    pub fn validate(&self) -> Result<()> {
        if self.expected_version == 0 {
            bail!("consolidation source expected_version must be greater than zero");
        }
        if self.source_content_sha256.len() != 64
            || !self
                .source_content_sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            bail!("consolidation source digest must be lowercase SHA-256 hex");
        }
        self.namespace.validate()?;
        self.provenance.validate()?;
        if self.updated_at_ms < self.created_at_ms || self.created_at_ms < 0 {
            bail!("consolidation source timestamps are invalid");
        }
        for (field, score) in [
            ("content_similarity", self.content_similarity),
            ("title_similarity", self.title_similarity),
            ("tag_similarity", self.tag_similarity),
        ] {
            if !score.is_finite() || !(0.0..=1.0).contains(&score) {
                bail!("consolidation source {field} must be between 0 and 1");
            }
        }
        if self
            .semantic_similarity
            .is_some_and(|score| !score.is_finite() || !(-1.0..=1.0).contains(&score))
        {
            bail!("consolidation source semantic similarity must be between -1 and 1");
        }
        if self.reasons.is_empty() {
            bail!("consolidation source must preserve duplicate evidence");
        }
        Ok(())
    }
}

/// Human-reviewable proposal. Construction does not mutate any active source
/// memory and preserves source version, digest, namespace, and provenance.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryConsolidationPlan {
    pub proposed_memory: NewMemory,
    pub sources: Vec<MemoryConsolidationSourceSnapshot>,
    pub generated_at_ms: i64,
}

impl MemoryConsolidationPlan {
    pub fn validate(&self) -> Result<()> {
        self.proposed_memory.validate()?;
        if self.sources.len() < MIN_CONSOLIDATION_SOURCES
            || self.sources.len() > MAX_CONSOLIDATION_SOURCES
        {
            bail!(
                "consolidation requires {MIN_CONSOLIDATION_SOURCES} to {MAX_CONSOLIDATION_SOURCES} source memories"
            );
        }
        if self.generated_at_ms < self.proposed_memory.created_at_ms || self.generated_at_ms < 0 {
            bail!("consolidation.generated_at_ms is invalid");
        }
        let mut ids = BTreeSet::new();
        for source in &self.sources {
            source.validate()?;
            if source.memory_id == self.proposed_memory.id {
                bail!("consolidated memory ID must differ from every source ID");
            }
            if source.namespace != self.proposed_memory.namespace {
                bail!("consolidation cannot cross memory namespace boundaries");
            }
            if source.kind != self.proposed_memory.kind {
                bail!("consolidation source kind must match proposed memory kind");
            }
            if !ids.insert(source.memory_id.clone()) {
                bail!("consolidation source IDs must be unique");
            }
        }
        Ok(())
    }
}

/// Pure duplicate detector. Candidate retrieval and embedding generation are
/// caller-owned; this engine only evaluates the supplied, bounded evidence.
#[derive(Debug, Clone, Default)]
pub struct MemoryDeduplicationEngine;

impl MemoryDeduplicationEngine {
    pub fn analyze(request: MemoryDeduplicationRequest) -> Result<MemoryDeduplicationReport> {
        request.validate()?;

        let mut records = BTreeMap::<MemoryId, MemoryRecord>::new();
        for record in &request.candidates {
            record.validate()?;
            if record.id == request.proposed_memory.id {
                bail!("candidate pool contains the proposed memory ID");
            }
            merge_record(&mut records, record)?;
        }

        let mut semantic_scores = BTreeMap::<MemoryId, (u64, f32)>::new();
        for semantic in &request.semantic_matches {
            semantic.validate()?;
            if semantic.memory.id == request.proposed_memory.id {
                bail!("semantic candidates contain the proposed memory ID");
            }
            merge_record(&mut records, &semantic.memory)?;
            match semantic_scores.get(&semantic.memory.id) {
                Some((version, _)) if *version > semantic.memory.version => {}
                Some((version, _)) if *version == semantic.memory.version => {
                    bail!(
                        "semantic candidates contain duplicate memory ID '{}'",
                        semantic.memory.id
                    );
                }
                _ => {
                    semantic_scores.insert(
                        semantic.memory.id.clone(),
                        (semantic.memory.version, semantic.similarity),
                    );
                }
            }
        }

        let proposed_tokens = token_set(&request.proposed_memory.content);
        let proposed_title_tokens =
            token_set(request.proposed_memory.title.as_deref().unwrap_or(""));
        let proposed_tags: BTreeSet<_> = request
            .proposed_memory
            .tags
            .iter()
            .map(|tag| tag.to_lowercase())
            .collect();
        let proposed_exact = canonical_content(&request.proposed_memory.content);

        let mut matches = Vec::new();
        for memory in records.into_values() {
            if memory.status != MemoryStatus::Active
                || memory
                    .expires_at_ms
                    .is_some_and(|expires_at_ms| expires_at_ms <= request.as_of_ms)
                || memory.namespace != request.proposed_memory.namespace
                || (request.policy.require_same_kind && memory.kind != request.proposed_memory.kind)
            {
                continue;
            }

            let content_similarity =
                jaccard_similarity(&proposed_tokens, &token_set(&memory.content));
            let title_similarity = jaccard_similarity(
                &proposed_title_tokens,
                &token_set(memory.title.as_deref().unwrap_or("")),
            );
            let memory_tags: BTreeSet<_> =
                memory.tags.iter().map(|tag| tag.to_lowercase()).collect();
            let tag_similarity = jaccard_similarity(&proposed_tags, &memory_tags);
            let exact_content = proposed_exact == canonical_content(&memory.content);
            let semantic_similarity = semantic_scores
                .get(&memory.id)
                .filter(|(version, _)| *version == memory.version)
                .map(|(_, similarity)| *similarity);

            let mut reasons = Vec::new();
            if exact_content {
                reasons.push(MemoryDuplicateReason::ExactContent);
            }
            if !exact_content && content_similarity >= request.policy.min_content_similarity {
                reasons.push(MemoryDuplicateReason::LexicalNearDuplicate);
            }
            if semantic_similarity
                .is_some_and(|score| score >= request.policy.min_semantic_similarity)
            {
                reasons.push(MemoryDuplicateReason::SemanticNearDuplicate);
            }

            if reasons.is_empty() {
                continue;
            }
            let matched = MemoryDuplicateMatch {
                memory,
                content_similarity,
                title_similarity,
                tag_similarity,
                semantic_similarity,
                reasons,
            };
            matched.validate()?;
            matches.push(matched);
        }

        matches.sort_by(|left, right| {
            right
                .reasons
                .contains(&MemoryDuplicateReason::ExactContent)
                .cmp(&left.reasons.contains(&MemoryDuplicateReason::ExactContent))
                .then_with(|| {
                    right
                        .semantic_similarity
                        .unwrap_or(-2.0)
                        .total_cmp(&left.semantic_similarity.unwrap_or(-2.0))
                })
                .then_with(|| right.content_similarity.total_cmp(&left.content_similarity))
                .then_with(|| right.memory.importance.cmp(&left.memory.importance))
                .then_with(|| right.memory.updated_at_ms.cmp(&left.memory.updated_at_ms))
                .then_with(|| left.memory.id.cmp(&right.memory.id))
        });
        matches.truncate(request.policy.max_results as usize);

        let report = MemoryDeduplicationReport {
            proposed_memory: request.proposed_memory.normalized()?,
            matches,
            as_of_ms: request.as_of_ms,
        };
        report.validate()?;
        Ok(report)
    }
}

fn merge_record(
    records: &mut BTreeMap<MemoryId, MemoryRecord>,
    incoming: &MemoryRecord,
) -> Result<()> {
    match records.get(&incoming.id) {
        None => {
            records.insert(incoming.id.clone(), incoming.clone());
        }
        Some(existing) if incoming.version > existing.version => {
            records.insert(incoming.id.clone(), incoming.clone());
        }
        Some(existing) if incoming.version < existing.version => {}
        Some(existing) if existing != incoming => {
            bail!(
                "memory '{}' has inconsistent records at the same version",
                incoming.id
            );
        }
        Some(_) => {}
    }
    Ok(())
}

fn token_set(value: &str) -> BTreeSet<String> {
    memory_query_terms(value).into_iter().collect()
}

fn jaccard_similarity(left: &BTreeSet<String>, right: &BTreeSet<String>) -> f32 {
    if left.is_empty() && right.is_empty() {
        return 1.0;
    }
    if left.is_empty() || right.is_empty() {
        return 0.0;
    }
    let intersection = left.intersection(right).count() as f32;
    let union = left.union(right).count() as f32;
    intersection / union
}

fn canonical_content(value: &str) -> String {
    value
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MemoryOrigin, MemoryProvenance};

    fn new_memory(id: &str, title: &str, content: &str, tags: &[&str]) -> NewMemory {
        NewMemory {
            id: MemoryId::new(id).unwrap(),
            namespace: MemoryNamespace::Shared,
            kind: MemoryKind::Fact,
            title: Some(title.into()),
            content: content.into(),
            tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
            provenance: MemoryProvenance {
                origin: MemoryOrigin::ConversationExtracted,
                reference: Some(format!("test:{id}")),
            },
            confidence: 90,
            importance: 3,
            created_at_ms: 1_000,
            expires_at_ms: None,
        }
    }

    fn record(input: NewMemory) -> MemoryRecord {
        input.into_record().unwrap()
    }

    fn request(proposed: NewMemory, candidates: Vec<MemoryRecord>) -> MemoryDeduplicationRequest {
        MemoryDeduplicationRequest {
            proposed_memory: proposed,
            candidates,
            semantic_matches: Vec::new(),
            as_of_ms: 2_000,
            policy: MemoryDeduplicationPolicy::default(),
        }
    }

    #[test]
    fn exact_content_is_reported_first_without_mutating_sources() {
        let source = record(new_memory(
            "source-exact",
            "Original title",
            "Astra stores durable user memory.",
            &["astra", "memory"],
        ));
        let before = source.clone();
        let report = MemoryDeduplicationEngine::analyze(request(
            new_memory(
                "proposed-exact",
                "New title",
                "  ASTRA stores durable user memory.  ",
                &["consolidated"],
            ),
            vec![source],
        ))
        .unwrap();

        assert_eq!(report.matches.len(), 1);
        assert_eq!(
            report.matches[0].reasons,
            vec![MemoryDuplicateReason::ExactContent]
        );
        assert_eq!(report.matches[0].memory, before);
    }

    #[test]
    fn lexical_near_duplicates_use_content_jaccard_threshold() {
        let source = record(new_memory(
            "source-lexical",
            "User preference",
            "The user prefers concise answers with practical examples and clear explanations.",
            &["preference"],
        ));
        let report = MemoryDeduplicationEngine::analyze(request(
            new_memory(
                "proposed-lexical",
                "Concise answer preference",
                "The user prefers concise answers with practical examples and clear explanations in responses.",
                &["preference"],
            ),
            vec![source],
        ))
        .unwrap();

        assert_eq!(report.matches.len(), 1);
        assert!(report.matches[0]
            .reasons
            .contains(&MemoryDuplicateReason::LexicalNearDuplicate));
        assert!(report.matches[0].content_similarity >= 0.82);
    }

    #[test]
    fn semantic_near_duplicate_requires_matching_namespace_and_kind_policy() {
        let source = record(new_memory(
            "source-semantic",
            "Preferred communication style",
            "Use a direct tone when writing technical explanations.",
            &["style"],
        ));
        let semantic = MemoryVectorSearchResult {
            memory: source.clone(),
            similarity: 0.96,
        };
        let mut req = request(
            new_memory(
                "proposed-semantic",
                "Writing preferences",
                "Use straightforward language for engineering discussions.",
                &["writing"],
            ),
            Vec::new(),
        );
        req.semantic_matches.push(semantic);
        let report = MemoryDeduplicationEngine::analyze(req).unwrap();
        assert_eq!(report.matches.len(), 1);
        assert_eq!(
            report.matches[0].reasons,
            vec![MemoryDuplicateReason::SemanticNearDuplicate]
        );
        assert_eq!(report.matches[0].semantic_similarity, Some(0.96));
    }

    #[test]
    fn archived_expired_cross_namespace_and_different_kind_records_are_excluded() {
        let mut archived = record(new_memory(
            "archived",
            "Same title",
            "Astra memory is durable and persistent.",
            &["memory"],
        ));
        archived.status = MemoryStatus::Archived;

        let mut expired = record(new_memory(
            "expired",
            "Same title",
            "Astra memory is durable and persistent.",
            &["memory"],
        ));
        expired.expires_at_ms = Some(1_500);

        let mut private = record(new_memory(
            "private",
            "Same title",
            "Astra memory is durable and persistent.",
            &["memory"],
        ));
        private.namespace = MemoryNamespace::agent("agent-a").unwrap();

        let mut different_kind = record(new_memory(
            "different-kind",
            "Same title",
            "Astra memory is durable and persistent.",
            &["memory"],
        ));
        different_kind.kind = MemoryKind::Preference;

        let report = MemoryDeduplicationEngine::analyze(request(
            new_memory(
                "proposed",
                "Astra memory",
                "Astra memory is durable and persistent.",
                &["memory"],
            ),
            vec![archived, expired, private, different_kind],
        ))
        .unwrap();
        assert!(report.matches.is_empty());
    }

    #[test]
    fn consolidation_plan_preserves_source_versions_digests_and_provenance() {
        let one = record(new_memory(
            "source-one",
            "Astra memory",
            "Astra memory persists useful facts.",
            &["memory"],
        ));
        let two = record(new_memory(
            "source-two",
            "Astra memory",
            "Astra memory persists useful facts.",
            &["memory"],
        ));
        let report = MemoryDeduplicationEngine::analyze(request(
            new_memory(
                "proposed-merged",
                "Astra memory",
                "Astra memory persists useful facts clearly.",
                &["memory"],
            ),
            vec![one.clone(), two.clone()],
        ))
        .unwrap();
        let plan = report
            .build_consolidation_plan(&[one.id.clone(), two.id.clone()], 2_100)
            .unwrap();

        assert_eq!(plan.sources.len(), 2);
        assert_eq!(plan.sources[0].provenance, one.provenance);
        assert_eq!(plan.sources[0].expected_version, one.version);
        assert_eq!(
            plan.sources[0].source_content_sha256,
            memory_content_sha256(&one.content)
        );
        assert!(plan.validate().is_ok());
    }

    #[test]
    fn rejects_conflicting_snapshots_and_unselected_plan_sources() {
        let source = record(new_memory(
            "source-conflict",
            "Astra memory",
            "Astra memory stores facts.",
            &["memory"],
        ));
        let mut conflicting = source.clone();
        conflicting.content = "Different content at the same version.".into();
        let req = request(
            new_memory(
                "proposed-conflict",
                "Astra memory",
                "Astra memory stores facts.",
                &["memory"],
            ),
            vec![source.clone(), conflicting],
        );
        assert!(MemoryDeduplicationEngine::analyze(req).is_err());

        let report = MemoryDeduplicationEngine::analyze(request(
            new_memory(
                "proposed-plan",
                "Astra memory",
                "Astra memory stores facts.",
                &["memory"],
            ),
            vec![source],
        ))
        .unwrap();
        assert!(report
            .build_consolidation_plan(
                &[
                    MemoryId::new("source-conflict").unwrap(),
                    MemoryId::new("missing").unwrap(),
                ],
                2_100,
            )
            .is_err());
    }
}
