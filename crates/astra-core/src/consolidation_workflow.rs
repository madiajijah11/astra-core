//! Bounded, idempotent orchestration for memory consolidation proposals.
//!
//! Candidate retrieval and embedding generation are supplied by the caller.
//! This workflow analyzes each bounded item, builds reviewable plans when
//! enough source memories match, and persists them through the review queue.
//! It never changes active memories.

use crate::{
    memory_content_sha256, MemoryConsolidationPlan, MemoryDeduplicationEngine,
    MemoryDeduplicationReport, MemoryDeduplicationRequest, MemoryId, MemoryReviewCandidate,
    MemoryReviewEngine, MemoryReviewId, MAX_CONSOLIDATION_SOURCES,
    MAX_DEDUPLICATION_CANDIDATES, MIN_CONSOLIDATION_SOURCES,
};
use anyhow::{bail, Result};
use std::collections::BTreeSet;

pub const MAX_MEMORY_CONSOLIDATION_BATCH_ITEMS: usize = 32;
pub const MAX_MEMORY_CONSOLIDATION_BATCH_CANDIDATES: usize = 256;

/// Input to one bounded workflow invocation.
///
/// The caller performs lexical/semantic retrieval and supplies those candidates
/// in each item. Reusing the same run ID and identical item data makes retries
/// idempotent at the review queue boundary.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryConsolidationWorkflowRequest {
    pub run_id: String,
    pub items: Vec<MemoryDeduplicationRequest>,
    pub submitted_at_ms: i64,
    /// Number of top-ranked source matches to include in each proposal.
    pub max_sources_per_plan: usize,
}

impl MemoryConsolidationWorkflowRequest {
    pub fn validate(&self) -> Result<()> {
        if self.run_id.trim().is_empty()
            || self.run_id != self.run_id.trim()
            || self.run_id.len() > 128
            || self.run_id.chars().any(char::is_control)
        {
            bail!("memory_consolidation.run_id must be a bounded, unpadded identifier");
        }
        if self.items.is_empty() || self.items.len() > MAX_MEMORY_CONSOLIDATION_BATCH_ITEMS {
            bail!(
                "memory_consolidation.items must contain 1 to {MAX_MEMORY_CONSOLIDATION_BATCH_ITEMS} items"
            );
        }
        if self.submitted_at_ms < 0 {
            bail!("memory_consolidation.submitted_at_ms must not be negative");
        }
        if !(MIN_CONSOLIDATION_SOURCES..=MAX_CONSOLIDATION_SOURCES)
            .contains(&self.max_sources_per_plan)
        {
            bail!(
                "memory_consolidation.max_sources_per_plan must be between {MIN_CONSOLIDATION_SOURCES} and {MAX_CONSOLIDATION_SOURCES}"
            );
        }

        let mut proposed_ids = BTreeSet::new();
        let mut candidate_count = 0_usize;
        for item in &self.items {
            item.validate()?;
            if item.as_of_ms > self.submitted_at_ms {
                bail!("memory consolidation submission cannot precede candidate analysis");
            }
            if !proposed_ids.insert(item.proposed_memory.id.clone()) {
                bail!("memory consolidation batch contains duplicate proposed memory IDs");
            }
            candidate_count = candidate_count
                .checked_add(item.candidates.len())
                .and_then(|total| total.checked_add(item.semantic_matches.len()))
                .ok_or_else(|| anyhow::anyhow!("memory consolidation candidate count overflow"))?;
        }
        if candidate_count > MAX_MEMORY_CONSOLIDATION_BATCH_CANDIDATES {
            bail!(
                "memory consolidation batch candidates must not exceed {MAX_MEMORY_CONSOLIDATION_BATCH_CANDIDATES}"
            );
        }
        Ok(())
    }
}

/// Disposition of one item in a consolidation batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryConsolidationWorkflowItemStatus {
    NoDuplicates,
    InsufficientSources,
    ReviewCandidatePersisted,
}

/// Result for one proposed memory, including full detector evidence.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryConsolidationWorkflowItemResult {
    pub proposed_memory_id: MemoryId,
    pub status: MemoryConsolidationWorkflowItemStatus,
    pub report: MemoryDeduplicationReport,
    pub selected_source_count: usize,
    pub review_candidate: Option<MemoryReviewCandidate>,
}

/// Aggregate result for one batch invocation.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryConsolidationWorkflowResult {
    pub run_id: String,
    pub items: Vec<MemoryConsolidationWorkflowItemResult>,
    pub proposals_persisted: usize,
    pub skipped_without_duplicates: usize,
    pub skipped_with_insufficient_sources: usize,
}

/// Orchestrates duplicate analysis and submission to the explicit review gate.
///
/// This workflow is invocation-driven. A future scheduler can call run_batch
/// on its own cadence and reuse a stable run ID after retries. This type does
/// not spawn timers, background tasks, or mutate source memories.
#[derive(Clone)]
pub struct MemoryConsolidationWorkflow {
    review_engine: MemoryReviewEngine,
}

impl MemoryConsolidationWorkflow {
    pub fn new(review_engine: MemoryReviewEngine) -> Self {
        Self { review_engine }
    }

    /// Analyze a batch and persist one review candidate for each item with at
    /// least two eligible sources. Items are processed in input order.
    ///
    /// If an item fails, the method returns an error. Earlier candidates may
    /// already be persisted; retrying the identical batch is safe because
    /// candidate IDs are deterministic and review submission is idempotent.
    pub async fn run_batch(
        &self,
        request: MemoryConsolidationWorkflowRequest,
    ) -> Result<MemoryConsolidationWorkflowResult> {
        request.validate()?;

        let mut items = Vec::with_capacity(request.items.len());
        let mut proposals_persisted = 0_usize;
        let mut skipped_without_duplicates = 0_usize;
        let mut skipped_with_insufficient_sources = 0_usize;

        for item in request.items {
            let proposed_memory_id = item.proposed_memory.id.clone();
            let report = MemoryDeduplicationEngine::analyze(item)?;
            if report.matches.is_empty() {
                skipped_without_duplicates += 1;
                items.push(MemoryConsolidationWorkflowItemResult {
                    proposed_memory_id,
                    status: MemoryConsolidationWorkflowItemStatus::NoDuplicates,
                    report,
                    selected_source_count: 0,
                    review_candidate: None,
                });
                continue;
            }

            if report.matches.len() < MIN_CONSOLIDATION_SOURCES {
                skipped_with_insufficient_sources += 1;
                items.push(MemoryConsolidationWorkflowItemResult {
                    proposed_memory_id,
                    status: MemoryConsolidationWorkflowItemStatus::InsufficientSources,
                    report,
                    selected_source_count: 0,
                    review_candidate: None,
                });
                continue;
            }

            let selected_source_ids = report
                .matches
                .iter()
                .take(request.max_sources_per_plan)
                .map(|matched| matched.memory.id.clone())
                .collect::<Vec<_>>();
            let plan = report.build_consolidation_plan(
                &selected_source_ids,
                report.as_of_ms,
            )?;
            let review_id =
                deterministic_review_id(&request.run_id, &plan, request.submitted_at_ms)?;
            let review_candidate = self
                .review_engine
                .submit_consolidation(review_id, plan, request.submitted_at_ms)
                .await?;

            proposals_persisted += 1;
            items.push(MemoryConsolidationWorkflowItemResult {
                proposed_memory_id,
                status: MemoryConsolidationWorkflowItemStatus::ReviewCandidatePersisted,
                report,
                selected_source_count: selected_source_ids.len(),
                review_candidate: Some(review_candidate),
            });
        }

        Ok(MemoryConsolidationWorkflowResult {
            run_id: request.run_id,
            items,
            proposals_persisted,
            skipped_without_duplicates,
            skipped_with_insufficient_sources,
        })
    }
}

fn deterministic_review_id(
    run_id: &str,
    plan: &MemoryConsolidationPlan,
    submitted_at_ms: i64,
) -> Result<MemoryReviewId> {
    plan.validate()?;
    let mut material = String::new();
    append_component(&mut material, run_id);
    append_component(&mut material, plan.proposed_memory.id.as_str());
    append_component(
        &mut material,
        &memory_content_sha256(&plan.proposed_memory.content),
    );
    append_component(&mut material, &plan.generated_at_ms.to_string());
    append_component(&mut material, &submitted_at_ms.to_string());

    for source in &plan.sources {
        append_component(&mut material, source.memory_id.as_str());
        append_component(&mut material, &source.expected_version.to_string());
        append_component(&mut material, &source.source_content_sha256);
    }

    MemoryReviewId::new(format!(
        "consolidation-{}",
        memory_content_sha256(&material)
    ))
}

fn append_component(target: &mut String, value: &str) {
    target.push_str(&value.len().to_string());
    target.push(':');
    target.push_str(value);
    target.push(';');
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ApproveMemoryReviewRequest, MemoryKind, MemoryNamespace, MemoryOrigin,
        MemoryProvenance, MemoryReviewDecision, MemoryReviewListQuery, MemoryReviewStatus,
        MemoryReviewStore, NewMemory, RejectMemoryReviewRequest, SubmitMemoryReviewRequest,
    };
    use anyhow::{bail, Result};
    use async_trait::async_trait;
    use std::{collections::BTreeMap, sync::Arc};
    use tokio::sync::Mutex;

    #[derive(Default)]
    struct RecordingReviewStore {
        candidates: Mutex<BTreeMap<MemoryReviewId, MemoryReviewCandidate>>,
    }

    #[async_trait]
    impl MemoryReviewStore for RecordingReviewStore {
        async fn submit_memory_review(
            &self,
            request: SubmitMemoryReviewRequest,
        ) -> Result<MemoryReviewCandidate> {
            let request = request.normalized()?;
            let mut candidates = self.candidates.lock().await;
            if let Some(existing) = candidates.get(&request.id) {
                if existing.memory != request.memory
                    || existing.consolidation_sources != request.consolidation_sources
                    || existing.submitted_at_ms != request.submitted_at_ms
                {
                    bail!("review candidate ID was reused with different request data");
                }
                return Ok(existing.clone());
            }

            let candidate = MemoryReviewCandidate {
                id: request.id.clone(),
                memory: request.memory,
                consolidation_sources: request.consolidation_sources,
                status: MemoryReviewStatus::Pending,
                submitted_at_ms: request.submitted_at_ms,
                reviewed_at_ms: None,
                reviewer_id: None,
                rejection_reason: None,
                version: 1,
            };
            candidate.validate()?;
            candidates.insert(candidate.id.clone(), candidate.clone());
            Ok(candidate)
        }

        async fn get_memory_review(
            &self,
            id: MemoryReviewId,
        ) -> Result<Option<MemoryReviewCandidate>> {
            Ok(self.candidates.lock().await.get(&id).cloned())
        }

        async fn list_memory_reviews(
            &self,
            query: MemoryReviewListQuery,
        ) -> Result<Vec<MemoryReviewCandidate>> {
            query.validate()?;
            let candidates = self.candidates.lock().await;
            Ok(candidates
                .values()
                .filter(|candidate| {
                    candidate.status == query.status.unwrap_or(MemoryReviewStatus::Pending)
                })
                .take(query.limit as usize)
                .cloned()
                .collect())
        }

        async fn approve_memory_review(
            &self,
            _request: ApproveMemoryReviewRequest,
        ) -> Result<MemoryReviewDecision> {
            bail!("approval is not part of the workflow unit-test adapter")
        }

        async fn reject_memory_review(
            &self,
            _request: RejectMemoryReviewRequest,
        ) -> Result<MemoryReviewDecision> {
            bail!("rejection is not part of the workflow unit-test adapter")
        }
    }

    fn new_memory(id: &str, content: &str) -> NewMemory {
        NewMemory {
            id: MemoryId::new(id).unwrap(),
            namespace: MemoryNamespace::Shared,
            kind: MemoryKind::Fact,
            title: Some("Astra memory".into()),
            content: content.into(),
            tags: vec!["astra".into(), "memory".into()],
            provenance: MemoryProvenance {
                origin: MemoryOrigin::ConversationExtracted,
                reference: Some(format!("workflow-test:{id}")),
            },
            confidence: 90,
            importance: 4,
            created_at_ms: 1_000,
            expires_at_ms: None,
        }
    }

    fn record(id: &str, content: &str) -> crate::MemoryRecord {
        new_memory(id, content).into_record().unwrap()
    }

    fn item(
        proposed_id: &str,
        proposed_content: &str,
        candidates: Vec<crate::MemoryRecord>,
    ) -> MemoryDeduplicationRequest {
        MemoryDeduplicationRequest {
            proposed_memory: new_memory(proposed_id, proposed_content),
            candidates,
            semantic_matches: Vec::new(),
            as_of_ms: 2_000,
            policy: Default::default(),
        }
    }

    fn workflow_fixture() -> (MemoryConsolidationWorkflow, Arc<RecordingReviewStore>) {
        let store = Arc::new(RecordingReviewStore::default());
        let review_engine = MemoryReviewEngine::new(store.clone());
        (MemoryConsolidationWorkflow::new(review_engine), store)
    }

    fn run_request(
        run_id: &str,
        items: Vec<MemoryDeduplicationRequest>,
    ) -> MemoryConsolidationWorkflowRequest {
        MemoryConsolidationWorkflowRequest {
            run_id: run_id.into(),
            items,
            submitted_at_ms: 2_100,
            max_sources_per_plan: MAX_CONSOLIDATION_SOURCES,
        }
    }

    #[tokio::test]
    async fn submits_review_proposal_for_multiple_duplicate_sources() {
        let (workflow, store) = workflow_fixture();
        let request = run_request(
            "run-001",
            vec![item(
                "proposed-001",
                "Astra stores durable user preferences and conversation facts.",
                vec![
                    record(
                        "source-001",
                        "Astra stores durable user preferences and conversation facts.",
                    ),
                    record(
                        "source-002",
                        "Astra stores durable user preferences and conversation facts.",
                    ),
                ],
            )],
        );

        let result = workflow.run_batch(request).await.unwrap();
        assert_eq!(result.proposals_persisted, 1);
        assert_eq!(result.skipped_without_duplicates, 0);
        assert_eq!(result.skipped_with_insufficient_sources, 0);
        assert_eq!(
            result.items[0].status,
            MemoryConsolidationWorkflowItemStatus::ReviewCandidatePersisted
        );
        assert_eq!(result.items[0].selected_source_count, 2);
        let candidate = result.items[0].review_candidate.as_ref().unwrap();
        assert_eq!(candidate.status, MemoryReviewStatus::Pending);
        assert_eq!(candidate.consolidation_sources.len(), 2);
        assert_eq!(store.candidates.lock().await.len(), 1);
    }

    #[tokio::test]
    async fn skips_items_without_duplicates_or_without_enough_sources() {
        let (workflow, store) = workflow_fixture();
        let result = workflow
            .run_batch(run_request(
                "run-002",
                vec![
                    item(
                        "proposed-clean",
                        "Astra uses a fully independent runtime.",
                        vec![record("unrelated", "The sky is blue.")],
                    ),
                    item(
                        "proposed-one-match",
                        "Astra stores durable user preferences.",
                        vec![record(
                            "one-source",
                            "Astra stores durable user preferences.",
                        )],
                    ),
                ],
            ))
            .await
            .unwrap();

        assert_eq!(result.proposals_persisted, 0);
        assert_eq!(result.skipped_without_duplicates, 1);
        assert_eq!(result.skipped_with_insufficient_sources, 1);
        assert!(store.candidates.lock().await.is_empty());
    }

    #[tokio::test]
    async fn identical_batch_retries_reuse_the_same_review_candidate() {
        let (workflow, store) = workflow_fixture();
        let request = run_request(
            "stable-run",
            vec![item(
                "proposed-retry",
                "Astra stores durable user preferences and conversation facts.",
                vec![
                    record(
                        "retry-source-a",
                        "Astra stores durable user preferences and conversation facts.",
                    ),
                    record(
                        "retry-source-b",
                        "Astra stores durable user preferences and conversation facts.",
                    ),
                ],
            )],
        );

        let first = workflow.run_batch(request.clone()).await.unwrap();
        let retry = workflow.run_batch(request).await.unwrap();
        let first_candidate = first.items[0].review_candidate.as_ref().unwrap();
        let retry_candidate = retry.items[0].review_candidate.as_ref().unwrap();
        assert_eq!(first_candidate.id, retry_candidate.id);
        assert_eq!(first_candidate, retry_candidate);
        assert_eq!(store.candidates.lock().await.len(), 1);
    }

    #[test]
    fn validates_batch_bounds_and_unique_proposal_ids() {
        let valid_item = item(
            "same-proposal",
            "Astra stores durable user preferences.",
            Vec::new(),
        );
        let mut request = run_request("run-validation", vec![valid_item.clone(), valid_item]);
        assert!(request.validate().is_err());

        request.items.clear();
        assert!(request.validate().is_err());

        request.items = (0..=MAX_MEMORY_CONSOLIDATION_BATCH_ITEMS)
            .map(|index| {
                item(
                    &format!("proposal-{index}"),
                    "Astra stores useful information.",
                    Vec::new(),
                )
            })
            .collect();
        assert!(request.validate().is_err());
    }

    #[test]
    fn rejects_batches_that_exceed_the_total_candidate_budget() {
        let candidates = (0..MAX_DEDUPLICATION_CANDIDATES)
            .map(|index| record(&format!("source-{index}"), "Astra memory source."))
            .collect::<Vec<_>>();
        let request = run_request(
            "run-budget",
            vec![
                item(
                    "proposal-budget-a",
                    "Astra memory source.",
                    candidates.clone(),
                ),
                item(
                    "proposal-budget-b",
                    "Astra memory source.",
                    candidates.clone(),
                ),
                item(
                    "proposal-budget-c",
                    "Astra memory source.",
                    candidates,
                ),
            ],
        );
        assert!(request.validate().is_err());
    }
}
