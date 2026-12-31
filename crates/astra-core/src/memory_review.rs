//! Explicit review gate for proposed memories.
//!
//! Review candidates are separate from active MemoryStore records. A store
//! implementation must create an active memory only as part of approval.

use crate::{
    MemoryConsolidationPlan, MemoryConsolidationSourceSnapshot, MemoryRecord, NewMemory,
    MAX_CONSOLIDATION_SOURCES, MIN_CONSOLIDATION_SOURCES,
};
use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{fmt, sync::Arc};

pub const MAX_MEMORY_REVIEW_RESULTS: u32 = 100;
const MAX_REVIEW_IDENTIFIER_BYTES: usize = 128;
const MAX_REJECTION_REASON_CHARS: usize = 1_000;

/// Stable identifier for one memory review candidate.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MemoryReviewId(String);

impl MemoryReviewId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_review_text(&value, "memory_review.id", MAX_REVIEW_IDENTIFIER_BYTES)?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for MemoryReviewId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Terminal state of a memory review candidate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryReviewStatus {
    Pending,
    Approved,
    Rejected,
}

impl MemoryReviewStatus {
    pub fn as_db_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Approved => "approved",
            Self::Rejected => "rejected",
        }
    }

    pub fn from_db_str(value: &str) -> Result<Self> {
        match value {
            "pending" => Ok(Self::Pending),
            "approved" => Ok(Self::Approved),
            "rejected" => Ok(Self::Rejected),
            _ => bail!("unsupported memory review status"),
        }
    }
}

/// A candidate and its review history. Its memory payload is not active until
/// the candidate is approved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryReviewCandidate {
    pub id: MemoryReviewId,
    pub memory: NewMemory,
    /// Empty for ordinary review; populated for an explicit consolidation proposal.
    pub consolidation_sources: Vec<MemoryConsolidationSourceSnapshot>,
    pub status: MemoryReviewStatus,
    pub submitted_at_ms: i64,
    pub reviewed_at_ms: Option<i64>,
    pub reviewer_id: Option<String>,
    pub rejection_reason: Option<String>,
    /// Starts at one and increments exactly once when the candidate is decided.
    pub version: u64,
}

impl MemoryReviewCandidate {
    pub fn validate(&self) -> Result<()> {
        validate_review_text(
            self.id.as_str(),
            "memory_review.id",
            MAX_REVIEW_IDENTIFIER_BYTES,
        )?;
        self.memory.validate()?;
        validate_consolidation_sources(&self.memory, &self.consolidation_sources)?;
        if self.submitted_at_ms < 0 {
            bail!("memory_review.submitted_at_ms must not be negative");
        }
        if self.memory.created_at_ms > self.submitted_at_ms {
            bail!("memory_review memory creation time cannot follow submission time");
        }
        if self.version == 0 {
            bail!("memory_review.version must be greater than zero");
        }

        match self.status {
            MemoryReviewStatus::Pending => {
                if self.reviewed_at_ms.is_some()
                    || self.reviewer_id.is_some()
                    || self.rejection_reason.is_some()
                    || self.version != 1
                {
                    bail!("pending memory review must not contain decision metadata");
                }
            }
            MemoryReviewStatus::Approved => {
                self.validate_decision_metadata()?;
                if self.rejection_reason.is_some() {
                    bail!("approved memory review cannot contain a rejection reason");
                }
            }
            MemoryReviewStatus::Rejected => {
                self.validate_decision_metadata()?;
                let reason = self
                    .rejection_reason
                    .as_deref()
                    .context("rejected memory review requires a reason")?;
                validate_review_text(
                    reason,
                    "memory_review.rejection_reason",
                    MAX_REJECTION_REASON_CHARS,
                )?;
            }
        }
        Ok(())
    }

    fn validate_decision_metadata(&self) -> Result<()> {
        let reviewed_at_ms = self
            .reviewed_at_ms
            .context("decided memory review requires reviewed_at_ms")?;
        if reviewed_at_ms < self.submitted_at_ms {
            bail!("memory_review.reviewed_at_ms must not precede submission");
        }
        if self.version != 2 {
            bail!("decided memory review must have version two");
        }
        let reviewer_id = self
            .reviewer_id
            .as_deref()
            .context("decided memory review requires reviewer_id")?;
        validate_review_text(
            reviewer_id,
            "memory_review.reviewer_id",
            MAX_REVIEW_IDENTIFIER_BYTES,
        )
    }
}

/// Insert-only request to submit a proposed memory for review.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubmitMemoryReviewRequest {
    pub id: MemoryReviewId,
    pub memory: NewMemory,
    pub consolidation_sources: Vec<MemoryConsolidationSourceSnapshot>,
    pub submitted_at_ms: i64,
}

impl SubmitMemoryReviewRequest {
    pub fn validate(&self) -> Result<()> {
        self.memory.validate()?;
        validate_consolidation_sources(&self.memory, &self.consolidation_sources)?;
        if self.submitted_at_ms < 0 {
            bail!("memory_review.submitted_at_ms must not be negative");
        }
        if self.memory.created_at_ms > self.submitted_at_ms {
            bail!("memory creation time cannot follow review submission time");
        }
        MemoryReviewId::new(self.id.as_str())?;
        Ok(())
    }

    pub fn normalized(mut self) -> Result<Self> {
        self.validate()?;
        self.memory = self.memory.normalized()?;
        Ok(self)
    }
}

/// Optimistic approval request. The reviewer identity is supplied by the
/// authenticated caller; this contract does not itself authenticate users.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApproveMemoryReviewRequest {
    pub id: MemoryReviewId,
    pub expected_version: u64,
    pub reviewer_id: String,
    pub reviewed_at_ms: i64,
}

impl ApproveMemoryReviewRequest {
    pub fn validate(&self) -> Result<()> {
        MemoryReviewId::new(self.id.as_str())?;
        if self.expected_version == 0 {
            bail!("memory_review.expected_version must be greater than zero");
        }
        validate_review_text(
            &self.reviewer_id,
            "memory_review.reviewer_id",
            MAX_REVIEW_IDENTIFIER_BYTES,
        )?;
        if self.reviewed_at_ms < 0 {
            bail!("memory_review.reviewed_at_ms must not be negative");
        }
        Ok(())
    }
}

/// Optimistic rejection request with a durable, bounded reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RejectMemoryReviewRequest {
    pub id: MemoryReviewId,
    pub expected_version: u64,
    pub reviewer_id: String,
    pub reviewed_at_ms: i64,
    pub reason: String,
}

impl RejectMemoryReviewRequest {
    pub fn validate(&self) -> Result<()> {
        MemoryReviewId::new(self.id.as_str())?;
        if self.expected_version == 0 {
            bail!("memory_review.expected_version must be greater than zero");
        }
        validate_review_text(
            &self.reviewer_id,
            "memory_review.reviewer_id",
            MAX_REVIEW_IDENTIFIER_BYTES,
        )?;
        validate_review_text(
            &self.reason,
            "memory_review.reason",
            MAX_REJECTION_REASON_CHARS,
        )?;
        if self.reviewed_at_ms < 0 {
            bail!("memory_review.reviewed_at_ms must not be negative");
        }
        Ok(())
    }
}

/// Bounded review queue query. No status means pending-only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryReviewListQuery {
    pub status: Option<MemoryReviewStatus>,
    pub limit: u32,
}

impl MemoryReviewListQuery {
    pub fn validate(&self) -> Result<()> {
        if !(1..=MAX_MEMORY_REVIEW_RESULTS).contains(&self.limit) {
            bail!("memory_review.limit must be between 1 and {MAX_MEMORY_REVIEW_RESULTS}");
        }
        Ok(())
    }
}

/// Outcome of a review decision. Rejection never creates an active memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryReviewDecision {
    pub candidate: MemoryReviewCandidate,
    pub approved_memory: Option<MemoryRecord>,
}

impl MemoryReviewDecision {
    pub fn validate(&self) -> Result<()> {
        self.candidate.validate()?;
        match (self.candidate.status, &self.approved_memory) {
            (MemoryReviewStatus::Approved, Some(memory)) => {
                memory.validate()?;
                if memory.id != self.candidate.memory.id
                    || memory.namespace != self.candidate.memory.namespace
                    || memory.kind != self.candidate.memory.kind
                    || memory.provenance != self.candidate.memory.provenance
                    || memory.created_at_ms != self.candidate.memory.created_at_ms
                {
                    bail!("approved memory identity does not match the reviewed candidate");
                }
            }
            (MemoryReviewStatus::Rejected, None) => {}
            _ => bail!("review decision outcome does not match candidate status"),
        }
        Ok(())
    }
}

/// Durable review queue contract.
///
/// Implementations must keep pending candidates outside MemoryStore and
/// semantic recall. Approval atomically creates the active memory and marks
/// the candidate Approved. Rejection only marks the candidate Rejected.
#[async_trait]
pub trait MemoryReviewStore: Send + Sync {
    async fn submit_memory_review(
        &self,
        request: SubmitMemoryReviewRequest,
    ) -> Result<MemoryReviewCandidate>;

    async fn get_memory_review(&self, id: MemoryReviewId) -> Result<Option<MemoryReviewCandidate>>;

    async fn list_memory_reviews(
        &self,
        query: MemoryReviewListQuery,
    ) -> Result<Vec<MemoryReviewCandidate>>;

    async fn approve_memory_review(
        &self,
        request: ApproveMemoryReviewRequest,
    ) -> Result<MemoryReviewDecision>;

    async fn reject_memory_review(
        &self,
        request: RejectMemoryReviewRequest,
    ) -> Result<MemoryReviewDecision>;
}

/// Core facade for review lifecycle validation and storage orchestration.
#[derive(Clone)]
pub struct MemoryReviewEngine {
    store: Arc<dyn MemoryReviewStore>,
}

impl MemoryReviewEngine {
    pub fn new(store: Arc<dyn MemoryReviewStore>) -> Self {
        Self { store }
    }

    pub async fn submit(
        &self,
        request: SubmitMemoryReviewRequest,
    ) -> Result<MemoryReviewCandidate> {
        let candidate = self
            .store
            .submit_memory_review(request.normalized()?)
            .await
            .context("failed to submit memory review candidate")?;
        candidate.validate()?;
        Ok(candidate)
    }

    /// Submit a consolidated replacement for human review. Source snapshots
    /// are persisted with the candidate; no source memory is changed here.
    pub async fn submit_consolidation(
        &self,
        id: MemoryReviewId,
        plan: MemoryConsolidationPlan,
        submitted_at_ms: i64,
    ) -> Result<MemoryReviewCandidate> {
        plan.validate()?;
        if submitted_at_ms < plan.generated_at_ms {
            bail!("consolidation review submission cannot precede proposal generation");
        }
        self.submit(SubmitMemoryReviewRequest {
            id,
            memory: plan.proposed_memory,
            consolidation_sources: plan.sources,
            submitted_at_ms,
        })
        .await
    }

    pub async fn get(&self, id: MemoryReviewId) -> Result<Option<MemoryReviewCandidate>> {
        self.store
            .get_memory_review(id)
            .await
            .context("failed to retrieve memory review candidate")
    }

    pub async fn list(&self, query: MemoryReviewListQuery) -> Result<Vec<MemoryReviewCandidate>> {
        query.validate()?;
        let candidates = self
            .store
            .list_memory_reviews(query)
            .await
            .context("failed to list memory review candidates")?;
        for candidate in &candidates {
            candidate.validate()?;
        }
        Ok(candidates)
    }

    pub async fn approve(
        &self,
        request: ApproveMemoryReviewRequest,
    ) -> Result<MemoryReviewDecision> {
        request.validate()?;
        let decision = self
            .store
            .approve_memory_review(request)
            .await
            .context("failed to approve memory review candidate")?;
        decision.validate()?;
        Ok(decision)
    }

    pub async fn reject(&self, request: RejectMemoryReviewRequest) -> Result<MemoryReviewDecision> {
        request.validate()?;
        let decision = self
            .store
            .reject_memory_review(request)
            .await
            .context("failed to reject memory review candidate")?;
        decision.validate()?;
        Ok(decision)
    }
}

fn validate_consolidation_sources(
    proposed_memory: &NewMemory,
    sources: &[MemoryConsolidationSourceSnapshot],
) -> Result<()> {
    if sources.is_empty() {
        return Ok(());
    }
    if sources.len() < MIN_CONSOLIDATION_SOURCES || sources.len() > MAX_CONSOLIDATION_SOURCES {
        bail!(
            "consolidation requires {MIN_CONSOLIDATION_SOURCES} to {MAX_CONSOLIDATION_SOURCES} source memories"
        );
    }
    let mut ids = std::collections::BTreeSet::new();
    for source in sources {
        source.validate()?;
        if source.memory_id == proposed_memory.id {
            bail!("consolidation source ID must differ from proposed memory ID");
        }
        if source.namespace != proposed_memory.namespace {
            bail!("consolidation review cannot cross namespace boundaries");
        }
        if source.kind != proposed_memory.kind {
            bail!("consolidation source kind must match proposed memory kind");
        }
        if !ids.insert(source.memory_id.clone()) {
            bail!("consolidation source IDs must be unique");
        }
    }
    Ok(())
}

fn validate_review_text(value: &str, field: &str, max_bytes: usize) -> Result<()> {
    if value.trim().is_empty() || value != value.trim() {
        bail!("{field} must not be empty or padded with whitespace");
    }
    if value.len() > max_bytes {
        bail!("{field} must not exceed {max_bytes} bytes");
    }
    if value.chars().any(char::is_control) {
        bail!("{field} must not contain control characters");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MemoryId, MemoryKind, MemoryNamespace, MemoryOrigin, MemoryProvenance};

    fn new_memory() -> NewMemory {
        NewMemory {
            id: MemoryId::new("review-memory").unwrap(),
            namespace: MemoryNamespace::Shared,
            kind: MemoryKind::Fact,
            title: Some("Review fixture".into()),
            content: "Candidate content remains inactive until approval.".into(),
            tags: vec!["review".into()],
            provenance: MemoryProvenance {
                origin: MemoryOrigin::ConversationExtracted,
                reference: Some("test:review".into()),
            },
            confidence: 85,
            importance: 3,
            created_at_ms: 1_000,
            expires_at_ms: None,
        }
    }

    fn pending_candidate() -> MemoryReviewCandidate {
        MemoryReviewCandidate {
            id: MemoryReviewId::new("review-1").unwrap(),
            memory: new_memory(),
            consolidation_sources: Vec::new(),
            status: MemoryReviewStatus::Pending,
            submitted_at_ms: 1_500,
            reviewed_at_ms: None,
            reviewer_id: None,
            rejection_reason: None,
            version: 1,
        }
    }

    #[test]
    fn pending_candidate_is_valid_and_has_no_decision_metadata() {
        let candidate = pending_candidate();
        assert!(candidate.validate().is_ok());
        assert!(candidate.reviewed_at_ms.is_none());
        assert!(candidate.reviewer_id.is_none());
    }

    #[test]
    fn approved_candidate_requires_reviewer_and_review_timestamp() {
        let mut candidate = pending_candidate();
        candidate.status = MemoryReviewStatus::Approved;
        candidate.reviewed_at_ms = Some(2_000);
        candidate.reviewer_id = Some("operator-1".into());
        candidate.version = 2;
        assert!(candidate.validate().is_ok());

        candidate.reviewer_id = None;
        assert!(candidate.validate().is_err());
    }

    #[test]
    fn rejected_candidate_requires_a_bounded_reason() {
        let mut candidate = pending_candidate();
        candidate.status = MemoryReviewStatus::Rejected;
        candidate.reviewed_at_ms = Some(2_000);
        candidate.reviewer_id = Some("operator-1".into());
        candidate.rejection_reason = Some("Source is not sufficiently reliable.".into());
        candidate.version = 2;
        assert!(candidate.validate().is_ok());

        candidate.rejection_reason = Some(" ".into());
        assert!(candidate.validate().is_err());
    }

    #[test]
    fn review_requests_reject_invalid_times_versions_and_text() {
        let mut submit = SubmitMemoryReviewRequest {
            id: MemoryReviewId::new("review-1").unwrap(),
            memory: new_memory(),
            consolidation_sources: Vec::new(),
            submitted_at_ms: 1_500,
        };
        assert!(submit.clone().normalized().is_ok());
        submit.submitted_at_ms = 900;
        assert!(submit.validate().is_err());

        let approval = ApproveMemoryReviewRequest {
            id: MemoryReviewId::new("review-1").unwrap(),
            expected_version: 1,
            reviewer_id: "operator-1".into(),
            reviewed_at_ms: 2_000,
        };
        assert!(approval.validate().is_ok());
        let invalid_rejection = RejectMemoryReviewRequest {
            id: approval.id,
            expected_version: 1,
            reviewer_id: "operator-1".into(),
            reviewed_at_ms: 2_000,
            reason: String::new(),
        };
        assert!(invalid_rejection.validate().is_err());
    }

    #[test]
    fn decision_result_requires_active_memory_only_for_approval() {
        let mut candidate = pending_candidate();
        candidate.status = MemoryReviewStatus::Rejected;
        candidate.reviewed_at_ms = Some(2_000);
        candidate.reviewer_id = Some("operator-1".into());
        candidate.rejection_reason = Some("Not reliable.".into());
        candidate.version = 2;
        assert!(MemoryReviewDecision {
            candidate,
            approved_memory: None,
        }
        .validate()
        .is_ok());
    }
}
