//! Durable scheduling and resumable execution for memory maintenance.

use crate::{
    MemoryConsolidationWorkflow, MemoryConsolidationWorkflowRequest, MemoryDeduplicationRequest,
    MemoryId, MemoryRecord, MemoryScanQuery, MemoryScanStore, MAX_CONSOLIDATION_SOURCES,
    MAX_MEMORY_SEARCH_RESULTS,
};
use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

const MAX_INTERVAL_MS: i64 = 30 * 24 * 60 * 60 * 1_000;
const MAX_LEASE_TTL_MS: i64 = 24 * 60 * 60 * 1_000;
const MAX_ATTEMPTS: u32 = 10;
const MAX_IDENTIFIER_BYTES: usize = 128;

/// Stable identifier for a recurring maintenance schedule.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemoryMaintenanceScheduleId(String);

impl MemoryMaintenanceScheduleId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_identifier(&value, "memory_maintenance.schedule_id")?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Immutable schedule definition. Create a new version explicitly when changing
/// cadence or execution limits; an active run retains its original checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryMaintenanceSchedule {
    pub id: MemoryMaintenanceScheduleId,
    pub enabled: bool,
    pub interval_ms: i64,
    pub batch_size: u32,
    pub max_candidates_per_memory: u32,
    pub max_sources_per_plan: u32,
    pub lease_ttl_ms: i64,
    pub max_attempts: u32,
    pub next_run_at_ms: i64,
    pub created_at_ms: i64,
    pub version: u64,
}

impl MemoryMaintenanceSchedule {
    pub fn validate(&self) -> Result<()> {
        if !(1_000..=MAX_INTERVAL_MS).contains(&self.interval_ms) {
            bail!("memory_maintenance.interval_ms is outside the supported range");
        }
        if !(1..=MAX_MEMORY_SEARCH_RESULTS).contains(&self.batch_size)
            || !(1..=MAX_MEMORY_SEARCH_RESULTS).contains(&self.max_candidates_per_memory)
        {
            bail!("memory_maintenance batch or candidate limit is invalid");
        }
        if !(2..=MAX_CONSOLIDATION_SOURCES as u32).contains(&self.max_sources_per_plan) {
            bail!("memory_maintenance.max_sources_per_plan is invalid");
        }
        if !(1_000..=MAX_LEASE_TTL_MS).contains(&self.lease_ttl_ms) {
            bail!("memory_maintenance.lease_ttl_ms is invalid");
        }
        if !(1..=MAX_ATTEMPTS).contains(&self.max_attempts) {
            bail!("memory_maintenance.max_attempts is invalid");
        }
        if self.next_run_at_ms < 0
            || self.created_at_ms < 0
            || self.version == 0
            || self.version > i64::MAX as u64
        {
            bail!("memory_maintenance schedule timestamps or version are invalid");
        }
        Ok(())
    }
}

/// Worker ownership lease. The fencing token increments on every takeover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryMaintenanceLease {
    pub schedule_id: MemoryMaintenanceScheduleId,
    pub run_id: String,
    pub owner_id: String,
    pub fencing_token: u64,
    pub acquired_at_ms: i64,
    pub expires_at_ms: i64,
}

impl MemoryMaintenanceLease {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(&self.run_id, "memory_maintenance.run_id")?;
        validate_identifier(&self.owner_id, "memory_maintenance.owner_id")?;
        if self.fencing_token == 0
            || self.fencing_token > i64::MAX as u64
            || self.acquired_at_ms < 0
            || self.expires_at_ms <= self.acquired_at_ms
        {
            bail!("memory_maintenance lease is invalid");
        }
        Ok(())
    }

    pub fn is_active_at(&self, now_ms: i64) -> bool {
        self.acquired_at_ms <= now_ms && now_ms < self.expires_at_ms
    }

    pub fn matches_fence(&self, other: &Self) -> bool {
        self.schedule_id == other.schedule_id
            && self.run_id == other.run_id
            && self.owner_id == other.owner_id
            && self.fencing_token == other.fencing_token
    }
}

/// Durable scan cursor and aggregate counters for one scheduled run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryMaintenanceCheckpoint {
    pub lease: MemoryMaintenanceLease,
    pub scheduled_for_ms: i64,
    pub started_at_ms: i64,
    pub cursor_after: Option<MemoryId>,
    pub processed_count: u64,
    pub proposals_persisted: u64,
    pub skipped_without_duplicates: u64,
    pub skipped_with_insufficient_sources: u64,
    pub attempt_count: u32,
}

impl MemoryMaintenanceCheckpoint {
    pub fn validate(&self) -> Result<()> {
        self.lease.validate()?;
        if self.scheduled_for_ms < 0
            || self.started_at_ms < self.scheduled_for_ms
            || self.attempt_count == 0
            || self.attempt_count > MAX_ATTEMPTS
            || self.proposals_persisted > self.processed_count
            || self.skipped_without_duplicates > self.processed_count
            || self.skipped_with_insufficient_sources > self.processed_count
            || self
                .proposals_persisted
                .saturating_add(self.skipped_without_duplicates)
                .saturating_add(self.skipped_with_insufficient_sources)
                > self.processed_count
        {
            bail!("memory_maintenance checkpoint is invalid");
        }
        Ok(())
    }
}

/// Safe failure category persisted instead of raw provider/storage diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryMaintenanceFailureCode {
    ScanFailed,
    CandidateSourceFailed,
    ProposalSubmissionFailed,
    CheckpointFailed,
}

impl MemoryMaintenanceFailureCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ScanFailed => "scan_failed",
            Self::CandidateSourceFailed => "candidate_source_failed",
            Self::ProposalSubmissionFailed => "proposal_submission_failed",
            Self::CheckpointFailed => "checkpoint_failed",
        }
    }
}

/// Supplies wall-clock time to lease-safe maintenance operations.
pub trait MemoryMaintenanceClock: Send + Sync {
    fn now_ms(&self) -> Result<i64>;
}

/// Production clock backed by the system UTC clock.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemMemoryMaintenanceClock;

impl MemoryMaintenanceClock for SystemMemoryMaintenanceClock {
    fn now_ms(&self) -> Result<i64> {
        let duration = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .context("system clock is before the Unix epoch")?;
        i64::try_from(duration.as_millis())
            .context("system clock timestamp exceeds supported range")
    }
}

#[async_trait]
pub trait MemoryMaintenanceStore: Send + Sync {
    async fn create_schedule(
        &self,
        schedule: MemoryMaintenanceSchedule,
    ) -> Result<MemoryMaintenanceSchedule>;

    async fn get_schedule(
        &self,
        id: MemoryMaintenanceScheduleId,
    ) -> Result<Option<MemoryMaintenanceSchedule>>;

    async fn claim_due_run(
        &self,
        schedule_id: MemoryMaintenanceScheduleId,
        owner_id: String,
        now_ms: i64,
    ) -> Result<Option<MemoryMaintenanceCheckpoint>>;

    async fn renew_lease(
        &self,
        lease: MemoryMaintenanceLease,
        now_ms: i64,
    ) -> Result<MemoryMaintenanceLease>;

    async fn advance_checkpoint(
        &self,
        checkpoint: MemoryMaintenanceCheckpoint,
        now_ms: i64,
    ) -> Result<MemoryMaintenanceCheckpoint>;

    async fn complete_run(&self, lease: MemoryMaintenanceLease, completed_at_ms: i64)
        -> Result<()>;

    async fn fail_run(
        &self,
        lease: MemoryMaintenanceLease,
        failed_at_ms: i64,
        failure_code: MemoryMaintenanceFailureCode,
    ) -> Result<()>;
}

/// Retrieval is injected by the application; this module chooses no embedding
/// provider, credentials, or search index.
#[async_trait]
pub trait MemoryMaintenanceCandidateSource: Send + Sync {
    async fn build_request(
        &self,
        memory: MemoryRecord,
        as_of_ms: i64,
        max_candidates: u32,
    ) -> Result<Option<MemoryDeduplicationRequest>>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryMaintenanceRunReport {
    pub schedule_id: MemoryMaintenanceScheduleId,
    pub run_id: String,
    pub attempt_count: u32,
    pub processed_count: u64,
    pub proposals_persisted: u64,
    pub skipped_without_duplicates: u64,
    pub skipped_with_insufficient_sources: u64,
    pub resumed_from_cursor: Option<MemoryId>,
}

/// Native maintenance coordinator. A runtime loop invokes tick at its cadence;
/// the coordinator itself does not detach tasks or bypass runtime shutdown.
pub struct MemoryMaintenanceScheduler {
    store: Arc<dyn MemoryMaintenanceStore>,
    scan_store: Arc<dyn MemoryScanStore>,
    candidate_source: Arc<dyn MemoryMaintenanceCandidateSource>,
    workflow: MemoryConsolidationWorkflow,
    clock: Arc<dyn MemoryMaintenanceClock>,
}

impl MemoryMaintenanceScheduler {
    pub fn new(
        store: Arc<dyn MemoryMaintenanceStore>,
        scan_store: Arc<dyn MemoryScanStore>,
        candidate_source: Arc<dyn MemoryMaintenanceCandidateSource>,
        workflow: MemoryConsolidationWorkflow,
    ) -> Self {
        Self::with_clock(
            store,
            scan_store,
            candidate_source,
            workflow,
            Arc::new(SystemMemoryMaintenanceClock),
        )
    }

    pub fn with_clock(
        store: Arc<dyn MemoryMaintenanceStore>,
        scan_store: Arc<dyn MemoryScanStore>,
        candidate_source: Arc<dyn MemoryMaintenanceCandidateSource>,
        workflow: MemoryConsolidationWorkflow,
        clock: Arc<dyn MemoryMaintenanceClock>,
    ) -> Self {
        Self {
            store,
            scan_store,
            candidate_source,
            workflow,
            clock,
        }
    }

    /// Claim and execute one due run. Expired leases are reclaimed with a new
    /// fencing token; scan progress and already-submitted proposals are reused.
    pub async fn tick(
        &self,
        schedule_id: MemoryMaintenanceScheduleId,
        owner_id: String,
        now_ms: i64,
    ) -> Result<Option<MemoryMaintenanceRunReport>> {
        if now_ms < 0 {
            bail!("memory_maintenance.now_ms must not be negative");
        }
        validate_identifier(&owner_id, "memory_maintenance.owner_id")?;
        let Some(mut checkpoint) = self
            .store
            .claim_due_run(schedule_id.clone(), owner_id, now_ms)
            .await?
        else {
            return Ok(None);
        };
        checkpoint.validate()?;
        let schedule = self
            .store
            .get_schedule(schedule_id.clone())
            .await?
            .context("maintenance schedule disappeared after claim")?;
        schedule.validate()?;
        let resumed_from_cursor = checkpoint.cursor_after.clone();
        let scan_as_of_ms = checkpoint.started_at_ms;
        let run_id = checkpoint.lease.run_id.clone();

        loop {
            let lease_now_ms = self.clock.now_ms()?;
            checkpoint.lease = self
                .store
                .renew_lease(checkpoint.lease.clone(), lease_now_ms)
                .await?;

            let page = match self
                .scan_store
                .scan_active_memories(MemoryScanQuery {
                    after_id: checkpoint.cursor_after.clone(),
                    as_of_ms: scan_as_of_ms,
                    limit: schedule.batch_size,
                })
                .await
            {
                Ok(page) => page,
                Err(error) => {
                    let _ = self
                        .store
                        .fail_run(
                            checkpoint.lease.clone(),
                            self.clock.now_ms()?,
                            MemoryMaintenanceFailureCode::ScanFailed,
                        )
                        .await;
                    return Err(error).context("memory maintenance scan failed");
                }
            };
            if page.is_empty() {
                break;
            }
            validate_scan_page(&page, &checkpoint, scan_as_of_ms, schedule.batch_size)?;

            for memory in page {
                let lease_now_ms = self.clock.now_ms()?;
                checkpoint.lease = self
                    .store
                    .renew_lease(checkpoint.lease.clone(), lease_now_ms)
                    .await?;

                let request = match self
                    .candidate_source
                    .build_request(
                        memory.clone(),
                        scan_as_of_ms,
                        schedule.max_candidates_per_memory,
                    )
                    .await
                {
                    Ok(request) => request,
                    Err(error) => {
                        let _ = self
                            .store
                            .fail_run(
                                checkpoint.lease.clone(),
                                self.clock.now_ms()?,
                                MemoryMaintenanceFailureCode::CandidateSourceFailed,
                            )
                            .await;
                        return Err(error).context("memory maintenance candidate source failed");
                    }
                };
                checkpoint.processed_count = checkpoint
                    .processed_count
                    .checked_add(1)
                    .context("maintenance processed counter overflow")?;

                if let Some(request) = request {
                    let candidate_count = request
                        .candidates
                        .len()
                        .saturating_add(request.semantic_matches.len());
                    if candidate_count > schedule.max_candidates_per_memory as usize {
                        let _ = self
                            .store
                            .fail_run(
                                checkpoint.lease.clone(),
                                now_ms,
                                MemoryMaintenanceFailureCode::CandidateSourceFailed,
                            )
                            .await;
                        bail!(
                            "candidate source exceeded the configured per-memory candidate budget"
                        );
                    }
                    if request.proposed_memory.id != memory.id || request.as_of_ms != scan_as_of_ms
                    {
                        let _ = self
                            .store
                            .fail_run(
                                checkpoint.lease.clone(),
                                now_ms,
                                MemoryMaintenanceFailureCode::CandidateSourceFailed,
                            )
                            .await;
                        bail!("candidate source returned a proposal with mismatched memory ID or scan timestamp");
                    }
                    let result = self
                        .workflow
                        .run_batch(MemoryConsolidationWorkflowRequest {
                            run_id: run_id.clone(),
                            items: vec![request],
                            submitted_at_ms: scan_as_of_ms,
                            max_sources_per_plan: schedule.max_sources_per_plan as usize,
                        })
                        .await;
                    let result = match result {
                        Ok(result) => result,
                        Err(error) => {
                            let _ = self
                                .store
                                .fail_run(
                                    checkpoint.lease.clone(),
                                    now_ms,
                                    MemoryMaintenanceFailureCode::ProposalSubmissionFailed,
                                )
                                .await;
                            return Err(error)
                                .context("memory maintenance proposal submission failed");
                        }
                    };
                    checkpoint.proposals_persisted = checkpoint
                        .proposals_persisted
                        .checked_add(result.proposals_persisted as u64)
                        .context("maintenance proposal counter overflow")?;
                    checkpoint.skipped_without_duplicates = checkpoint
                        .skipped_without_duplicates
                        .checked_add(result.skipped_without_duplicates as u64)
                        .context("maintenance skip counter overflow")?;
                    checkpoint.skipped_with_insufficient_sources = checkpoint
                        .skipped_with_insufficient_sources
                        .checked_add(result.skipped_with_insufficient_sources as u64)
                        .context("maintenance skip counter overflow")?;
                } else {
                    checkpoint.skipped_without_duplicates = checkpoint
                        .skipped_without_duplicates
                        .checked_add(1)
                        .context("maintenance skip counter overflow")?;
                }

                checkpoint.cursor_after = Some(memory.id);
                let checkpoint_now_ms = self.clock.now_ms()?;
                checkpoint.lease = self
                    .store
                    .renew_lease(checkpoint.lease.clone(), checkpoint_now_ms)
                    .await?;
                checkpoint = self
                    .store
                    .advance_checkpoint(checkpoint, checkpoint_now_ms)
                    .await
                    .context("failed to persist memory maintenance checkpoint")?;
            }
        }

        let completed_at_ms = self.clock.now_ms()?.max(scan_as_of_ms);
        checkpoint.lease = self
            .store
            .renew_lease(checkpoint.lease.clone(), completed_at_ms)
            .await?;
        self.store
            .complete_run(checkpoint.lease.clone(), completed_at_ms)
            .await
            .context("failed to complete memory maintenance run")?;
        Ok(Some(MemoryMaintenanceRunReport {
            schedule_id,
            run_id,
            attempt_count: checkpoint.attempt_count,
            processed_count: checkpoint.processed_count,
            proposals_persisted: checkpoint.proposals_persisted,
            skipped_without_duplicates: checkpoint.skipped_without_duplicates,
            skipped_with_insufficient_sources: checkpoint.skipped_with_insufficient_sources,
            resumed_from_cursor,
        }))
    }
}

fn validate_scan_page(
    page: &[MemoryRecord],
    checkpoint: &MemoryMaintenanceCheckpoint,
    as_of_ms: i64,
    batch_size: u32,
) -> Result<()> {
    if page.len() > batch_size as usize {
        bail!("memory scan returned more records than requested");
    }
    let mut previous = checkpoint.cursor_after.as_ref();
    for memory in page {
        memory.validate()?;
        if memory.status != crate::MemoryStatus::Active
            || memory
                .expires_at_ms
                .is_some_and(|expires| expires <= as_of_ms)
        {
            bail!("memory scan returned an inactive or expired record");
        }
        if previous.is_some_and(|id| &memory.id <= id) {
            bail!("memory scan cursor ordering is not strictly increasing");
        }
        previous = Some(&memory.id);
    }
    Ok(())
}

fn validate_identifier(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty()
        || value != value.trim()
        || value.len() > MAX_IDENTIFIER_BYTES
        || value.chars().any(char::is_control)
    {
        bail!("{field} must be a bounded, unpadded identifier");
    }
    Ok(())
}
