//! Durable scheduling and resumable execution for memory maintenance.

use crate::{
    MemoryConsolidationWorkflow, MemoryConsolidationWorkflowRequest, MemoryDeduplicationRequest,
    MemoryId, MemoryLifecycleAutomationScheduler, MemoryRecord, MemoryScanQuery, MemoryScanStore,
    MAX_CONSOLIDATION_SOURCES,
    MAX_MEMORY_SEARCH_RESULTS,
};
use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;
use tracing::{info, warn};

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
    LifecycleAutomationFailed,
}

impl MemoryMaintenanceFailureCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ScanFailed => "scan_failed",
            Self::CandidateSourceFailed => "candidate_source_failed",
            Self::ProposalSubmissionFailed => "proposal_submission_failed",
            Self::CheckpointFailed => "checkpoint_failed",
            Self::LifecycleAutomationFailed => "lifecycle_automation_failed",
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
    lifecycle_automation: Option<MemoryLifecycleAutomationScheduler>,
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
            lifecycle_automation: None,
        }
    }

    /// Enable source lifecycle review automation within the same fenced
    /// maintenance run and runtime worker.
    pub fn with_lifecycle_automation(
        mut self,
        scheduler: MemoryLifecycleAutomationScheduler,
    ) -> Self {
        self.lifecycle_automation = Some(scheduler);
        self
    }

    /// Poll one schedule until the runtime requests shutdown. A long-running
    /// tick is cancellable; durable per-record checkpoints allow safe resumption.
    pub async fn run_until_shutdown(
        &self,
        schedule_id: MemoryMaintenanceScheduleId,
        owner_id: String,
        poll_interval: Duration,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        if poll_interval.is_zero() {
            bail!("memory maintenance poll interval must be greater than zero");
        }
        let mut ticker = tokio::time::interval(poll_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow_and_update() {
                        info!(schedule_id = schedule_id.as_str(), "memory maintenance received shutdown");
                        return Ok(());
                    }
                }
                _ = ticker.tick() => {
                    if *shutdown.borrow() {
                        return Ok(());
                    }
                    let now_ms = self.clock.now_ms()?;
                    let tick = self.tick(schedule_id.clone(), owner_id.clone(), now_ms);
                    tokio::select! {
                        biased;
                        changed = shutdown.changed() => {
                            if changed.is_err() || *shutdown.borrow_and_update() {
                                info!(schedule_id = schedule_id.as_str(), "memory maintenance tick cancelled for shutdown");
                                return Ok(());
                            }
                        }
                        result = tick => {
                            match result {
                                Ok(Some(report)) => info!(
                                    schedule_id = report.schedule_id.as_str(),
                                    run_id = %report.run_id,
                                    processed = report.processed_count,
                                    proposals = report.proposals_persisted,
                                    "memory maintenance run completed"
                                ),
                                Ok(None) => {}
                                Err(error) => warn!(
                                    schedule_id = schedule_id.as_str(),
                                    error = ?error,
                                    "memory maintenance tick failed; durable retry will be used"
                                ),
                            }
                        }
                    }
                }
            }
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
                                self.clock.now_ms()?,
                                MemoryMaintenanceFailureCode::CandidateSourceFailed,
                            )
                            .await;
                        bail!(
                            "candidate source exceeded the configured per-memory candidate budget"
                        );
                    }
                    if let Err(error) = validate_candidate_request(&memory, &request, scan_as_of_ms)
                    {
                        let _ = self
                            .store
                            .fail_run(
                                checkpoint.lease.clone(),
                                self.clock.now_ms()?,
                                MemoryMaintenanceFailureCode::CandidateSourceFailed,
                            )
                            .await;
                        return Err(error)
                            .context("memory maintenance candidate request is invalid");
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
                                    self.clock.now_ms()?,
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

        if let Some(automation) = &self.lifecycle_automation {
            let lifecycle_lease = checkpoint.lease.clone();
            match automation
                .tick(lifecycle_lease, scan_as_of_ms)
                .await
            {
                Ok(report) => {
                    checkpoint.lease = report.lease;
                    info!(
                        run_id = %report.run_id,
                        sources_scanned = report.sources_scanned,
                        cases_opened = report.cases_opened,
                        reminders_queued = report.reminders_queued,
                        "memory lifecycle automation phase completed"
                    );
                }
                Err(error) => {
                    let failed_at_ms = self.clock.now_ms()?;
                    let _ = self
                        .store
                        .fail_run(
                            checkpoint.lease.clone(),
                            failed_at_ms,
                            MemoryMaintenanceFailureCode::LifecycleAutomationFailed,
                        )
                        .await;
                    return Err(error).context("memory lifecycle automation phase failed");
                }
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

fn validate_candidate_request(
    scanned_memory: &MemoryRecord,
    request: &MemoryDeduplicationRequest,
    scan_as_of_ms: i64,
) -> Result<()> {
    request.validate()?;
    if request.as_of_ms != scan_as_of_ms {
        bail!("candidate source returned a proposal for a different scan timestamp");
    }
    if request.proposed_memory.id == scanned_memory.id {
        bail!("maintenance proposal ID must differ from its source memory ID");
    }
    if request.proposed_memory.namespace != scanned_memory.namespace
        || request.proposed_memory.kind != scanned_memory.kind
    {
        bail!("maintenance proposal must preserve source namespace and memory kind");
    }

    let scanned_record_is_present = request
        .candidates
        .iter()
        .any(|candidate| candidate == scanned_memory)
        || request
            .semantic_matches
            .iter()
            .any(|candidate| candidate.memory == *scanned_memory);
    if !scanned_record_is_present {
        bail!("candidate source did not include the exact scanned memory version");
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ApproveMemoryReviewRequest, MemoryKind, MemoryNamespace, MemoryOrigin, MemoryProvenance,
        MemoryReviewCandidate, MemoryReviewDecision, MemoryReviewEngine, MemoryReviewId,
        MemoryReviewListQuery, MemoryReviewStore, MemoryStatus, NewMemory,
        RejectMemoryReviewRequest, SubmitMemoryReviewRequest,
    };
    use anyhow::bail;
    use async_trait::async_trait;
    use std::sync::{
        atomic::{AtomicI64, AtomicUsize, Ordering},
        Arc,
    };
    use tokio::sync::Mutex;

    struct AdvancingClock {
        now_ms: AtomicI64,
        step_ms: i64,
    }

    impl AdvancingClock {
        fn new(now_ms: i64, step_ms: i64) -> Self {
            Self {
                now_ms: AtomicI64::new(now_ms),
                step_ms,
            }
        }
    }

    impl MemoryMaintenanceClock for AdvancingClock {
        fn now_ms(&self) -> Result<i64> {
            Ok(self.now_ms.fetch_add(self.step_ms, Ordering::SeqCst))
        }
    }

    #[derive(Default)]
    struct RecordingMaintenanceStore {
        schedule: Mutex<Option<MemoryMaintenanceSchedule>>,
        checkpoint: Mutex<Option<MemoryMaintenanceCheckpoint>>,
        completed: Mutex<bool>,
        renewals: AtomicUsize,
    }

    #[async_trait]
    impl MemoryMaintenanceStore for RecordingMaintenanceStore {
        async fn create_schedule(
            &self,
            schedule: MemoryMaintenanceSchedule,
        ) -> Result<MemoryMaintenanceSchedule> {
            schedule.validate()?;
            let mut saved = self.schedule.lock().await;
            if let Some(existing) = saved.as_ref() {
                if existing.id != schedule.id {
                    bail!("another schedule is already stored by this test adapter");
                }
                return Ok(existing.clone());
            }
            *saved = Some(schedule.clone());
            Ok(schedule)
        }

        async fn get_schedule(
            &self,
            id: MemoryMaintenanceScheduleId,
        ) -> Result<Option<MemoryMaintenanceSchedule>> {
            Ok(self
                .schedule
                .lock()
                .await
                .as_ref()
                .filter(|schedule| schedule.id == id)
                .cloned())
        }

        async fn claim_due_run(
            &self,
            schedule_id: MemoryMaintenanceScheduleId,
            owner_id: String,
            now_ms: i64,
        ) -> Result<Option<MemoryMaintenanceCheckpoint>> {
            let schedule = self
                .get_schedule(schedule_id.clone())
                .await?
                .context("test schedule is missing")?;
            if !schedule.enabled || schedule.next_run_at_ms > now_ms {
                return Ok(None);
            }
            if *self.completed.lock().await {
                return Ok(None);
            }

            let mut saved = self.checkpoint.lock().await;
            if let Some(checkpoint) = saved.as_mut() {
                if checkpoint.lease.is_active_at(now_ms) {
                    return Ok(None);
                }
                checkpoint.lease.owner_id = owner_id;
                checkpoint.lease.fencing_token += 1;
                checkpoint.lease.acquired_at_ms = now_ms;
                checkpoint.lease.expires_at_ms = now_ms + schedule.lease_ttl_ms;
                checkpoint.attempt_count += 1;
                return Ok(Some(checkpoint.clone()));
            }

            let lease = MemoryMaintenanceLease {
                schedule_id,
                run_id: "test-maintenance-run".into(),
                owner_id,
                fencing_token: 1,
                acquired_at_ms: now_ms,
                expires_at_ms: now_ms + schedule.lease_ttl_ms,
            };
            let checkpoint = MemoryMaintenanceCheckpoint {
                lease,
                scheduled_for_ms: schedule.next_run_at_ms,
                started_at_ms: now_ms,
                cursor_after: None,
                processed_count: 0,
                proposals_persisted: 0,
                skipped_without_duplicates: 0,
                skipped_with_insufficient_sources: 0,
                attempt_count: 1,
            };
            checkpoint.validate()?;
            *saved = Some(checkpoint.clone());
            Ok(Some(checkpoint))
        }

        async fn renew_lease(
            &self,
            lease: MemoryMaintenanceLease,
            now_ms: i64,
        ) -> Result<MemoryMaintenanceLease> {
            let schedule = self
                .get_schedule(lease.schedule_id.clone())
                .await?
                .context("test schedule is missing")?;
            let mut saved = self.checkpoint.lock().await;
            let checkpoint = saved.as_mut().context("test checkpoint is missing")?;
            if !lease.is_active_at(now_ms) || !checkpoint.lease.matches_fence(&lease) {
                bail!("test maintenance lease is stale");
            }
            let mut renewed = lease;
            renewed.expires_at_ms = now_ms + schedule.lease_ttl_ms;
            checkpoint.lease = renewed.clone();
            self.renewals.fetch_add(1, Ordering::SeqCst);
            Ok(renewed)
        }

        async fn advance_checkpoint(
            &self,
            checkpoint: MemoryMaintenanceCheckpoint,
            now_ms: i64,
        ) -> Result<MemoryMaintenanceCheckpoint> {
            checkpoint.validate()?;
            let mut saved = self.checkpoint.lock().await;
            let current = saved.as_ref().context("test checkpoint is missing")?;
            if !current.lease.matches_fence(&checkpoint.lease)
                || !checkpoint.lease.is_active_at(now_ms)
                || checkpoint.processed_count < current.processed_count
            {
                bail!("test maintenance checkpoint lost its lease or regressed");
            }
            *saved = Some(checkpoint.clone());
            Ok(checkpoint)
        }

        async fn complete_run(
            &self,
            lease: MemoryMaintenanceLease,
            completed_at_ms: i64,
        ) -> Result<()> {
            let saved = self.checkpoint.lock().await;
            let checkpoint = saved.as_ref().context("test checkpoint is missing")?;
            if !lease.is_active_at(completed_at_ms) || !checkpoint.lease.matches_fence(&lease) {
                bail!("test maintenance lease is stale at completion");
            }
            *self.completed.lock().await = true;
            Ok(())
        }

        async fn fail_run(
            &self,
            _lease: MemoryMaintenanceLease,
            _failed_at_ms: i64,
            _failure_code: MemoryMaintenanceFailureCode,
        ) -> Result<()> {
            bail!("failure path is not expected in this test")
        }
    }

    struct OrderedScanStore {
        records: Vec<MemoryRecord>,
    }

    #[async_trait]
    impl MemoryScanStore for OrderedScanStore {
        async fn scan_active_memories(&self, query: MemoryScanQuery) -> Result<Vec<MemoryRecord>> {
            query.validate()?;
            let mut records = self
                .records
                .iter()
                .filter(|memory| {
                    memory.status == MemoryStatus::Active
                        && memory
                            .expires_at_ms
                            .map_or(true, |expires_at_ms| expires_at_ms > query.as_of_ms)
                        && query
                            .after_id
                            .as_ref()
                            .map_or(true, |after_id| &memory.id > after_id)
                })
                .cloned()
                .collect::<Vec<_>>();
            records.sort_by(|left, right| left.id.cmp(&right.id));
            records.truncate(query.limit as usize);
            Ok(records)
        }
    }

    struct NoCandidateSource;

    #[async_trait]
    impl MemoryMaintenanceCandidateSource for NoCandidateSource {
        async fn build_request(
            &self,
            _memory: MemoryRecord,
            _as_of_ms: i64,
            _max_candidates: u32,
        ) -> Result<Option<MemoryDeduplicationRequest>> {
            Ok(None)
        }
    }

    struct UnusedReviewStore;

    #[async_trait]
    impl MemoryReviewStore for UnusedReviewStore {
        async fn submit_memory_review(
            &self,
            _request: SubmitMemoryReviewRequest,
        ) -> Result<MemoryReviewCandidate> {
            bail!("review store must not be used without duplicate candidates")
        }

        async fn get_memory_review(
            &self,
            _id: MemoryReviewId,
        ) -> Result<Option<MemoryReviewCandidate>> {
            bail!("review store must not be used in this test")
        }

        async fn list_memory_reviews(
            &self,
            _query: MemoryReviewListQuery,
        ) -> Result<Vec<MemoryReviewCandidate>> {
            bail!("review store must not be used in this test")
        }

        async fn approve_memory_review(
            &self,
            _request: ApproveMemoryReviewRequest,
        ) -> Result<MemoryReviewDecision> {
            bail!("review store must not be used in this test")
        }

        async fn reject_memory_review(
            &self,
            _request: RejectMemoryReviewRequest,
        ) -> Result<MemoryReviewDecision> {
            bail!("review store must not be used in this test")
        }
    }

    fn test_schedule() -> MemoryMaintenanceSchedule {
        MemoryMaintenanceSchedule {
            id: MemoryMaintenanceScheduleId::new("test-daily-maintenance").unwrap(),
            enabled: true,
            interval_ms: 60_000,
            batch_size: 2,
            max_candidates_per_memory: 20,
            max_sources_per_plan: 5,
            lease_ttl_ms: 10_000,
            max_attempts: 3,
            next_run_at_ms: 1_000,
            created_at_ms: 1_000,
            version: 1,
        }
    }

    fn test_memory(id: &str) -> MemoryRecord {
        NewMemory {
            id: MemoryId::new(id).unwrap(),
            namespace: MemoryNamespace::Shared,
            kind: MemoryKind::Fact,
            title: Some("Maintenance test memory".into()),
            content: format!("Maintenance fixture for {id}."),
            tags: vec!["maintenance".into()],
            provenance: MemoryProvenance {
                origin: MemoryOrigin::Imported,
                reference: Some(format!("test:{id}")),
            },
            confidence: 90,
            importance: 3,
            created_at_ms: 500,
            expires_at_ms: None,
        }
        .into_record()
        .unwrap()
    }

    #[test]
    fn candidate_request_requires_new_proposal_id_and_exact_scanned_source() {
        let scanned = test_memory("memory-source-a");
        let other = test_memory("memory-source-b");
        let request = MemoryDeduplicationRequest {
            proposed_memory: NewMemory {
                id: MemoryId::new("maintenance-proposal-a").unwrap(),
                namespace: scanned.namespace.clone(),
                kind: scanned.kind,
                title: scanned.title.clone(),
                content: scanned.content.clone(),
                tags: scanned.tags.clone(),
                provenance: scanned.provenance.clone(),
                confidence: scanned.confidence,
                importance: scanned.importance,
                created_at_ms: scanned.created_at_ms,
                expires_at_ms: scanned.expires_at_ms,
            },
            candidates: vec![scanned.clone(), other],
            semantic_matches: Vec::new(),
            as_of_ms: 2_000,
            policy: Default::default(),
        };
        assert!(validate_candidate_request(&scanned, &request, 2_000).is_ok());

        let mut same_id = request.clone();
        same_id.proposed_memory.id = scanned.id.clone();
        assert!(validate_candidate_request(&scanned, &same_id, 2_000).is_err());

        let mut missing_source = request.clone();
        missing_source
            .candidates
            .retain(|candidate| candidate.id != scanned.id);
        assert!(validate_candidate_request(&scanned, &missing_source, 2_000).is_err());

        let mut wrong_timestamp = request.clone();
        wrong_timestamp.as_of_ms += 1;
        assert!(validate_candidate_request(&scanned, &wrong_timestamp, 2_000).is_err());

        let mut wrong_namespace = request;
        wrong_namespace.proposed_memory.namespace =
            MemoryNamespace::agent("different-agent").unwrap();
        assert!(validate_candidate_request(&scanned, &wrong_namespace, 2_000).is_err());
    }

    #[test]
    fn validates_schedule_lease_and_checkpoint_invariants() {
        let schedule = test_schedule();
        assert!(schedule.validate().is_ok());

        let lease = MemoryMaintenanceLease {
            schedule_id: schedule.id.clone(),
            run_id: "test-run".into(),
            owner_id: "worker-a".into(),
            fencing_token: 1,
            acquired_at_ms: 1_000,
            expires_at_ms: 11_000,
        };
        assert!(lease.validate().is_ok());
        assert!(lease.is_active_at(10_999));
        assert!(!lease.is_active_at(11_000));

        let checkpoint = MemoryMaintenanceCheckpoint {
            lease,
            scheduled_for_ms: 1_000,
            started_at_ms: 1_000,
            cursor_after: Some(MemoryId::new("memory-a").unwrap()),
            processed_count: 3,
            proposals_persisted: 1,
            skipped_without_duplicates: 2,
            skipped_with_insufficient_sources: 0,
            attempt_count: 1,
        };
        assert!(checkpoint.validate().is_ok());
        let mut invalid = checkpoint;
        invalid.processed_count = 2;
        assert!(invalid.validate().is_err());
    }

    #[tokio::test]
    async fn scheduler_scans_multiple_pages_and_renews_lease_until_completion() {
        let store = Arc::new(RecordingMaintenanceStore::default());
        store.create_schedule(test_schedule()).await.unwrap();
        let scan_store = Arc::new(OrderedScanStore {
            records: vec![
                test_memory("memory-a"),
                test_memory("memory-b"),
                test_memory("memory-c"),
                test_memory("memory-d"),
                test_memory("memory-e"),
            ],
        });
        let review_engine = MemoryReviewEngine::new(Arc::new(UnusedReviewStore));
        let workflow = MemoryConsolidationWorkflow::new(review_engine);
        let clock = Arc::new(AdvancingClock::new(2_000, 1_500));
        let scheduler = MemoryMaintenanceScheduler::with_clock(
            store.clone(),
            scan_store,
            Arc::new(NoCandidateSource),
            workflow,
            clock,
        );

        let report = scheduler
            .tick(test_schedule().id, "worker-a".into(), 1_000)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(report.processed_count, 5);
        assert_eq!(report.proposals_persisted, 0);
        assert_eq!(report.skipped_without_duplicates, 5);
        assert_eq!(report.attempt_count, 1);
        assert_eq!(store.renewals.load(Ordering::SeqCst), 15);
        assert!(*store.completed.lock().await);
        let checkpoint = store.checkpoint.lock().await.clone().unwrap();
        assert_eq!(checkpoint.cursor_after.unwrap().as_str(), "memory-e");
    }

    #[test]
    fn system_clock_returns_a_non_negative_unix_timestamp() {
        assert!(SystemMemoryMaintenanceClock.now_ms().unwrap() >= 0);
    }
}
