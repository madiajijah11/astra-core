//! Lease-fenced lifecycle review automation built on the native maintenance run.
//!
//! Automation opens review cases and queues durable reminder outbox entries.
//! It never decides Retain/Archive and never mutates a memory record.

use crate::{
    MemoryLifecycleCase, MemoryLifecycleCaseListQuery, MemoryLifecycleTrigger,
    MemoryMaintenanceClock, MemoryMaintenanceLease, MemoryMaintenanceStore,
    MemorySourceGovernanceEngine, MemorySourceLifecycleEngine, MemorySourceListQuery,
    MemorySourceRecord, MemorySourceTrust, MAX_MEMORY_SOURCE_LIFECYCLE_CASES,
    MAX_MEMORY_SOURCE_RESULTS,
};
use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, fmt, sync::Arc};

pub const MAX_MEMORY_LIFECYCLE_REMINDERS: u32 = 100;
const MAX_REMINDER_INTERVAL_MS: i64 = 365 * 24 * 60 * 60 * 1_000;
const MAX_AUTOMATION_SOURCES: u32 = MAX_MEMORY_SOURCE_RESULTS - 1;
const MAX_ACTOR_CHARS: usize = 128;
const MAX_REASON_CHARS: usize = 1_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryLifecycleAutomationCheckpoint {
    pub lease: MemoryMaintenanceLease,
    pub scheduled_for_ms: i64,
    pub source_cursor_after: Option<String>,
    pub sources_scanned: u64,
    pub cases_opened: u64,
    pub reminders_queued: u64,
    pub completed: bool,
    pub updated_at_ms: i64,
}

impl MemoryLifecycleAutomationCheckpoint {
    pub fn validate(&self) -> Result<()> {
        self.lease.validate()?;
        if self.scheduled_for_ms < 0
            || self.updated_at_ms < self.scheduled_for_ms
            || self.sources_scanned > i64::MAX as u64
            || self.cases_opened > self.sources_scanned
            || self.reminders_queued > i64::MAX as u64
        {
            bail!("memory_lifecycle_automation checkpoint is invalid");
        }
        if let Some(cursor) = &self.source_cursor_after {
            validate_source_key(cursor)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryLifecycleAutomationReport {
    pub lease: MemoryMaintenanceLease,
    pub run_id: String,
    pub sources_scanned: u64,
    pub cases_opened: u64,
    pub reminders_queued: u64,
    pub resumed_after_source: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MemoryLifecycleReminderId(String);

impl MemoryLifecycleReminderId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        if value.len() != 68
            || !value.starts_with("lrm-")
            || !value[4..]
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            bail!("memory_lifecycle_reminder.id is invalid");
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for MemoryLifecycleReminderId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryLifecycleReminder {
    pub id: MemoryLifecycleReminderId,
    pub case_id: crate::MemoryLifecycleCaseId,
    pub source_key: String,
    pub pending_items: u32,
    pub window_start_ms: i64,
    pub queued_at_ms: i64,
}

impl MemoryLifecycleReminder {
    pub fn validate(&self) -> Result<()> {
        MemoryLifecycleReminderId::new(self.id.as_str())?;
        crate::MemoryLifecycleCaseId::new(self.case_id.as_str())?;
        validate_source_key(&self.source_key)?;
        if self.pending_items == 0
            || self.pending_items > MAX_MEMORY_SOURCE_LIFECYCLE_CASES
            || self.window_start_ms < 0
            || self.queued_at_ms < self.window_start_ms
        {
            bail!("memory_lifecycle_reminder fields are invalid");
        }
        let expected = derive_reminder_id(&self.case_id, self.window_start_ms)?;
        if expected != self.id {
            bail!("memory_lifecycle_reminder ID does not match its case and window");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryLifecycleReminderAcknowledgement {
    pub reminder_id: MemoryLifecycleReminderId,
    pub actor_id: String,
    pub reason: String,
    pub acknowledged_at_ms: i64,
}

impl MemoryLifecycleReminderAcknowledgement {
    pub fn validate(&self) -> Result<()> {
        MemoryLifecycleReminderId::new(self.reminder_id.as_str())?;
        validate_text(&self.actor_id, "memory_lifecycle_reminder.actor_id", MAX_ACTOR_CHARS)?;
        validate_text(&self.reason, "memory_lifecycle_reminder.reason", MAX_REASON_CHARS)?;
        if self.acknowledged_at_ms < 0 {
            bail!("memory_lifecycle_reminder.acknowledged_at_ms must not be negative");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryLifecycleReminderRecord {
    pub reminder: MemoryLifecycleReminder,
    pub acknowledgement: Option<MemoryLifecycleReminderAcknowledgement>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryLifecycleReminderQuery {
    pub source_key: Option<String>,
    pub include_acknowledged: bool,
    pub limit: u32,
}

impl MemoryLifecycleReminderQuery {
    pub fn validate(&self) -> Result<()> {
        if let Some(source_key) = &self.source_key {
            validate_source_key(source_key)?;
        }
        if !(1..=MAX_MEMORY_LIFECYCLE_REMINDERS).contains(&self.limit) {
            bail!(
                "memory_lifecycle_reminder.limit must be between 1 and {MAX_MEMORY_LIFECYCLE_REMINDERS}"
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcknowledgeMemoryLifecycleReminderRequest {
    pub reminder_id: MemoryLifecycleReminderId,
    pub actor_id: String,
    pub reason: String,
    pub acknowledged_at_ms: i64,
}

impl AcknowledgeMemoryLifecycleReminderRequest {
    pub fn validate(&self) -> Result<()> {
        MemoryLifecycleReminderAcknowledgement {
            reminder_id: self.reminder_id.clone(),
            actor_id: self.actor_id.clone(),
            reason: self.reason.clone(),
            acknowledged_at_ms: self.acknowledged_at_ms,
        }
        .validate()
    }
}

#[async_trait]
pub trait MemoryLifecycleAutomationStore: Send + Sync {
    /// Creates the run checkpoint once, or rebinds it to the current valid
    /// fencing token after the maintenance lease has been reclaimed.
    async fn claim_lifecycle_automation_checkpoint(
        &self,
        lease: MemoryMaintenanceLease,
        scheduled_for_ms: i64,
        now_ms: i64,
    ) -> Result<MemoryLifecycleAutomationCheckpoint>;

    async fn advance_lifecycle_automation_checkpoint(
        &self,
        checkpoint: MemoryLifecycleAutomationCheckpoint,
    ) -> Result<MemoryLifecycleAutomationCheckpoint>;

    async fn complete_lifecycle_automation_checkpoint(
        &self,
        lease: MemoryMaintenanceLease,
        completed_at_ms: i64,
    ) -> Result<()>;

    /// Returns Some only when a new reminder row was inserted. Repeated
    /// attempts in the same case/window are idempotent.
    async fn enqueue_lifecycle_reminder(
        &self,
        lease: MemoryMaintenanceLease,
        reminder: MemoryLifecycleReminder,
        now_ms: i64,
    ) -> Result<Option<MemoryLifecycleReminder>>;

    async fn list_lifecycle_reminders(
        &self,
        query: MemoryLifecycleReminderQuery,
    ) -> Result<Vec<MemoryLifecycleReminderRecord>>;

    /// Acknowledgement is immutable and idempotent for the same actor/reason.
    async fn acknowledge_lifecycle_reminder(
        &self,
        request: AcknowledgeMemoryLifecycleReminderRequest,
    ) -> Result<MemoryLifecycleReminderAcknowledgement>;
}

pub struct MemoryLifecycleAutomationScheduler {
    maintenance_store: Arc<dyn MemoryMaintenanceStore>,
    store: Arc<dyn MemoryLifecycleAutomationStore>,
    governance: MemorySourceGovernanceEngine,
    lifecycle: MemorySourceLifecycleEngine,
    clock: Arc<dyn MemoryMaintenanceClock>,
    reminder_interval_ms: i64,
    max_sources_per_run: u32,
}

impl MemoryLifecycleAutomationScheduler {
    pub fn new(
        maintenance_store: Arc<dyn MemoryMaintenanceStore>,
        store: Arc<dyn MemoryLifecycleAutomationStore>,
        governance: MemorySourceGovernanceEngine,
        lifecycle: MemorySourceLifecycleEngine,
        reminder_interval_ms: i64,
        max_sources_per_run: u32,
    ) -> Result<Self> {
        Self::with_clock(
            maintenance_store,
            store,
            governance,
            lifecycle,
            Arc::new(crate::SystemMemoryMaintenanceClock),
            reminder_interval_ms,
            max_sources_per_run,
        )
    }

    pub fn with_clock(
        maintenance_store: Arc<dyn MemoryMaintenanceStore>,
        store: Arc<dyn MemoryLifecycleAutomationStore>,
        governance: MemorySourceGovernanceEngine,
        lifecycle: MemorySourceLifecycleEngine,
        clock: Arc<dyn MemoryMaintenanceClock>,
        reminder_interval_ms: i64,
        max_sources_per_run: u32,
    ) -> Result<Self> {
        if !(60_000..=MAX_REMINDER_INTERVAL_MS).contains(&reminder_interval_ms) {
            bail!("memory_lifecycle_automation.reminder_interval_ms is invalid");
        }
        if !(1..=MAX_AUTOMATION_SOURCES).contains(&max_sources_per_run) {
            bail!(
                "memory_lifecycle_automation.max_sources_per_run must be between 1 and {MAX_AUTOMATION_SOURCES}"
            );
        }
        Ok(Self {
            maintenance_store,
            store,
            governance,
            lifecycle,
            clock,
            reminder_interval_ms,
            max_sources_per_run,
        })
    }

    /// Execute the lifecycle phase under the active native-maintenance lease.
    /// The caller owns completion/failure of the parent maintenance run.
    pub async fn tick(
        &self,
        lease: MemoryMaintenanceLease,
        scheduled_for_ms: i64,
    ) -> Result<MemoryLifecycleAutomationReport> {
        lease.validate()?;
        if scheduled_for_ms < 0 {
            bail!("memory_lifecycle_automation.scheduled_for_ms must not be negative");
        }
        let mut now_ms = self.clock.now_ms()?.max(scheduled_for_ms);
        let mut active_lease = self
            .maintenance_store
            .renew_lease(lease, now_ms)
            .await
            .context("failed to renew maintenance lease before lifecycle automation")?;
        let mut checkpoint = self
            .store
            .claim_lifecycle_automation_checkpoint(
                active_lease.clone(),
                scheduled_for_ms,
                now_ms,
            )
            .await?;
        checkpoint.validate()?;
        if checkpoint.completed {
            return Ok(report_from_checkpoint(checkpoint, None));
        }
        let resumed_after_source = checkpoint.source_cursor_after.clone();

        let mut sources = self
            .governance
            .list(MemorySourceListQuery {
                limit: self.max_sources_per_run + 1,
            })
            .await?;
        if sources.len() > self.max_sources_per_run as usize {
            bail!(
                "registered source count exceeds lifecycle automation limit; increase max_sources_per_run before retrying"
            );
        }
        sources.sort_by(|left, right| left.source_key.cmp(&right.source_key));
        for pair in sources.windows(2) {
            if pair[0].source_key >= pair[1].source_key {
                bail!("source registry returned duplicate or unordered source keys");
            }
        }

        for source in sources {
            if checkpoint
                .source_cursor_after
                .as_deref()
                .is_some_and(|cursor| source.source_key.as_str() <= cursor)
            {
                continue;
            }
            now_ms = self.clock.now_ms()?;
            active_lease = self
                .maintenance_store
                .renew_lease(active_lease, now_ms)
                .await
                .context("maintenance lease was lost during lifecycle automation")?;

            self.process_source(
                &source,
                scheduled_for_ms,
                &mut active_lease,
                &mut checkpoint,
            )
            .await?;

            checkpoint.source_cursor_after = Some(source.source_key);
            checkpoint.sources_scanned = checkpoint
                .sources_scanned
                .checked_add(1)
                .context("lifecycle automation source counter overflow")?;
            checkpoint.lease = active_lease.clone();
            checkpoint.updated_at_ms = self.clock.now_ms()?.max(scheduled_for_ms);
            checkpoint = self
                .store
                .advance_lifecycle_automation_checkpoint(checkpoint)
                .await
                .context("failed to persist lifecycle automation checkpoint")?;
        }

        let completed_at_ms = self.clock.now_ms()?.max(scheduled_for_ms);
        active_lease = self
            .maintenance_store
            .renew_lease(active_lease, completed_at_ms)
            .await?;
        checkpoint.lease = active_lease.clone();
        self.store
            .complete_lifecycle_automation_checkpoint(active_lease, completed_at_ms)
            .await?;
        checkpoint.completed = true;
        checkpoint.updated_at_ms = completed_at_ms;
        Ok(report_from_checkpoint(checkpoint, resumed_after_source))
    }

    async fn process_source(
        &self,
        source: &MemorySourceRecord,
        scheduled_for_ms: i64,
        lease: &mut MemoryMaintenanceLease,
        checkpoint: &mut MemoryLifecycleAutomationCheckpoint,
    ) -> Result<()> {
        let Some(policy) = self.lifecycle.get_policy(&source.source_key).await? else {
            return Ok(());
        };
        let cases = self
            .lifecycle
            .list_cases(MemoryLifecycleCaseListQuery {
                source_key: source.source_key.clone(),
                limit: MAX_MEMORY_SOURCE_LIFECYCLE_CASES,
            })
            .await?;
        if cases.len() == MAX_MEMORY_SOURCE_LIFECYCLE_CASES as usize {
            bail!(
                "source lifecycle case history reached its automation read limit; review history before retrying"
            );
        }

        let mut excluded = BTreeSet::new();
        for case in &cases {
            for item in &case.items {
                excluded.insert(item.source_fingerprint.clone());
            }
            if case.pending_count() > 0 {
                let lease_now_ms = self.clock.now_ms()?;
                *lease = self
                    .maintenance_store
                    .renew_lease((*lease).clone(), lease_now_ms)
                    .await?;
                if let Some(reminder) = self
                    .queue_reminder((*lease).clone(), case, scheduled_for_ms, lease_now_ms)
                    .await?
                {
                    checkpoint.reminders_queued = checkpoint
                        .reminders_queued
                        .checked_add(1)
                        .context("lifecycle reminder counter overflow")?;
                    let _ = reminder;
                }
            }
        }

        let trigger = match source.trust {
            MemorySourceTrust::Blocked if policy.review_on_block => {
                Some(MemoryLifecycleTrigger::SourceBlocked)
            }
            MemorySourceTrust::Blocked => None,
            MemorySourceTrust::Untrusted | MemorySourceTrust::Trusted
                if policy.retention_ms.is_some() =>
            {
                Some(MemoryLifecycleTrigger::RetentionDue)
            }
            MemorySourceTrust::Untrusted | MemorySourceTrust::Trusted => None,
        };
        let Some(trigger) = trigger else {
            return Ok(());
        };

        let existing_run_case = cases.iter().any(|case| {
            case.manifest.trigger == trigger
                && case.manifest.source_trust_version == source.version
                && case.manifest.policy_version == policy.version
                && case.manifest.created_at_ms == scheduled_for_ms
        });
        if existing_run_case {
            checkpoint.cases_opened = checkpoint
                .cases_opened
                .checked_add(1)
                .context("lifecycle case counter overflow")?;
            return Ok(());
        }

        let lease_now_ms = self.clock.now_ms()?;
        *lease = self
            .maintenance_store
            .renew_lease((*lease).clone(), lease_now_ms)
            .await?;
        if let Some(case) = self
            .lifecycle
            .open_review_excluding(
                &source.source_key,
                trigger,
                scheduled_for_ms,
                &excluded,
            )
            .await?
        {
            checkpoint.cases_opened = checkpoint
                .cases_opened
                .checked_add(1)
                .context("lifecycle case counter overflow")?;
            if case.pending_count() > 0 {
                if self
                    .queue_reminder((*lease).clone(), &case, scheduled_for_ms, lease_now_ms)
                    .await?
                    .is_some()
                {
                    checkpoint.reminders_queued = checkpoint
                        .reminders_queued
                        .checked_add(1)
                        .context("lifecycle reminder counter overflow")?;
                }
            }
        }
        Ok(())
    }

    async fn queue_reminder(
        &self,
        lease: MemoryMaintenanceLease,
        case: &MemoryLifecycleCase,
        scheduled_for_ms: i64,
        queued_at_ms: i64,
    ) -> Result<Option<MemoryLifecycleReminder>> {
        if case.pending_count() == 0 {
            return Ok(None);
        }
        let window_start_ms = scheduled_for_ms
            .div_euclid(self.reminder_interval_ms)
            .checked_mul(self.reminder_interval_ms)
            .context("lifecycle reminder window overflow")?;
        let reminder = MemoryLifecycleReminder {
            id: derive_reminder_id(&case.manifest.id, window_start_ms)?,
            case_id: case.manifest.id.clone(),
            source_key: case.manifest.source_key.clone(),
            pending_items: u32::try_from(case.pending_count())?,
            window_start_ms,
            queued_at_ms: queued_at_ms.max(window_start_ms),
        };
        reminder.validate()?;
        self.store
            .enqueue_lifecycle_reminder(lease, reminder, queued_at_ms)
            .await
    }
}

fn report_from_checkpoint(
    checkpoint: MemoryLifecycleAutomationCheckpoint,
    resumed_after_source: Option<String>,
) -> MemoryLifecycleAutomationReport {
    MemoryLifecycleAutomationReport {
        lease: checkpoint.lease.clone(),
        run_id: checkpoint.lease.run_id,
        sources_scanned: checkpoint.sources_scanned,
        cases_opened: checkpoint.cases_opened,
        reminders_queued: checkpoint.reminders_queued,
        resumed_after_source,
    }
}

fn derive_reminder_id(
    case_id: &crate::MemoryLifecycleCaseId,
    window_start_ms: i64,
) -> Result<MemoryLifecycleReminderId> {
    let digest = Sha256::digest(
        serde_json::to_vec(&("astra-memory-lifecycle-reminder-v1", case_id.as_str(), window_start_ms))?,
    );
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        write!(&mut hex, "{byte:02x}")?;
    }
    MemoryLifecycleReminderId::new(format!("lrm-{hex}"))
}

fn validate_source_key(value: &str) -> Result<()> {
    if value.trim().is_empty()
        || value != value.trim()
        || value.chars().count() > 96
        || value.chars().any(char::is_control)
        || value.chars().any(|character| matches!(character, '/' | '\\' | ':'))
    {
        bail!("memory_lifecycle_automation.source_key is invalid");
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
