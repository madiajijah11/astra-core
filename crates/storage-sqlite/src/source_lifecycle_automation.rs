//! SQLite checkpoint, reminder-outbox, and acknowledgement storage for lifecycle automation.

use crate::SqliteSessionStore;
use anyhow::{bail, Context, Result};
use astra_core::{
    AcknowledgeMemoryLifecycleReminderRequest, MemoryLifecycleAutomationCheckpoint,
    MemoryLifecycleAutomationStore, MemoryLifecycleReminder,
    MemoryLifecycleReminderAcknowledgement, MemoryLifecycleReminderId,
    MemoryLifecycleReminderQuery, MemoryLifecycleReminderRecord, MemoryMaintenanceLease,
};
use sqlx::{sqlite::SqliteRow, Row};

async fn ensure_active_maintenance_lease(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    lease: &MemoryMaintenanceLease,
    now_ms: i64,
) -> Result<()> {
    lease.validate()?;
    if !lease.is_active_at(now_ms) {
        bail!("memory lifecycle automation maintenance lease is not active");
    }
    let row = sqlx::query(
        "SELECT schedule_id, status, fencing_token, lease_owner_id, lease_expires_at_ms
         FROM memory_maintenance_runs WHERE run_id = ?1",
    )
    .bind(&lease.run_id)
    .fetch_optional(&mut **transaction)
    .await?
    .context("memory lifecycle automation parent maintenance run does not exist")?;
    if row.try_get::<String, _>("schedule_id")? != lease.schedule_id.as_str()
        || row.try_get::<String, _>("status")? != "running"
        || row.try_get::<i64, _>("fencing_token")? != i64::try_from(lease.fencing_token)?
        || row
            .try_get::<Option<String>, _>("lease_owner_id")?
            .as_deref()
            != Some(lease.owner_id.as_str())
        || row
            .try_get::<Option<i64>, _>("lease_expires_at_ms")?
            .is_none_or(|expires_at| expires_at <= now_ms)
    {
        bail!("memory lifecycle automation lost the parent maintenance fencing token");
    }
    Ok(())
}

fn checkpoint_from_row(
    row: &SqliteRow,
    lease: MemoryMaintenanceLease,
) -> Result<MemoryLifecycleAutomationCheckpoint> {
    let checkpoint = MemoryLifecycleAutomationCheckpoint {
        lease,
        scheduled_for_ms: row.try_get("scheduled_for_ms")?,
        source_cursor_after: row.try_get("source_cursor_after")?,
        sources_scanned: u64::try_from(row.try_get::<i64, _>("sources_scanned")?)?,
        cases_opened: u64::try_from(row.try_get::<i64, _>("cases_opened")?)?,
        reminders_queued: u64::try_from(row.try_get::<i64, _>("reminders_queued")?)?,
        completed: row.try_get::<i64, _>("completed")? == 1,
        updated_at_ms: row.try_get("updated_at_ms")?,
    };
    checkpoint.validate()?;
    Ok(checkpoint)
}

fn reminder_from_row(row: &SqliteRow) -> Result<MemoryLifecycleReminder> {
    let reminder = MemoryLifecycleReminder {
        id: MemoryLifecycleReminderId::new(row.try_get::<String, _>("reminder_id")?)?,
        case_id: astra_core::MemoryLifecycleCaseId::new(row.try_get::<String, _>("case_id")?)?,
        source_key: row.try_get("source_key")?,
        pending_items: u32::try_from(row.try_get::<i64, _>("pending_items")?)?,
        window_start_ms: row.try_get("window_start_ms")?,
        queued_at_ms: row.try_get("queued_at_ms")?,
    };
    reminder.validate()?;
    Ok(reminder)
}

fn acknowledgement_from_row(row: &SqliteRow) -> Result<MemoryLifecycleReminderAcknowledgement> {
    let value = MemoryLifecycleReminderAcknowledgement {
        reminder_id: MemoryLifecycleReminderId::new(row.try_get::<String, _>("reminder_id")?)?,
        actor_id: row.try_get("actor_id")?,
        reason: row.try_get("reason")?,
        acknowledged_at_ms: row.try_get("acknowledged_at_ms")?,
    };
    value.validate()?;
    Ok(value)
}

#[async_trait::async_trait]
impl MemoryLifecycleAutomationStore for SqliteSessionStore {
    async fn claim_lifecycle_automation_checkpoint(
        &self,
        lease: MemoryMaintenanceLease,
        scheduled_for_ms: i64,
        now_ms: i64,
    ) -> Result<MemoryLifecycleAutomationCheckpoint> {
        lease.validate()?;
        if scheduled_for_ms < 0 || now_ms < scheduled_for_ms || !lease.is_active_at(now_ms) {
            bail!("memory lifecycle automation checkpoint timestamps are invalid");
        }
        let mut transaction = self.pool.begin().await?;
        ensure_active_maintenance_lease(&mut transaction, &lease, now_ms).await?;

        sqlx::query(
            "INSERT INTO memory_lifecycle_automation_checkpoints (
                run_id, schedule_id, scheduled_for_ms, source_cursor_after,
                sources_scanned, cases_opened, reminders_queued, completed, updated_at_ms
             ) VALUES (?1, ?2, ?3, NULL, 0, 0, 0, 0, ?4)
             ON CONFLICT(run_id) DO NOTHING",
        )
        .bind(&lease.run_id)
        .bind(lease.schedule_id.as_str())
        .bind(scheduled_for_ms)
        .bind(now_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to initialize lifecycle automation checkpoint")?;

        let row = sqlx::query(
            "SELECT schedule_id, scheduled_for_ms, source_cursor_after,
                    sources_scanned, cases_opened, reminders_queued, completed, updated_at_ms
             FROM memory_lifecycle_automation_checkpoints WHERE run_id = ?1",
        )
        .bind(&lease.run_id)
        .fetch_one(&mut *transaction)
        .await?;
        if row.try_get::<String, _>("schedule_id")? != lease.schedule_id.as_str()
            || row.try_get::<i64, _>("scheduled_for_ms")? != scheduled_for_ms
        {
            bail!("lifecycle automation run ID is already bound to a different schedule snapshot");
        }
        let checkpoint = checkpoint_from_row(&row, lease)?;
        transaction.commit().await?;
        Ok(checkpoint)
    }

    async fn advance_lifecycle_automation_checkpoint(
        &self,
        checkpoint: MemoryLifecycleAutomationCheckpoint,
    ) -> Result<MemoryLifecycleAutomationCheckpoint> {
        checkpoint.validate()?;
        let mut transaction = self.pool.begin().await?;
        ensure_active_maintenance_lease(
            &mut transaction,
            &checkpoint.lease,
            checkpoint.updated_at_ms,
        )
        .await?;
        let row = sqlx::query(
            "SELECT schedule_id, scheduled_for_ms, source_cursor_after,
                    sources_scanned, cases_opened, reminders_queued, completed, updated_at_ms
             FROM memory_lifecycle_automation_checkpoints WHERE run_id = ?1",
        )
        .bind(&checkpoint.lease.run_id)
        .fetch_optional(&mut *transaction)
        .await?
        .context("memory lifecycle automation checkpoint does not exist")?;
        let saved = checkpoint_from_row(&row, checkpoint.lease.clone())?;
        if saved.completed
            || saved.scheduled_for_ms != checkpoint.scheduled_for_ms
            || checkpoint.sources_scanned < saved.sources_scanned
            || checkpoint.cases_opened < saved.cases_opened
            || checkpoint.reminders_queued < saved.reminders_queued
            || checkpoint.updated_at_ms < saved.updated_at_ms
            || checkpoint
                .source_cursor_after
                .as_ref()
                .zip(saved.source_cursor_after.as_ref())
                .is_some_and(|(next, previous)| next <= previous)
        {
            bail!("memory lifecycle automation checkpoint cannot regress or change run identity");
        }
        let updated = sqlx::query(
            "UPDATE memory_lifecycle_automation_checkpoints
             SET source_cursor_after = ?2, sources_scanned = ?3,
                 cases_opened = ?4, reminders_queued = ?5, updated_at_ms = ?6
             WHERE run_id = ?1 AND completed = 0",
        )
        .bind(&checkpoint.lease.run_id)
        .bind(&checkpoint.source_cursor_after)
        .bind(i64::try_from(checkpoint.sources_scanned)?)
        .bind(i64::try_from(checkpoint.cases_opened)?)
        .bind(i64::try_from(checkpoint.reminders_queued)?)
        .bind(checkpoint.updated_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to save lifecycle automation checkpoint")?;
        if updated.rows_affected() != 1 {
            bail!("memory lifecycle automation checkpoint changed concurrently");
        }
        transaction.commit().await?;
        Ok(checkpoint)
    }

    async fn complete_lifecycle_automation_checkpoint(
        &self,
        lease: MemoryMaintenanceLease,
        completed_at_ms: i64,
    ) -> Result<()> {
        let mut transaction = self.pool.begin().await?;
        ensure_active_maintenance_lease(&mut transaction, &lease, completed_at_ms).await?;
        let updated = sqlx::query(
            "UPDATE memory_lifecycle_automation_checkpoints
             SET completed = 1, updated_at_ms = ?2
             WHERE run_id = ?1 AND completed = 0",
        )
        .bind(&lease.run_id)
        .bind(completed_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to complete lifecycle automation checkpoint")?;
        if updated.rows_affected() != 1 {
            let already_completed: i64 = sqlx::query_scalar(
                "SELECT completed FROM memory_lifecycle_automation_checkpoints WHERE run_id = ?1",
            )
            .bind(&lease.run_id)
            .fetch_optional(&mut *transaction)
            .await?
            .unwrap_or(0);
            if already_completed != 1 {
                bail!("lifecycle automation checkpoint could not be completed");
            }
        }
        transaction.commit().await?;
        Ok(())
    }

    async fn enqueue_lifecycle_reminder(
        &self,
        lease: MemoryMaintenanceLease,
        reminder: MemoryLifecycleReminder,
        now_ms: i64,
    ) -> Result<Option<MemoryLifecycleReminder>> {
        reminder.validate()?;
        let mut transaction = self.pool.begin().await?;
        ensure_active_maintenance_lease(&mut transaction, &lease, now_ms).await?;
        if let Some(existing) = sqlx::query(
            "SELECT * FROM memory_lifecycle_review_reminders
             WHERE case_id = ?1 AND window_start_ms = ?2",
        )
        .bind(reminder.case_id.as_str())
        .bind(reminder.window_start_ms)
        .fetch_optional(&mut *transaction)
        .await?
        {
            let existing = reminder_from_row(&existing)?;
            if existing.id != reminder.id || existing.source_key != reminder.source_key {
                bail!("lifecycle reminder window is already bound to a different snapshot");
            }
            transaction.commit().await?;
            return Ok(None);
        }

        let case = sqlx::query(
            "SELECT c.source_key,
                    (SELECT COUNT(*) FROM memory_lifecycle_case_items i
                     LEFT JOIN memory_lifecycle_decisions d
                       ON d.case_id = i.case_id AND d.source_fingerprint = i.source_fingerprint
                     WHERE i.case_id = c.case_id AND d.case_id IS NULL) AS pending_items
             FROM memory_lifecycle_cases c WHERE c.case_id = ?1",
        )
        .bind(reminder.case_id.as_str())
        .fetch_optional(&mut *transaction)
        .await?
        .context("lifecycle reminder case does not exist")?;
        if case.try_get::<String, _>("source_key")? != reminder.source_key
            || u32::try_from(case.try_get::<i64, _>("pending_items")?)? != reminder.pending_items
            || reminder.pending_items == 0
        {
            bail!("lifecycle reminder does not match the current pending case snapshot");
        }

        let result = sqlx::query(
            "INSERT INTO memory_lifecycle_review_reminders (
                reminder_id, case_id, source_key, pending_items,
                window_start_ms, queued_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(case_id, window_start_ms) DO NOTHING",
        )
        .bind(reminder.id.as_str())
        .bind(reminder.case_id.as_str())
        .bind(&reminder.source_key)
        .bind(i64::from(reminder.pending_items))
        .bind(reminder.window_start_ms)
        .bind(reminder.queued_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to enqueue lifecycle review reminder")?;
        if result.rows_affected() == 0 {
            let existing = sqlx::query(
                "SELECT * FROM memory_lifecycle_review_reminders
                 WHERE case_id = ?1 AND window_start_ms = ?2",
            )
            .bind(reminder.case_id.as_str())
            .bind(reminder.window_start_ms)
            .fetch_one(&mut *transaction)
            .await?;
            let existing = reminder_from_row(&existing)?;
            if existing.id != reminder.id || existing.pending_items != reminder.pending_items {
                bail!("lifecycle reminder window is already bound to a different snapshot");
            }
            transaction.commit().await?;
            return Ok(None);
        }
        transaction.commit().await?;
        Ok(Some(reminder))
    }

    async fn list_lifecycle_reminders(
        &self,
        query: MemoryLifecycleReminderQuery,
    ) -> Result<Vec<MemoryLifecycleReminderRecord>> {
        query.validate()?;
        let rows = sqlx::query(
            "SELECT r.*, a.actor_id, a.reason, a.acknowledged_at_ms
             FROM memory_lifecycle_review_reminders r
             LEFT JOIN memory_lifecycle_review_reminder_acks a
               ON a.reminder_id = r.reminder_id
             WHERE (?1 IS NULL OR r.source_key = ?1)
               AND (?2 = 1 OR a.reminder_id IS NULL)
             ORDER BY r.queued_at_ms DESC, r.reminder_id DESC LIMIT ?3",
        )
        .bind(query.source_key)
        .bind(i64::from(query.include_acknowledged))
        .bind(i64::from(query.limit))
        .fetch_all(&self.pool)
        .await?;
        let mut reminders = Vec::with_capacity(rows.len());
        for row in rows {
            let reminder = reminder_from_row(&row)?;
            let acknowledgement = match row.try_get::<Option<String>, _>("actor_id")? {
                Some(actor_id) => {
                    let value = MemoryLifecycleReminderAcknowledgement {
                        reminder_id: reminder.id.clone(),
                        actor_id,
                        reason: row.try_get("reason")?,
                        acknowledged_at_ms: row.try_get("acknowledged_at_ms")?,
                    };
                    value.validate()?;
                    Some(value)
                }
                None => None,
            };
            reminders.push(MemoryLifecycleReminderRecord {
                reminder,
                acknowledgement,
            });
        }
        Ok(reminders)
    }

    async fn acknowledge_lifecycle_reminder(
        &self,
        request: AcknowledgeMemoryLifecycleReminderRequest,
    ) -> Result<MemoryLifecycleReminderAcknowledgement> {
        request.validate()?;
        let mut transaction = self.pool.begin().await?;
        let reminder = sqlx::query(
            "SELECT queued_at_ms FROM memory_lifecycle_review_reminders WHERE reminder_id = ?1",
        )
        .bind(request.reminder_id.as_str())
        .fetch_optional(&mut *transaction)
        .await?
        .context("lifecycle reminder does not exist")?;
        if request.acknowledged_at_ms < reminder.try_get::<i64, _>("queued_at_ms")? {
            bail!("lifecycle reminder acknowledgement precedes its queue timestamp");
        }

        if let Some(row) = sqlx::query(
            "SELECT * FROM memory_lifecycle_review_reminder_acks WHERE reminder_id = ?1",
        )
        .bind(request.reminder_id.as_str())
        .fetch_optional(&mut *transaction)
        .await?
        {
            let existing = acknowledgement_from_row(&row)?;
            if existing.actor_id != request.actor_id || existing.reason != request.reason {
                bail!("lifecycle reminder acknowledgement is immutable");
            }
            transaction.commit().await?;
            return Ok(existing);
        }

        let acknowledgement = MemoryLifecycleReminderAcknowledgement {
            reminder_id: request.reminder_id,
            actor_id: request.actor_id,
            reason: request.reason,
            acknowledged_at_ms: request.acknowledged_at_ms,
        };
        acknowledgement.validate()?;
        sqlx::query(
            "INSERT INTO memory_lifecycle_review_reminder_acks (
                reminder_id, actor_id, reason, acknowledged_at_ms
             ) VALUES (?1, ?2, ?3, ?4)",
        )
        .bind(acknowledgement.reminder_id.as_str())
        .bind(&acknowledgement.actor_id)
        .bind(&acknowledgement.reason)
        .bind(acknowledgement.acknowledged_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to acknowledge lifecycle review reminder")?;
        transaction.commit().await?;
        Ok(acknowledgement)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_core::{
        MemoryEngine, MemoryKind, MemoryLifecycleAutomationScheduler, MemoryLifecycleReminderQuery,
        MemoryMaintenanceClock, MemoryMaintenanceSchedule, MemoryMaintenanceScheduleId,
        MemoryMaintenanceStore, MemoryNamespace, MemoryOrigin, MemoryProvenance,
        MemorySourceGovernanceEngine, MemorySourceGovernanceStore, MemorySourceLifecycleEngine,
        MemorySourceLifecycleStore, MemorySourceLineageEngine, MemorySourceLineageStore,
        MemorySourceTrust, MemoryStore, NewMemory, RegisterMemorySourceRequest,
        SetMemorySourceRetentionPolicyRequest, SetMemorySourceTrustRequest,
    };
    use std::sync::Arc;
    use tempfile::TempDir;

    struct FixedClock(i64);

    impl MemoryMaintenanceClock for FixedClock {
        fn now_ms(&self) -> Result<i64> {
            Ok(self.0)
        }
    }

    async fn open_store(directory: &TempDir) -> Arc<SqliteSessionStore> {
        Arc::new(
            SqliteSessionStore::open(crate::SqliteStoreOptions::new(
                directory.path().join("lifecycle-automation.sqlite"),
            ))
            .await
            .unwrap(),
        )
    }

    fn schedule() -> MemoryMaintenanceSchedule {
        MemoryMaintenanceSchedule {
            id: MemoryMaintenanceScheduleId::new("lifecycle-automation-test").unwrap(),
            enabled: true,
            interval_ms: 60_000,
            batch_size: 10,
            max_candidates_per_memory: 10,
            max_sources_per_plan: 3,
            lease_ttl_ms: 60_000,
            max_attempts: 3,
            next_run_at_ms: 2_000,
            created_at_ms: 1_000,
            version: 1,
        }
    }

    async fn prepare_blocked_source(store: &Arc<SqliteSessionStore>) {
        MemorySourceGovernanceStore::register_memory_source(
            store.as_ref(),
            RegisterMemorySourceRequest {
                source_key: "obsidian-main".into(),
                label: "Main Obsidian vault".into(),
                actor_id: "operator".into(),
                reason: "automation integration test".into(),
                registered_at_ms: 1_000,
            },
        )
        .await
        .unwrap();

        MemorySourceLifecycleStore::set_source_retention_policy(
            store.as_ref(),
            astra_core::SetMemorySourceRetentionPolicyRequest {
                source_key: "obsidian-main".into(),
                retention_ms: Some(1_000),
                review_on_block: true,
                expected_version: None,
                actor_id: "operator".into(),
                reason: "test retention".into(),
                updated_at_ms: 1_100,
            },
        )
        .await
        .unwrap();

        MemoryStore::create_memory(
            store.as_ref(),
            NewMemory {
                id: astra_core::MemoryId::new("automation-memory").unwrap(),
                namespace: MemoryNamespace::agent("assistant").unwrap(),
                kind: MemoryKind::Fact,
                title: Some("Imported fact".into()),
                content: "A source-controlled fact.".into(),
                tags: vec!["imported".into()],
                provenance: MemoryProvenance {
                    origin: MemoryOrigin::Imported,
                    reference: Some("astra-import:obsidian-main:note-1".into()),
                },
                confidence: 90,
                importance: 3,
                created_at_ms: 1_000,
                expires_at_ms: None,
            },
        )
        .await
        .unwrap();

        MemorySourceLineageStore::record_memory_source_lineage(
            store.as_ref(),
            astra_core::MemorySourceLineageRecord {
                source_key: "obsidian-main".into(),
                batch_id: None,
                source_fingerprint: format!("srcm-{}", "b".repeat(64)),
                target: astra_core::MemorySourceLineageTarget::Memory(
                    astra_core::MemoryId::new("automation-memory").unwrap(),
                ),
                outcome: astra_core::MemorySourceLineageOutcome::Created,
                recorded_at_ms: 1_200,
            },
        )
        .await
        .unwrap();

        MemorySourceGovernanceStore::set_memory_source_trust(
            store.as_ref(),
            SetMemorySourceTrustRequest {
                source_key: "obsidian-main".into(),
                expected_version: 1,
                trust: MemorySourceTrust::Blocked,
                actor_id: "operator".into(),
                reason: "source token revoked".into(),
                changed_at_ms: 1_500,
            },
        )
        .await
        .unwrap();
    }

    fn lifecycle_scheduler(store: Arc<SqliteSessionStore>) -> MemoryLifecycleAutomationScheduler {
        let maintenance_store: Arc<dyn MemoryMaintenanceStore> = store.clone();
        let automation_store: Arc<dyn MemoryLifecycleAutomationStore> = store.clone();
        let governance_store: Arc<dyn MemorySourceGovernanceStore> = store.clone();
        let lifecycle_store: Arc<dyn MemorySourceLifecycleStore> = store.clone();
        let lineage_store: Arc<dyn MemorySourceLineageStore> = store.clone();
        let memory_store: Arc<dyn MemoryStore> = store.clone();

        let governance = MemorySourceGovernanceEngine::new(governance_store);
        let lifecycle = MemorySourceLifecycleEngine::new(
            lifecycle_store,
            governance.clone(),
            MemorySourceLineageEngine::new(lineage_store),
            MemoryEngine::new(memory_store),
        );
        MemoryLifecycleAutomationScheduler::with_clock(
            maintenance_store,
            automation_store,
            governance,
            lifecycle,
            Arc::new(FixedClock(2_000)),
            60_000,
            99,
        )
        .unwrap()
    }

    async fn claimed_parent_run(
        store: &Arc<SqliteSessionStore>,
    ) -> astra_core::MemoryMaintenanceCheckpoint {
        let schedule = MemoryMaintenanceStore::create_schedule(store.as_ref(), schedule())
            .await
            .unwrap();
        MemoryMaintenanceStore::claim_due_run(
            store.as_ref(),
            schedule.id,
            "automation-worker".into(),
            2_000,
        )
        .await
        .unwrap()
        .unwrap()
    }

    #[tokio::test]
    async fn lifecycle_automation_checkpoint_is_durable_and_resumes_after_source_cursor() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let parent = claimed_parent_run(&store).await;

        let checkpoint = store
            .claim_lifecycle_automation_checkpoint(parent.lease.clone(), 2_000, 2_000)
            .await
            .unwrap();
        assert_eq!(checkpoint.sources_scanned, 0);
        let advanced = store
            .advance_lifecycle_automation_checkpoint(MemoryLifecycleAutomationCheckpoint {
                source_cursor_after: Some("obsidian-main".into()),
                sources_scanned: 1,
                updated_at_ms: 2_100,
                ..checkpoint.clone()
            })
            .await
            .unwrap();
        assert_eq!(
            advanced.source_cursor_after.as_deref(),
            Some("obsidian-main")
        );

        store
            .complete_lifecycle_automation_checkpoint(parent.lease.clone(), 2_200)
            .await
            .unwrap();
        let resumed = store
            .claim_lifecycle_automation_checkpoint(parent.lease, 2_000, 2_300)
            .await
            .unwrap();
        assert!(resumed.completed);
        assert_eq!(resumed.sources_scanned, 1);
        assert_eq!(
            resumed.source_cursor_after.as_deref(),
            Some("obsidian-main")
        );
        store.close().await;
    }

    #[tokio::test]
    async fn blocked_source_automation_opens_one_review_and_queues_an_acknowledgeable_reminder() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        prepare_blocked_source(&store).await;
        let parent = claimed_parent_run(&store).await;
        let scheduler = lifecycle_scheduler(store.clone());

        let first = scheduler
            .tick(parent.lease.clone(), parent.started_at_ms)
            .await
            .unwrap();
        assert_eq!(first.sources_scanned, 1);
        assert_eq!(first.cases_opened, 1);
        assert_eq!(first.reminders_queued, 1);

        let governance_store: Arc<dyn MemorySourceGovernanceStore> = store.clone();
        let lifecycle_store: Arc<dyn MemorySourceLifecycleStore> = store.clone();
        let lineage_store: Arc<dyn MemorySourceLineageStore> = store.clone();
        let memory_store: Arc<dyn MemoryStore> = store.clone();
        let lifecycle = MemorySourceLifecycleEngine::new(
            lifecycle_store,
            MemorySourceGovernanceEngine::new(governance_store),
            MemorySourceLineageEngine::new(lineage_store),
            MemoryEngine::new(memory_store),
        );
        let cases = lifecycle
            .list_cases(astra_core::MemoryLifecycleCaseListQuery {
                source_key: "obsidian-main".into(),
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(cases.len(), 1);
        assert_eq!(cases[0].pending_count(), 1);

        let memory = MemoryStore::get_memory(
            store.as_ref(),
            astra_core::MemoryId::new("automation-memory").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(memory.status, astra_core::MemoryStatus::Active);

        let second = scheduler
            .tick(parent.lease.clone(), parent.started_at_ms)
            .await
            .unwrap();
        assert_eq!(second.cases_opened, 1);
        assert_eq!(second.reminders_queued, 1);

        let pending = store
            .list_lifecycle_reminders(MemoryLifecycleReminderQuery {
                source_key: Some("obsidian-main".into()),
                include_acknowledged: false,
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        let reminder_id = pending[0].reminder.id.clone();
        assert!(store
            .enqueue_lifecycle_reminder(
                parent.lease.clone(),
                pending[0].reminder.clone(),
                parent.lease.expires_at_ms,
            )
            .await
            .is_err());
        let acknowledgement = store
            .acknowledge_lifecycle_reminder(AcknowledgeMemoryLifecycleReminderRequest {
                reminder_id: reminder_id.clone(),
                actor_id: "reviewer".into(),
                reason: "review task seen".into(),
                acknowledged_at_ms: 2_500,
            })
            .await
            .unwrap();
        assert_eq!(acknowledgement.reminder_id, reminder_id);

        let pending_after_ack = store
            .list_lifecycle_reminders(MemoryLifecycleReminderQuery {
                source_key: None,
                include_acknowledged: false,
                limit: 10,
            })
            .await
            .unwrap();
        assert!(pending_after_ack.is_empty());

        let history = store
            .list_lifecycle_reminders(MemoryLifecycleReminderQuery {
                source_key: None,
                include_acknowledged: true,
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].acknowledgement, Some(acknowledgement));

        assert!(
            sqlx::query("UPDATE memory_lifecycle_review_reminders SET pending_items = 2")
                .execute(&store.pool)
                .await
                .is_err()
        );
        assert!(
            sqlx::query("DELETE FROM memory_lifecycle_review_reminder_acks")
                .execute(&store.pool)
                .await
                .is_err()
        );
        store.close().await;
    }
}
