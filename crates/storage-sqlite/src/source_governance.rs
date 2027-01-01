//! SQLite persistence for the memory source trust registry.

use crate::SqliteSessionStore;
use anyhow::{bail, Context, Result};
use astra_core::{
    MemorySourceEventListQuery, MemorySourceGovernanceStore, MemorySourceListQuery,
    MemorySourceRecord, MemorySourceTrust, MemorySourceTrustEvent, RegisterMemorySourceRequest,
    SetMemorySourceTrustRequest,
};
use sqlx::{sqlite::SqliteRow, Row};

fn source_from_row(row: &SqliteRow) -> Result<MemorySourceRecord> {
    let record = MemorySourceRecord {
        source_key: row.try_get("source_key")?,
        label: row.try_get("label")?,
        trust: MemorySourceTrust::from_db_str(row.try_get::<String, _>("trust_status")?.as_str())?,
        registered_at_ms: row.try_get("registered_at_ms")?,
        updated_at_ms: row.try_get("updated_at_ms")?,
        updated_by: row.try_get("updated_by")?,
        decision_reason: row.try_get("decision_reason")?,
        version: u64::try_from(row.try_get::<i64, _>("version")?)?,
    };
    record.validate()?;
    Ok(record)
}

fn event_from_row(row: &SqliteRow) -> Result<MemorySourceTrustEvent> {
    let previous_trust = row
        .try_get::<Option<String>, _>("previous_trust_status")?
        .map(|value| MemorySourceTrust::from_db_str(&value))
        .transpose()?;
    let event = MemorySourceTrustEvent {
        source_key: row.try_get("source_key")?,
        version: u64::try_from(row.try_get::<i64, _>("version")?)?,
        previous_trust,
        trust: MemorySourceTrust::from_db_str(row.try_get::<String, _>("trust_status")?.as_str())?,
        actor_id: row.try_get("actor_id")?,
        reason: row.try_get("reason")?,
        changed_at_ms: row.try_get("changed_at_ms")?,
    };
    event.validate()?;
    Ok(event)
}

#[async_trait::async_trait]
impl MemorySourceGovernanceStore for SqliteSessionStore {
    async fn register_memory_source(
        &self,
        request: RegisterMemorySourceRequest,
    ) -> Result<MemorySourceRecord> {
        request.validate()?;
        let record = MemorySourceRecord {
            source_key: request.source_key.clone(),
            label: request.label,
            trust: MemorySourceTrust::Untrusted,
            registered_at_ms: request.registered_at_ms,
            updated_at_ms: request.registered_at_ms,
            updated_by: request.actor_id.clone(),
            decision_reason: request.reason.clone(),
            version: 1,
        };
        record.validate()?;
        let event = MemorySourceTrustEvent {
            source_key: request.source_key,
            version: 1,
            previous_trust: None,
            trust: MemorySourceTrust::Untrusted,
            actor_id: request.actor_id,
            reason: request.reason,
            changed_at_ms: request.registered_at_ms,
        };
        event.validate()?;

        let mut transaction = self
            .pool
            .begin()
            .await
            .context("failed to begin memory source registration")?;
        sqlx::query(
            "INSERT INTO memory_sources (
                source_key, label, trust_status, registered_at_ms, updated_at_ms,
                updated_by, decision_reason, version
            ) VALUES (?1, ?2, 'untrusted', ?3, ?3, ?4, ?5, 1)",
        )
        .bind(&record.source_key)
        .bind(&record.label)
        .bind(record.registered_at_ms)
        .bind(&record.updated_by)
        .bind(&record.decision_reason)
        .execute(&mut *transaction)
        .await
        .context("failed to insert memory source registration")?;

        insert_event(&mut transaction, &event).await?;
        transaction
            .commit()
            .await
            .context("failed to commit memory source registration")?;
        Ok(record)
    }

    async fn get_memory_source(&self, source_key: &str) -> Result<Option<MemorySourceRecord>> {
        let row = sqlx::query("SELECT * FROM memory_sources WHERE source_key = ?1")
            .bind(source_key)
            .fetch_optional(&self.pool)
            .await
            .context("failed to retrieve memory source")?;
        row.as_ref().map(source_from_row).transpose()
    }

    async fn list_memory_sources(
        &self,
        query: MemorySourceListQuery,
    ) -> Result<Vec<MemorySourceRecord>> {
        query.validate()?;
        let rows = sqlx::query("SELECT * FROM memory_sources ORDER BY source_key ASC LIMIT ?1")
            .bind(i64::from(query.limit))
            .fetch_all(&self.pool)
            .await
            .context("failed to list memory sources")?;
        rows.iter().map(source_from_row).collect()
    }

    async fn set_memory_source_trust(
        &self,
        request: SetMemorySourceTrustRequest,
    ) -> Result<MemorySourceRecord> {
        request.validate()?;
        let mut transaction = self
            .pool
            .begin()
            .await
            .context("failed to begin memory source trust transition")?;
        let row = sqlx::query("SELECT * FROM memory_sources WHERE source_key = ?1")
            .bind(&request.source_key)
            .fetch_optional(&mut *transaction)
            .await
            .context("failed to read memory source before trust transition")?
            .with_context(|| format!("memory source '{}' is not registered", request.source_key))?;
        let current = source_from_row(&row)?;

        if current.version != request.expected_version {
            bail!(
                "memory source '{}' version conflict: expected {}, current {}",
                request.source_key,
                request.expected_version,
                current.version
            );
        }
        if current.trust == request.trust {
            bail!("memory source trust transition must change the current status");
        }
        if request.changed_at_ms < current.updated_at_ms {
            bail!("memory source trust timestamp must not move backwards");
        }

        let next_version = current
            .version
            .checked_add(1)
            .context("memory source version overflow")?;
        let next = MemorySourceRecord {
            source_key: current.source_key.clone(),
            label: current.label.clone(),
            trust: request.trust,
            registered_at_ms: current.registered_at_ms,
            updated_at_ms: request.changed_at_ms,
            updated_by: request.actor_id.clone(),
            decision_reason: request.reason.clone(),
            version: next_version,
        };
        next.validate()?;

        let changed = sqlx::query(
            "UPDATE memory_sources
             SET trust_status = ?1, updated_at_ms = ?2, updated_by = ?3,
                 decision_reason = ?4, version = ?5
             WHERE source_key = ?6 AND version = ?7",
        )
        .bind(next.trust.as_db_str())
        .bind(next.updated_at_ms)
        .bind(&next.updated_by)
        .bind(&next.decision_reason)
        .bind(i64::try_from(next.version)?)
        .bind(&next.source_key)
        .bind(i64::try_from(current.version)?)
        .execute(&mut *transaction)
        .await
        .context("failed to update memory source trust")?;
        if changed.rows_affected() != 1 {
            bail!("memory source changed concurrently; reload before retrying");
        }

        let event = MemorySourceTrustEvent {
            source_key: next.source_key.clone(),
            version: next.version,
            previous_trust: Some(current.trust),
            trust: next.trust,
            actor_id: request.actor_id,
            reason: request.reason,
            changed_at_ms: request.changed_at_ms,
        };
        event.validate()?;
        insert_event(&mut transaction, &event).await?;

        transaction
            .commit()
            .await
            .context("failed to commit memory source trust transition")?;
        Ok(next)
    }

    async fn list_memory_source_events(
        &self,
        query: MemorySourceEventListQuery,
    ) -> Result<Vec<MemorySourceTrustEvent>> {
        query.validate()?;
        let rows = sqlx::query(
            "SELECT * FROM memory_source_trust_events
             WHERE source_key = ?1 ORDER BY version DESC LIMIT ?2",
        )
        .bind(&query.source_key)
        .bind(i64::from(query.limit))
        .fetch_all(&self.pool)
        .await
        .context("failed to list memory source trust events")?;
        rows.iter().map(event_from_row).collect()
    }
}

async fn insert_event(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    event: &MemorySourceTrustEvent,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO memory_source_trust_events (
            source_key, version, previous_trust_status, trust_status,
            actor_id, reason, changed_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
    )
    .bind(&event.source_key)
    .bind(i64::try_from(event.version)?)
    .bind(event.previous_trust.map(MemorySourceTrust::as_db_str))
    .bind(event.trust.as_db_str())
    .bind(&event.actor_id)
    .bind(&event.reason)
    .bind(event.changed_at_ms)
    .execute(&mut **transaction)
    .await
    .context("failed to append memory source trust event")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_core::{
        MemorySourceGovernanceEngine, MemorySourceGovernanceStore, MemorySourceLifecycleStore,
        MemorySourceTrust, RegisterMemorySourceRequest, SetMemorySourceRetentionPolicyRequest,
        SetMemorySourceTrustRequest,
    };
    use std::sync::Arc;
    use tempfile::TempDir;

    async fn open_test_store(directory: &TempDir) -> SqliteSessionStore {
        SqliteSessionStore::open(crate::SqliteStoreOptions::new(
            directory.path().join("source-governance.sqlite"),
        ))
        .await
        .unwrap()
    }

    fn register_request() -> RegisterMemorySourceRequest {
        RegisterMemorySourceRequest {
            source_key: "obsidian-main-vault".into(),
            label: "Primary Obsidian vault".into(),
            actor_id: "operator-1".into(),
            reason: "registered for explicit review before imports".into(),
            registered_at_ms: 1_000,
        }
    }

    fn trust_request(
        expected_version: u64,
        trust: MemorySourceTrust,
    ) -> SetMemorySourceTrustRequest {
        SetMemorySourceTrustRequest {
            source_key: "obsidian-main-vault".into(),
            expected_version,
            trust,
            actor_id: "operator-1".into(),
            reason: "reviewed source ownership and import boundaries".into(),
            changed_at_ms: 2_000,
        }
    }

    #[tokio::test]
    async fn new_sources_start_untrusted_and_have_an_initial_audit_event() {
        let directory = TempDir::new().unwrap();
        let store = Arc::new(open_test_store(&directory).await);
        let governance = MemorySourceGovernanceEngine::new(store.clone());
        let source = governance.register(register_request()).await.unwrap();
        assert_eq!(source.trust, MemorySourceTrust::Untrusted);
        assert_eq!(source.version, 1);

        assert!(governance
            .authorize_import(&source.source_key)
            .await
            .is_err());
        let events = governance
            .events(MemorySourceEventListQuery {
                source_key: source.source_key.clone(),
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].previous_trust, None);
        assert_eq!(events[0].trust, MemorySourceTrust::Untrusted);
        store.close().await;
    }

    #[tokio::test]
    async fn explicit_trust_transition_authorizes_and_blocking_revokes_imports() {
        let directory = TempDir::new().unwrap();
        let store = Arc::new(open_test_store(&directory).await);
        let governance = MemorySourceGovernanceEngine::new(store.clone());
        governance.register(register_request()).await.unwrap();

        let trusted = governance
            .set_trust(trust_request(1, MemorySourceTrust::Trusted))
            .await
            .unwrap();
        assert_eq!(trusted.version, 2);
        assert!(governance
            .authorize_import(&trusted.source_key)
            .await
            .is_ok());

        let blocked = governance
            .set_trust(trust_request(2, MemorySourceTrust::Blocked))
            .await
            .unwrap();
        assert_eq!(blocked.version, 3);
        assert!(governance
            .authorize_import(&blocked.source_key)
            .await
            .is_err());
        let events = governance
            .events(MemorySourceEventListQuery {
                source_key: trusted.source_key,
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(events.len(), 3);
        store.close().await;
    }

    #[tokio::test]
    async fn stale_versions_and_no_op_transitions_are_rejected() {
        let directory = TempDir::new().unwrap();
        let store = Arc::new(open_test_store(&directory).await);
        let governance = MemorySourceGovernanceEngine::new(store.clone());
        governance.register(register_request()).await.unwrap();
        governance
            .set_trust(trust_request(1, MemorySourceTrust::Trusted))
            .await
            .unwrap();

        assert!(governance
            .set_trust(trust_request(1, MemorySourceTrust::Blocked))
            .await
            .is_err());
        assert!(governance
            .set_trust(trust_request(2, MemorySourceTrust::Trusted))
            .await
            .is_err());
        store.close().await;
    }

    #[tokio::test]
    async fn source_trust_events_are_immutable_at_the_database_boundary() {
        let directory = TempDir::new().unwrap();
        let store = open_test_store(&directory).await;
        store
            .register_memory_source(register_request())
            .await
            .unwrap();
        let update = sqlx::query(
            "UPDATE memory_source_trust_events SET reason = 'rewritten' WHERE source_key = ?1",
        )
        .bind("obsidian-main-vault")
        .execute(&store.pool)
        .await;
        assert!(update.is_err());

        let delete = sqlx::query("DELETE FROM memory_source_trust_events WHERE source_key = ?1")
            .bind("obsidian-main-vault")
            .execute(&store.pool)
            .await;
        assert!(delete.is_err());
        store.close().await;
    }

    #[tokio::test]
    async fn v13_to_v17_migration_preserves_preexisting_session_data() {
        let directory = TempDir::new().unwrap();
        let database_path = directory.path().join("source-governance.sqlite");
        let store = SqliteSessionStore::open(crate::SqliteStoreOptions::new(&database_path))
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO sessions (
                id, agent_id, title, status, created_at_ms, updated_at_ms, version
             ) VALUES ('existing-session', 'assistant', NULL, 'active', 10, 10, 1)",
        )
        .execute(&store.pool)
        .await
        .unwrap();

        sqlx::query("DROP TRIGGER memory_lifecycle_reminders_no_update")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_lifecycle_reminders_no_delete")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_lifecycle_reminder_acks_no_update")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_lifecycle_reminder_acks_no_delete")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX idx_memory_lifecycle_reminders_pending")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE memory_lifecycle_review_reminder_acks")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE memory_lifecycle_review_reminders")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE memory_lifecycle_automation_checkpoints")
            .execute(&store.pool)
            .await
            .unwrap();

        sqlx::query("DROP TRIGGER memory_source_retention_events_no_update")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_source_retention_events_no_delete")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_lifecycle_cases_no_update")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_lifecycle_cases_no_delete")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_lifecycle_items_no_update")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_lifecycle_items_no_delete")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_lifecycle_decisions_no_update")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_lifecycle_decisions_no_delete")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX idx_memory_lifecycle_cases_source")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX idx_memory_lifecycle_items_target")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX idx_memory_lifecycle_decisions_time")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE memory_lifecycle_decisions")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE memory_lifecycle_case_items")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE memory_lifecycle_cases")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE memory_source_retention_events")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE memory_source_retention_policies")
            .execute(&store.pool)
            .await
            .unwrap();

        sqlx::query("DROP TRIGGER memory_source_lineage_no_update")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_source_lineage_no_delete")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX idx_memory_source_lineage_source")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX idx_memory_source_lineage_target")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX idx_memory_source_lineage_batch")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE memory_source_lineage")
            .execute(&store.pool)
            .await
            .unwrap();

        sqlx::query("DROP TRIGGER memory_source_trust_events_no_update")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_source_trust_events_no_delete")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX idx_memory_source_events_source_version")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE memory_source_trust_events")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE memory_sources")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("PRAGMA user_version = 13")
            .execute(&store.pool)
            .await
            .unwrap();
        store.close().await;

        let migrated = SqliteSessionStore::open(crate::SqliteStoreOptions::new(&database_path))
            .await
            .unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&migrated.pool)
            .await
            .unwrap();
        assert_eq!(version, 17);
        let session: Option<String> =
            sqlx::query_scalar("SELECT id FROM sessions WHERE id = 'existing-session'")
                .fetch_optional(&migrated.pool)
                .await
                .unwrap();
        assert_eq!(session.as_deref(), Some("existing-session"));
        migrated.close().await;
    }

    #[tokio::test]
    async fn schema_v17_migrates_from_v16_and_preserves_lifecycle_data() {
        let directory = TempDir::new().unwrap();
        let database_path = directory.path().join("source-governance.sqlite");
        let store = open_test_store(&directory).await;
        MemorySourceGovernanceStore::register_memory_source(&store, register_request())
            .await
            .unwrap();
        MemorySourceLifecycleStore::set_source_retention_policy(
            &store,
            SetMemorySourceRetentionPolicyRequest {
                source_key: "obsidian-main-vault".into(),
                retention_ms: Some(30 * 24 * 60 * 60 * 1_000),
                review_on_block: true,
                expected_version: None,
                actor_id: "operator-1".into(),
                reason: "persist while upgrading lifecycle automation".into(),
                updated_at_ms: 1_100,
            },
        )
        .await
        .unwrap();

        sqlx::query("DROP TRIGGER memory_lifecycle_reminders_no_update")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_lifecycle_reminders_no_delete")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_lifecycle_reminder_acks_no_update")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER memory_lifecycle_reminder_acks_no_delete")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX idx_memory_lifecycle_reminders_pending")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE memory_lifecycle_review_reminder_acks")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE memory_lifecycle_review_reminders")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE memory_lifecycle_automation_checkpoints")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("PRAGMA user_version = 16")
            .execute(&store.pool)
            .await
            .unwrap();
        store.close().await;

        let migrated = SqliteSessionStore::open(crate::SqliteStoreOptions::new(&database_path))
            .await
            .unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&migrated.pool)
            .await
            .unwrap();
        assert_eq!(version, 17);
        assert!(migrated
            .get_memory_source("obsidian-main-vault")
            .await
            .unwrap()
            .is_some());
        let policy = MemorySourceLifecycleStore::get_source_retention_policy(
            &migrated,
            "obsidian-main-vault",
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(policy.retention_ms, Some(30 * 24 * 60 * 60 * 1_000));

        let tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE type = 'table' AND name IN (
                'memory_lifecycle_automation_checkpoints',
                'memory_lifecycle_review_reminders',
                'memory_lifecycle_review_reminder_acks'
             )",
        )
        .fetch_one(&migrated.pool)
        .await
        .unwrap();
        assert_eq!(tables, 3);
        migrated.close().await;
    }
}
