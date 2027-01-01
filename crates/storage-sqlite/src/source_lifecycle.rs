//! SQLite storage for source retention policies and explicit lifecycle reviews.

use crate::SqliteSessionStore;
use anyhow::{bail, Context, Result};
use astra_core::{
    MemoryId, MemoryLifecycleCase, MemoryLifecycleCaseId, MemoryLifecycleCaseItem,
    MemoryLifecycleCaseListQuery, MemoryLifecycleCaseManifest, MemoryLifecycleDecision,
    MemoryLifecycleDecisionKind, MemoryLifecycleDecisionRequest, MemoryLifecycleTrigger,
    MemorySourceLifecycleStore, MemorySourceRetentionPolicy, MemorySourceRetentionPolicyEvent,
    SetMemorySourceRetentionPolicyRequest,
};
use sqlx::{sqlite::SqliteRow, Row, SqlitePool};

fn policy_from_row(row: &SqliteRow) -> Result<MemorySourceRetentionPolicy> {
    let value = MemorySourceRetentionPolicy {
        source_key: row.try_get("source_key")?,
        retention_ms: row.try_get("retention_ms")?,
        review_on_block: row.try_get::<i64, _>("review_on_block")? == 1,
        updated_at_ms: row.try_get("updated_at_ms")?,
        updated_by: row.try_get("updated_by")?,
        reason: row.try_get("reason")?,
        version: u64::try_from(row.try_get::<i64, _>("version")?)?,
    };
    value.validate()?;
    Ok(value)
}

fn policy_event_from_row(row: &SqliteRow) -> Result<MemorySourceRetentionPolicyEvent> {
    let value = MemorySourceRetentionPolicyEvent {
        source_key: row.try_get("source_key")?,
        version: u64::try_from(row.try_get::<i64, _>("version")?)?,
        retention_ms: row.try_get("retention_ms")?,
        review_on_block: row.try_get::<i64, _>("review_on_block")? == 1,
        actor_id: row.try_get("actor_id")?,
        reason: row.try_get("reason")?,
        changed_at_ms: row.try_get("changed_at_ms")?,
    };
    value.validate()?;
    Ok(value)
}

fn lifecycle_decision_from_row(row: &SqliteRow) -> Result<MemoryLifecycleDecision> {
    let value = MemoryLifecycleDecision {
        case_id: MemoryLifecycleCaseId::new(row.try_get::<String, _>("case_id")?)?,
        source_fingerprint: row.try_get("source_fingerprint")?,
        target_memory_id: MemoryId::new(row.try_get::<String, _>("target_memory_id")?)?,
        decision: MemoryLifecycleDecisionKind::from_db_str(
            row.try_get::<String, _>("decision")?.as_str(),
        )?,
        actor_id: row.try_get("actor_id")?,
        reason: row.try_get("reason")?,
        decided_at_ms: row.try_get("decided_at_ms")?,
        resulting_memory_version: u64::try_from(
            row.try_get::<i64, _>("resulting_memory_version")?,
        )?,
    };
    value.validate()?;
    Ok(value)
}

async fn get_case(
    pool: &SqlitePool,
    id: &MemoryLifecycleCaseId,
) -> Result<Option<MemoryLifecycleCase>> {
    let Some(row) = sqlx::query(
        "SELECT case_id, source_key, trigger, source_trust, source_trust_version,
                policy_version, created_at_ms
         FROM memory_lifecycle_cases WHERE case_id = ?1",
    )
    .bind(id.as_str())
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };

    let manifest = MemoryLifecycleCaseManifest {
        id: MemoryLifecycleCaseId::new(row.try_get::<String, _>("case_id")?)?,
        source_key: row.try_get("source_key")?,
        trigger: MemoryLifecycleTrigger::from_db_str(
            row.try_get::<String, _>("trigger")?.as_str(),
        )?,
        source_trust: astra_core::MemorySourceTrust::from_db_str(
            row.try_get::<String, _>("source_trust")?.as_str(),
        )?,
        source_trust_version: u64::try_from(row.try_get::<i64, _>("source_trust_version")?)?,
        policy_version: u64::try_from(row.try_get::<i64, _>("policy_version")?)?,
        created_at_ms: row.try_get("created_at_ms")?,
    };
    manifest.validate()?;

    let rows = sqlx::query(
        "SELECT i.case_id, i.source_fingerprint, i.target_memory_id,
                i.expected_memory_version, i.source_recorded_at_ms,
                d.decision, d.actor_id, d.reason, d.decided_at_ms,
                d.resulting_memory_version
         FROM memory_lifecycle_case_items i
         LEFT JOIN memory_lifecycle_decisions d
           ON d.case_id = i.case_id AND d.source_fingerprint = i.source_fingerprint
         WHERE i.case_id = ?1
         ORDER BY i.target_memory_id ASC",
    )
    .bind(id.as_str())
    .fetch_all(pool)
    .await
    .context("failed to load memory lifecycle case items")?;

    let mut items = Vec::with_capacity(rows.len());
    for item_row in rows {
        let decision = match item_row.try_get::<Option<String>, _>("decision")? {
            Some(_) => Some(lifecycle_decision_from_row(&item_row)?),
            None => None,
        };
        items.push(MemoryLifecycleCaseItem {
            source_fingerprint: item_row.try_get("source_fingerprint")?,
            memory_id: MemoryId::new(item_row.try_get::<String, _>("target_memory_id")?)?,
            expected_memory_version: u64::try_from(
                item_row.try_get::<i64, _>("expected_memory_version")?,
            )?,
            source_recorded_at_ms: item_row.try_get("source_recorded_at_ms")?,
            decision,
        });
    }
    let case = MemoryLifecycleCase { manifest, items };
    case.validate()?;
    Ok(Some(case))
}

#[async_trait::async_trait]
impl MemorySourceLifecycleStore for SqliteSessionStore {
    async fn set_source_retention_policy(
        &self,
        request: SetMemorySourceRetentionPolicyRequest,
    ) -> Result<MemorySourceRetentionPolicy> {
        request.validate()?;
        let mut transaction = self.pool.begin().await?;
        let source_exists: i64 =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM memory_sources WHERE source_key = ?1)")
                .bind(&request.source_key)
                .fetch_one(&mut *transaction)
                .await?;
        if source_exists != 1 {
            bail!("memory source is not registered");
        }

        let existing = sqlx::query(
            "SELECT version FROM memory_source_retention_policies WHERE source_key = ?1",
        )
        .bind(&request.source_key)
        .fetch_optional(&mut *transaction)
        .await?;

        let version = match (existing, request.expected_version) {
            (None, None) => 1_i64,
            (Some(row), Some(expected)) => {
                let current = row.try_get::<i64, _>("version")?;
                if i64::try_from(expected)? != current {
                    bail!("memory source retention policy version conflict");
                }
                current
                    .checked_add(1)
                    .context("memory source retention policy version overflow")?
            }
            (None, Some(_)) => bail!("memory source retention policy does not exist"),
            (Some(_), None) => bail!("memory source retention policy already exists"),
        };

        sqlx::query(
            "INSERT INTO memory_source_retention_policies (
                source_key, retention_ms, review_on_block, updated_at_ms,
                updated_by, reason, version
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(source_key) DO UPDATE SET
                retention_ms = excluded.retention_ms,
                review_on_block = excluded.review_on_block,
                updated_at_ms = excluded.updated_at_ms,
                updated_by = excluded.updated_by,
                reason = excluded.reason,
                version = excluded.version",
        )
        .bind(&request.source_key)
        .bind(request.retention_ms)
        .bind(if request.review_on_block {
            1_i64
        } else {
            0_i64
        })
        .bind(request.updated_at_ms)
        .bind(&request.actor_id)
        .bind(&request.reason)
        .bind(version)
        .execute(&mut *transaction)
        .await
        .context("failed to update memory source retention policy")?;

        sqlx::query(
            "INSERT INTO memory_source_retention_events (
                source_key, version, retention_ms, review_on_block,
                actor_id, reason, changed_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .bind(&request.source_key)
        .bind(version)
        .bind(request.retention_ms)
        .bind(if request.review_on_block {
            1_i64
        } else {
            0_i64
        })
        .bind(&request.actor_id)
        .bind(&request.reason)
        .bind(request.updated_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to append memory source retention event")?;

        let row =
            sqlx::query("SELECT * FROM memory_source_retention_policies WHERE source_key = ?1")
                .bind(&request.source_key)
                .fetch_one(&mut *transaction)
                .await?;
        let policy = policy_from_row(&row)?;
        transaction.commit().await?;
        Ok(policy)
    }

    async fn get_source_retention_policy(
        &self,
        source_key: &str,
    ) -> Result<Option<MemorySourceRetentionPolicy>> {
        let row =
            sqlx::query("SELECT * FROM memory_source_retention_policies WHERE source_key = ?1")
                .bind(source_key)
                .fetch_optional(&self.pool)
                .await?;
        row.as_ref().map(policy_from_row).transpose()
    }

    async fn list_source_retention_events(
        &self,
        source_key: &str,
        limit: u32,
    ) -> Result<Vec<MemorySourceRetentionPolicyEvent>> {
        if !(1..=100).contains(&limit) {
            bail!("memory_source_retention_events.limit must be between 1 and 100");
        }
        let rows = sqlx::query(
            "SELECT * FROM memory_source_retention_events
             WHERE source_key = ?1
             ORDER BY version DESC LIMIT ?2",
        )
        .bind(source_key)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(policy_event_from_row).collect()
    }

    async fn create_memory_lifecycle_case(
        &self,
        manifest: MemoryLifecycleCaseManifest,
        items: Vec<MemoryLifecycleCaseItem>,
    ) -> Result<MemoryLifecycleCase> {
        manifest.validate()?;
        if items.len() > 100 {
            bail!("memory lifecycle case exceeds the item limit");
        }
        let proposed = MemoryLifecycleCase {
            manifest: manifest.clone(),
            items: items.clone(),
        };
        proposed.validate()?;
        if items.iter().any(|item| item.decision.is_some()) {
            bail!("new memory lifecycle case items cannot contain decisions");
        }

        let mut transaction = self.pool.begin().await?;
        let source =
            sqlx::query("SELECT trust_status, version FROM memory_sources WHERE source_key = ?1")
                .bind(&manifest.source_key)
                .fetch_optional(&mut *transaction)
                .await?
                .context("memory lifecycle source is not registered")?;
        let trust = source.try_get::<String, _>("trust_status")?;
        let source_version = source.try_get::<i64, _>("version")?;
        if source_version != i64::try_from(manifest.source_trust_version)?
            || trust != manifest.source_trust.as_db_str()
        {
            bail!("memory lifecycle case source snapshot is stale");
        }

        let policy = sqlx::query(
            "SELECT version, retention_ms, review_on_block
             FROM memory_source_retention_policies WHERE source_key = ?1",
        )
        .bind(&manifest.source_key)
        .fetch_optional(&mut *transaction)
        .await?
        .context("memory source retention policy is not configured")?;
        let policy_version = policy.try_get::<i64, _>("version")?;
        if policy_version != i64::try_from(manifest.policy_version)? {
            bail!("memory lifecycle case policy snapshot is stale");
        }
        match manifest.trigger {
            MemoryLifecycleTrigger::SourceBlocked => {
                let review_on_block = policy.try_get::<i64, _>("review_on_block")?;
                if trust != "blocked" || review_on_block != 1 {
                    bail!("source-blocked review is not enabled for this source");
                }
            }
            MemoryLifecycleTrigger::RetentionDue => {
                let retention_ms: Option<i64> = policy.try_get("retention_ms")?;
                if retention_ms.is_none() {
                    bail!("age-based retention is disabled for this source");
                }
                for item in &items {
                    let due_at = item
                        .source_recorded_at_ms
                        .checked_add(retention_ms.context("retention policy is missing")?)
                        .context("source retention timestamp overflow")?;
                    if due_at > manifest.created_at_ms {
                        bail!("memory lifecycle case contains an item that is not retention-due");
                    }
                }
            }
        }

        sqlx::query(
            "INSERT INTO memory_lifecycle_cases (
                case_id, source_key, trigger, source_trust, source_trust_version,
                policy_version, created_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(case_id) DO NOTHING",
        )
        .bind(manifest.id.as_str())
        .bind(&manifest.source_key)
        .bind(manifest.trigger.as_db_str())
        .bind(manifest.source_trust.as_db_str())
        .bind(i64::try_from(manifest.source_trust_version)?)
        .bind(i64::try_from(manifest.policy_version)?)
        .bind(manifest.created_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to create memory lifecycle case")?;

        let stored_manifest_row = sqlx::query(
            "SELECT source_key, trigger, source_trust, source_trust_version,
                    policy_version, created_at_ms
             FROM memory_lifecycle_cases WHERE case_id = ?1",
        )
        .bind(manifest.id.as_str())
        .fetch_one(&mut *transaction)
        .await?;
        if stored_manifest_row.try_get::<String, _>("source_key")? != manifest.source_key
            || stored_manifest_row.try_get::<String, _>("trigger")? != manifest.trigger.as_db_str()
            || stored_manifest_row.try_get::<String, _>("source_trust")?
                != manifest.source_trust.as_db_str()
            || stored_manifest_row.try_get::<i64, _>("source_trust_version")?
                != i64::try_from(manifest.source_trust_version)?
            || stored_manifest_row.try_get::<i64, _>("policy_version")?
                != i64::try_from(manifest.policy_version)?
            || stored_manifest_row.try_get::<i64, _>("created_at_ms")? != manifest.created_at_ms
        {
            bail!("memory lifecycle case ID is already bound to a different snapshot");
        }

        for item in &items {
            let lineage = sqlx::query(
                "SELECT target_id, recorded_at_ms FROM memory_source_lineage
                 WHERE source_key = ?1 AND object_kind = 'memory'
                   AND source_fingerprint = ?2",
            )
            .bind(&manifest.source_key)
            .bind(&item.source_fingerprint)
            .fetch_optional(&mut *transaction)
            .await?
            .context("memory lifecycle item has no source lineage mapping")?;
            if lineage.try_get::<String, _>("target_id")? != item.memory_id.as_str()
                || lineage.try_get::<i64, _>("recorded_at_ms")? != item.source_recorded_at_ms
            {
                bail!("memory lifecycle item does not match its source lineage mapping");
            }

            let memory = sqlx::query(
                "SELECT version, status, provenance_origin, provenance_reference
                 FROM memories WHERE memory_id = ?1",
            )
            .bind(item.memory_id.as_str())
            .fetch_optional(&mut *transaction)
            .await?
            .context("memory lifecycle target does not exist")?;
            let provenance_reference: Option<String> = memory.try_get("provenance_reference")?;
            let expected_prefix = format!("astra-import:{}:", manifest.source_key);
            if memory.try_get::<String, _>("status")? != "active"
                || memory.try_get::<i64, _>("version")?
                    != i64::try_from(item.expected_memory_version)?
                || memory.try_get::<String, _>("provenance_origin")? != "imported"
                || !provenance_reference.as_deref().is_some_and(|value| {
                    value
                        .strip_prefix(&expected_prefix)
                        .is_some_and(|source_id| !source_id.is_empty())
                })
            {
                bail!("memory lifecycle target changed or has mismatched imported provenance");
            }

            sqlx::query(
                "INSERT INTO memory_lifecycle_case_items (
                    case_id, source_fingerprint, target_memory_id,
                    expected_memory_version, source_recorded_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(case_id, source_fingerprint) DO NOTHING",
            )
            .bind(manifest.id.as_str())
            .bind(&item.source_fingerprint)
            .bind(item.memory_id.as_str())
            .bind(i64::try_from(item.expected_memory_version)?)
            .bind(item.source_recorded_at_ms)
            .execute(&mut *transaction)
            .await
            .context("failed to persist memory lifecycle case item")?;

            let stored = sqlx::query(
                "SELECT target_memory_id, expected_memory_version, source_recorded_at_ms
                 FROM memory_lifecycle_case_items
                 WHERE case_id = ?1 AND source_fingerprint = ?2",
            )
            .bind(manifest.id.as_str())
            .bind(&item.source_fingerprint)
            .fetch_one(&mut *transaction)
            .await?;
            if stored.try_get::<String, _>("target_memory_id")? != item.memory_id.as_str()
                || stored.try_get::<i64, _>("expected_memory_version")?
                    != i64::try_from(item.expected_memory_version)?
                || stored.try_get::<i64, _>("source_recorded_at_ms")? != item.source_recorded_at_ms
            {
                bail!("memory lifecycle case retry contains a different item snapshot");
            }
        }

        transaction.commit().await?;
        get_case(&self.pool, &manifest.id)
            .await?
            .context("created memory lifecycle case could not be loaded")
    }

    async fn get_memory_lifecycle_case(
        &self,
        id: MemoryLifecycleCaseId,
    ) -> Result<Option<MemoryLifecycleCase>> {
        get_case(&self.pool, &id).await
    }

    async fn list_memory_lifecycle_cases(
        &self,
        query: MemoryLifecycleCaseListQuery,
    ) -> Result<Vec<MemoryLifecycleCase>> {
        query.validate()?;
        let rows = sqlx::query(
            "SELECT case_id FROM memory_lifecycle_cases
             WHERE source_key = ?1 ORDER BY created_at_ms DESC, case_id DESC LIMIT ?2",
        )
        .bind(query.source_key)
        .bind(i64::from(query.limit))
        .fetch_all(&self.pool)
        .await?;
        let mut cases = Vec::with_capacity(rows.len());
        for row in rows {
            let id = MemoryLifecycleCaseId::new(row.try_get::<String, _>("case_id")?)?;
            if let Some(case) = get_case(&self.pool, &id).await? {
                cases.push(case);
            }
        }
        Ok(cases)
    }

    async fn decide_memory_lifecycle_item(
        &self,
        request: MemoryLifecycleDecisionRequest,
    ) -> Result<MemoryLifecycleDecision> {
        request.validate()?;
        let mut transaction = self.pool.begin().await?;

        let existing = sqlx::query(
            "SELECT * FROM memory_lifecycle_decisions
             WHERE case_id = ?1 AND source_fingerprint = ?2",
        )
        .bind(request.case_id.as_str())
        .bind(&request.source_fingerprint)
        .fetch_optional(&mut *transaction)
        .await?;
        if let Some(row) = existing {
            let decision = lifecycle_decision_from_row(&row)?;
            if decision.decision != request.decision
                || decision.actor_id != request.actor_id
                || decision.reason != request.reason
            {
                bail!("memory lifecycle item already has a different immutable decision");
            }
            transaction.commit().await?;
            return Ok(decision);
        }

        let item = sqlx::query(
            "SELECT c.source_key, c.created_at_ms, i.target_memory_id, i.expected_memory_version
             FROM memory_lifecycle_cases c
             JOIN memory_lifecycle_case_items i ON i.case_id = c.case_id
             WHERE c.case_id = ?1 AND i.source_fingerprint = ?2",
        )
        .bind(request.case_id.as_str())
        .bind(&request.source_fingerprint)
        .fetch_optional(&mut *transaction)
        .await?
        .context("memory lifecycle case item does not exist")?;
        let source_key: String = item.try_get("source_key")?;
        let target_memory_id = MemoryId::new(item.try_get::<String, _>("target_memory_id")?)?;
        let expected_version = u64::try_from(item.try_get::<i64, _>("expected_memory_version")?)?;
        let case_created_at_ms: i64 = item.try_get("created_at_ms")?;
        if request.decided_at_ms < case_created_at_ms {
            bail!("memory lifecycle decision timestamp precedes case creation");
        }
        if expected_version != request.expected_memory_version {
            bail!("memory lifecycle expected version does not match its case snapshot");
        }

        let memory = sqlx::query(
            "SELECT status, version, updated_at_ms, provenance_origin, provenance_reference
             FROM memories WHERE memory_id = ?1",
        )
        .bind(target_memory_id.as_str())
        .fetch_optional(&mut *transaction)
        .await?
        .context("memory lifecycle target no longer exists")?;
        let status: String = memory.try_get("status")?;
        let current_version = u64::try_from(memory.try_get::<i64, _>("version")?)?;
        let updated_at_ms: i64 = memory.try_get("updated_at_ms")?;
        let provenance_origin: String = memory.try_get("provenance_origin")?;
        let provenance_reference: Option<String> = memory.try_get("provenance_reference")?;
        let expected_prefix = format!("astra-import:{source_key}:");
        if status != "active"
            || current_version != expected_version
            || provenance_origin != "imported"
            || !provenance_reference.as_deref().is_some_and(|value| {
                value
                    .strip_prefix(&expected_prefix)
                    .is_some_and(|source_id| !source_id.is_empty())
            })
        {
            bail!("memory lifecycle target changed since the review snapshot");
        }
        if request.decided_at_ms < updated_at_ms {
            bail!("memory lifecycle decision timestamp precedes the memory update timestamp");
        }

        let resulting_version = match request.decision {
            MemoryLifecycleDecisionKind::Retain => expected_version,
            MemoryLifecycleDecisionKind::Archive => {
                let expected_sql_version = i64::try_from(expected_version)?;
                if expected_sql_version == i64::MAX {
                    bail!("memory version cannot be incremented beyond SQLite integer range");
                }
                let updated = sqlx::query(
                    "UPDATE memories
                     SET status = 'archived', updated_at_ms = ?3, version = version + 1
                     WHERE memory_id = ?1 AND version = ?2 AND status = 'active'",
                )
                .bind(target_memory_id.as_str())
                .bind(expected_sql_version)
                .bind(request.decided_at_ms)
                .execute(&mut *transaction)
                .await
                .context("failed to archive memory during lifecycle decision")?;
                if updated.rows_affected() != 1 {
                    bail!("memory lifecycle archive lost an optimistic concurrency race");
                }
                expected_version + 1
            }
        };

        let decision = MemoryLifecycleDecision {
            case_id: request.case_id,
            source_fingerprint: request.source_fingerprint,
            target_memory_id,
            decision: request.decision,
            actor_id: request.actor_id,
            reason: request.reason,
            decided_at_ms: request.decided_at_ms,
            resulting_memory_version: resulting_version,
        };
        decision.validate()?;
        sqlx::query(
            "INSERT INTO memory_lifecycle_decisions (
                case_id, source_fingerprint, target_memory_id, decision,
                actor_id, reason, decided_at_ms, resulting_memory_version
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        )
        .bind(decision.case_id.as_str())
        .bind(&decision.source_fingerprint)
        .bind(decision.target_memory_id.as_str())
        .bind(decision.decision.as_db_str())
        .bind(&decision.actor_id)
        .bind(&decision.reason)
        .bind(decision.decided_at_ms)
        .bind(i64::try_from(decision.resulting_memory_version)?)
        .execute(&mut *transaction)
        .await
        .context("failed to append memory lifecycle decision")?;

        transaction
            .commit()
            .await
            .context("failed to commit memory lifecycle decision")?;
        Ok(decision)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_core::{
        MemoryEngine, MemoryKind, MemoryLifecycleDecisionKind, MemoryLifecycleDecisionRequest,
        MemoryLifecycleTrigger, MemoryNamespace, MemoryOrigin, MemoryProvenance,
        MemorySourceGovernanceEngine, MemorySourceGovernanceStore, MemorySourceLifecycleEngine,
        MemorySourceLifecycleStore, MemorySourceLineageEngine, MemorySourceLineageStore,
        MemoryStore, NewMemory, RegisterMemorySourceRequest, SetMemorySourceTrustRequest,
    };
    use std::sync::Arc;
    use tempfile::TempDir;

    async fn open_test_store(directory: &TempDir) -> SqliteSessionStore {
        SqliteSessionStore::open(crate::SqliteStoreOptions::new(
            directory.path().join("source-lifecycle.sqlite"),
        ))
        .await
        .unwrap()
    }

    async fn register_source(store: &SqliteSessionStore) {
        store
            .register_memory_source(RegisterMemorySourceRequest {
                source_key: "obsidian-primary".into(),
                label: "Primary vault".into(),
                actor_id: "operator".into(),
                reason: "lifecycle integration test".into(),
                registered_at_ms: 1_000,
            })
            .await
            .unwrap();
    }

    async fn policy(store: &SqliteSessionStore) -> MemorySourceRetentionPolicy {
        store
            .set_source_retention_policy(SetMemorySourceRetentionPolicyRequest {
                source_key: "obsidian-primary".into(),
                retention_ms: Some(30 * 24 * 60 * 60 * 1_000),
                review_on_block: true,
                expected_version: None,
                actor_id: "operator".into(),
                reason: "test retention window".into(),
                updated_at_ms: 1_100,
            })
            .await
            .unwrap()
    }

    async fn create_imported_memory(store: &SqliteSessionStore, id: &str) {
        store
            .create_memory(NewMemory {
                id: MemoryId::new(id).unwrap(),
                namespace: MemoryNamespace::agent("assistant").unwrap(),
                kind: MemoryKind::Fact,
                title: Some("Imported fact".into()),
                content: "A source-controlled fact.".into(),
                tags: vec!["imported".into()],
                provenance: MemoryProvenance {
                    origin: MemoryOrigin::Imported,
                    reference: Some("astra-import:obsidian-primary:note-1".into()),
                },
                confidence: 90,
                importance: 3,
                created_at_ms: 1_000,
                expires_at_ms: None,
            })
            .await
            .unwrap();
    }

    async fn record_lineage(store: &SqliteSessionStore, memory_id: &str) {
        store
            .record_memory_source_lineage(astra_core::MemorySourceLineageRecord {
                source_key: "obsidian-primary".into(),
                batch_id: None,
                source_fingerprint: format!("srcm-{}", "b".repeat(64)),
                target: astra_core::MemorySourceLineageTarget::Memory(
                    MemoryId::new(memory_id).unwrap(),
                ),
                outcome: astra_core::MemorySourceLineageOutcome::Created,
                recorded_at_ms: 1_200,
            })
            .await
            .unwrap();
    }

    fn case_manifest(policy: &MemorySourceRetentionPolicy) -> MemoryLifecycleCaseManifest {
        MemoryLifecycleCaseManifest {
            id: MemoryLifecycleCaseId::new(format!("lcs-{}", "a".repeat(64))).unwrap(),
            source_key: policy.source_key.clone(),
            trigger: MemoryLifecycleTrigger::RetentionDue,
            source_trust: astra_core::MemorySourceTrust::Untrusted,
            source_trust_version: 1,
            policy_version: policy.version,
            created_at_ms: 2_000,
        }
    }

    fn case_item(memory_id: &str) -> MemoryLifecycleCaseItem {
        MemoryLifecycleCaseItem {
            source_fingerprint: format!("srcm-{}", "b".repeat(64)),
            memory_id: MemoryId::new(memory_id).unwrap(),
            expected_memory_version: 1,
            source_recorded_at_ms: 1_200,
            decision: None,
        }
    }

    #[tokio::test]
    async fn retention_policy_updates_are_optimistic_and_audited() {
        let directory = TempDir::new().unwrap();
        let store = open_test_store(&directory).await;
        register_source(&store).await;
        let first = policy(&store).await;
        assert_eq!(first.version, 1);
        let second = store
            .set_source_retention_policy(SetMemorySourceRetentionPolicyRequest {
                source_key: "obsidian-primary".into(),
                retention_ms: None,
                review_on_block: false,
                expected_version: Some(1),
                actor_id: "operator".into(),
                reason: "disable age-based review".into(),
                updated_at_ms: 1_300,
            })
            .await
            .unwrap();
        assert_eq!(second.version, 2);
        assert!(store
            .set_source_retention_policy(SetMemorySourceRetentionPolicyRequest {
                source_key: "obsidian-primary".into(),
                retention_ms: Some(60_000),
                review_on_block: true,
                expected_version: Some(1),
                actor_id: "operator".into(),
                reason: "stale update".into(),
                updated_at_ms: 1_400,
            })
            .await
            .is_err());
        let events = store
            .list_source_retention_events("obsidian-primary", 10)
            .await
            .unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].version, 2);
        assert_eq!(events[1].version, 1);
        store.close().await;
    }

    #[tokio::test]
    async fn lifecycle_archive_is_atomic_idempotent_and_audited() {
        let directory = TempDir::new().unwrap();
        let store = open_test_store(&directory).await;
        register_source(&store).await;
        let policy = policy(&store).await;
        create_imported_memory(&store, "lifecycle-memory").await;
        record_lineage(&store, "lifecycle-memory").await;
        let manifest = case_manifest(&policy);
        let item = case_item("lifecycle-memory");
        store
            .create_memory_lifecycle_case(manifest.clone(), vec![item.clone()])
            .await
            .unwrap();
        let request = MemoryLifecycleDecisionRequest {
            case_id: manifest.id.clone(),
            source_fingerprint: item.source_fingerprint.clone(),
            expected_memory_version: 1,
            decision: MemoryLifecycleDecisionKind::Archive,
            actor_id: "reviewer".into(),
            reason: "source retention review approved archive".into(),
            decided_at_ms: 2_100,
        };
        let decision = store
            .decide_memory_lifecycle_item(request.clone())
            .await
            .unwrap();
        assert_eq!(decision.resulting_memory_version, 2);
        let retry = store.decide_memory_lifecycle_item(request).await.unwrap();
        assert_eq!(retry, decision);
        let memory = store
            .get_memory(MemoryId::new("lifecycle-memory").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(memory.status, astra_core::MemoryStatus::Archived);
        assert_eq!(memory.version, 2);
        let case = store
            .get_memory_lifecycle_case(manifest.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(case.pending_count(), 0);
        assert_eq!(case.items[0].decision, Some(decision));
        store.close().await;
    }

    #[tokio::test]
    async fn lifecycle_rejects_stale_memory_versions_without_archiving() {
        let directory = TempDir::new().unwrap();
        let store = open_test_store(&directory).await;
        register_source(&store).await;
        let policy = policy(&store).await;
        create_imported_memory(&store, "lifecycle-memory").await;
        record_lineage(&store, "lifecycle-memory").await;
        let manifest = case_manifest(&policy);
        store
            .create_memory_lifecycle_case(manifest.clone(), vec![case_item("lifecycle-memory")])
            .await
            .unwrap();
        store
            .update_memory(astra_core::UpdateMemoryRequest {
                id: MemoryId::new("lifecycle-memory").unwrap(),
                expected_version: 1,
                title: Some("Changed after preview".into()),
                content: "Changed after preview.".into(),
                tags: vec!["imported".into()],
                confidence: 85,
                importance: 3,
                expires_at_ms: None,
                updated_at_ms: 1_500,
            })
            .await
            .unwrap();
        assert!(store
            .decide_memory_lifecycle_item(MemoryLifecycleDecisionRequest {
                case_id: manifest.id,
                source_fingerprint: format!("srcm-{}", "b".repeat(64)),
                expected_memory_version: 1,
                decision: MemoryLifecycleDecisionKind::Archive,
                actor_id: "reviewer".into(),
                reason: "stale snapshot".into(),
                decided_at_ms: 2_100,
            })
            .await
            .is_err());
        let memory = store
            .get_memory(MemoryId::new("lifecycle-memory").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(memory.status, astra_core::MemoryStatus::Active);
        assert_eq!(memory.version, 2);
        store.close().await;
    }

    #[tokio::test]
    async fn blocked_source_review_is_read_only_until_an_explicit_archive_decision() {
        let directory = TempDir::new().unwrap();
        let store = open_test_store(&directory).await;
        register_source(&store).await;
        policy(&store).await;
        create_imported_memory(&store, "blocked-source-memory").await;
        record_lineage(&store, "blocked-source-memory").await;

        let governance_store: Arc<dyn MemorySourceGovernanceStore> = Arc::new(store.clone());
        let governance = MemorySourceGovernanceEngine::new(governance_store);
        governance
            .set_trust(SetMemorySourceTrustRequest {
                source_key: "obsidian-primary".into(),
                expected_version: 1,
                trust: astra_core::MemorySourceTrust::Blocked,
                actor_id: "operator".into(),
                reason: "source credentials compromised".into(),
                changed_at_ms: 1_500,
            })
            .await
            .unwrap();

        let lineage_store: Arc<dyn MemorySourceLineageStore> = Arc::new(store.clone());
        let memory_store: Arc<dyn MemoryStore> = Arc::new(store.clone());
        let lifecycle_store: Arc<dyn MemorySourceLifecycleStore> = Arc::new(store.clone());
        let lifecycle = MemorySourceLifecycleEngine::new(
            lifecycle_store,
            governance,
            MemorySourceLineageEngine::new(lineage_store),
            MemoryEngine::new(memory_store),
        );
        let case = lifecycle
            .open_review(
                "obsidian-primary",
                MemoryLifecycleTrigger::SourceBlocked,
                2_000,
            )
            .await
            .unwrap();

        assert_eq!(case.items.len(), 1);
        assert_eq!(case.pending_count(), 1);
        let before = store
            .get_memory(MemoryId::new("blocked-source-memory").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(before.status, astra_core::MemoryStatus::Active);
        assert_eq!(before.version, 1);

        let decision = lifecycle
            .decide(MemoryLifecycleDecisionRequest {
                case_id: case.manifest.id.clone(),
                source_fingerprint: case.items[0].source_fingerprint.clone(),
                expected_memory_version: case.items[0].expected_memory_version,
                decision: MemoryLifecycleDecisionKind::Archive,
                actor_id: "reviewer".into(),
                reason: "approved archive after source trust review".into(),
                decided_at_ms: 2_100,
            })
            .await
            .unwrap();
        assert_eq!(decision.resulting_memory_version, 2);

        let after = store
            .get_memory(MemoryId::new("blocked-source-memory").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.status, astra_core::MemoryStatus::Archived);
        assert_eq!(after.version, 2);
        let resolved = lifecycle.get_case(case.manifest.id).await.unwrap().unwrap();
        assert_eq!(resolved.pending_count(), 0);
        store.close().await;
    }

    #[tokio::test]
    async fn lifecycle_decision_log_rejects_update_and_delete() {
        let directory = TempDir::new().unwrap();
        let store = open_test_store(&directory).await;
        register_source(&store).await;
        let policy = policy(&store).await;
        create_imported_memory(&store, "lifecycle-memory").await;
        record_lineage(&store, "lifecycle-memory").await;
        let manifest = case_manifest(&policy);
        let item = case_item("lifecycle-memory");
        store
            .create_memory_lifecycle_case(manifest.clone(), vec![item.clone()])
            .await
            .unwrap();
        store
            .decide_memory_lifecycle_item(MemoryLifecycleDecisionRequest {
                case_id: manifest.id,
                source_fingerprint: item.source_fingerprint,
                expected_memory_version: 1,
                decision: MemoryLifecycleDecisionKind::Retain,
                actor_id: "reviewer".into(),
                reason: "retain after review".into(),
                decided_at_ms: 2_100,
            })
            .await
            .unwrap();
        assert!(
            sqlx::query("UPDATE memory_lifecycle_decisions SET reason = 'rewritten'")
                .execute(&store.pool)
                .await
                .is_err()
        );
        assert!(sqlx::query("DELETE FROM memory_lifecycle_decisions")
            .execute(&store.pool)
            .await
            .is_err());
        store.close().await;
    }
}
