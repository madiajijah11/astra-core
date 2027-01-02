//! SQLite persistence for the append-only memory source lineage ledger.

use crate::SqliteSessionStore;
use anyhow::{bail, Context, Result};
use astra_core::{
    MemoryImportBatchId, MemorySourceLineageObjectKind, MemorySourceLineageOutcome,
    MemorySourceLineageQuery, MemorySourceLineageRecord, MemorySourceLineageStore,
    MemorySourceLineageTarget,
};
use sqlx::{sqlite::SqliteRow, Row};

fn lineage_from_row(row: &SqliteRow) -> Result<MemorySourceLineageRecord> {
    let kind = MemorySourceLineageObjectKind::from_db_str(
        row.try_get::<String, _>("object_kind")?.as_str(),
    )?;
    let target_id: String = row.try_get("target_id")?;
    let target = match kind {
        MemorySourceLineageObjectKind::Memory => {
            MemorySourceLineageTarget::Memory(astra_core::MemoryId::new(target_id)?)
        }
        MemorySourceLineageObjectKind::Relationship => {
            MemorySourceLineageTarget::Relationship(astra_core::MemoryRelationId::new(target_id)?)
        }
    };
    let record = MemorySourceLineageRecord {
        source_key: row.try_get("source_key")?,
        batch_id: row
            .try_get::<Option<String>, _>("batch_id")?
            .map(MemoryImportBatchId::new)
            .transpose()?,
        source_fingerprint: row.try_get("source_fingerprint")?,
        target,
        outcome: MemorySourceLineageOutcome::from_db_str(
            row.try_get::<String, _>("outcome")?.as_str(),
        )?,
        recorded_at_ms: row.try_get("recorded_at_ms")?,
    };
    record.validate()?;
    Ok(record)
}

#[async_trait::async_trait]
impl MemorySourceLineageStore for SqliteSessionStore {
    async fn record_memory_source_lineage(
        &self,
        record: MemorySourceLineageRecord,
    ) -> Result<MemorySourceLineageRecord> {
        record.validate()?;
        let kind = record.target.object_kind();
        let target_id = record.target.id();
        let mut transaction = self
            .pool
            .begin()
            .await
            .context("failed to begin memory source lineage transaction")?;

        let existing = sqlx::query(
            "SELECT * FROM memory_source_lineage
             WHERE source_key = ?1 AND object_kind = ?2 AND source_fingerprint = ?3",
        )
        .bind(&record.source_key)
        .bind(kind.as_db_str())
        .bind(&record.source_fingerprint)
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to check existing memory source lineage")?;

        if let Some(row) = existing {
            let existing = lineage_from_row(&row)?;
            if !existing.same_mapping(&record) {
                bail!("memory source item is already mapped to a different Astra target");
            }
            transaction.commit().await?;
            return Ok(existing);
        }

        match kind {
            MemorySourceLineageObjectKind::Memory => {
                let row = sqlx::query(
                    "SELECT provenance_origin, provenance_reference
                     FROM memories WHERE memory_id = ?1",
                )
                .bind(target_id)
                .fetch_optional(&mut *transaction)
                .await?
                .context("memory source lineage target does not exist")?;
                let origin: String = row.try_get("provenance_origin")?;
                let reference: Option<String> = row.try_get("provenance_reference")?;
                let expected_prefix = format!("astra-import:{}:", record.source_key);
                if origin != "imported"
                    || !reference.as_deref().is_some_and(|value| {
                        value
                            .strip_prefix(&expected_prefix)
                            .is_some_and(|source_id| !source_id.is_empty())
                    })
                {
                    bail!("memory source lineage target lacks matching imported provenance");
                }
            }
            MemorySourceLineageObjectKind::Relationship => {
                let target_exists: i64 = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM memory_relations WHERE relation_id = ?1)",
                )
                .bind(target_id)
                .fetch_one(&mut *transaction)
                .await?;
                if target_exists != 1 {
                    bail!("memory source lineage target does not exist");
                }
            }
        }

        if let Some(batch_id) = &record.batch_id {
            let batch = sqlx::query(
                "SELECT source_key, started_at_ms FROM memory_import_batches WHERE batch_id = ?1",
            )
            .bind(batch_id.as_str())
            .fetch_optional(&mut *transaction)
            .await?
            .context("memory source lineage batch does not exist")?;
            let batch_source: String = batch.try_get("source_key")?;
            let batch_started_at_ms: i64 = batch.try_get("started_at_ms")?;
            if batch_source != record.source_key {
                bail!("memory source lineage source does not match its import batch");
            }
            if record.recorded_at_ms < batch_started_at_ms {
                bail!("memory source lineage timestamp precedes its import batch");
            }

            let (receipt_target, receipt_outcome) = match kind {
                MemorySourceLineageObjectKind::Memory => {
                    let receipt = sqlx::query(
                        "SELECT target_memory_id, outcome FROM memory_import_items
                         WHERE batch_id = ?1 AND source_id = ?2",
                    )
                    .bind(batch_id.as_str())
                    .bind(&record.source_fingerprint)
                    .fetch_optional(&mut *transaction)
                    .await?
                    .context("memory source lineage requires a successful memory import receipt")?;
                    let target: String = receipt.try_get("target_memory_id")?;
                    let outcome: String = receipt.try_get("outcome")?;
                    (target, outcome)
                }
                MemorySourceLineageObjectKind::Relationship => {
                    let receipt = sqlx::query(
                        "SELECT target_relation_id, outcome FROM memory_import_relationships
                         WHERE batch_id = ?1 AND source_id = ?2",
                    )
                    .bind(batch_id.as_str())
                    .bind(&record.source_fingerprint)
                    .fetch_optional(&mut *transaction)
                    .await?
                    .context(
                        "memory source lineage requires a successful relationship import receipt",
                    )?;
                    let target: String = receipt.try_get("target_relation_id")?;
                    let outcome: String = receipt.try_get("outcome")?;
                    (target, outcome)
                }
            };
            if receipt_target != target_id || receipt_outcome != record.outcome.as_db_str() {
                bail!("memory source lineage does not match its successful import receipt");
            }
        }

        sqlx::query(
            "INSERT INTO memory_source_lineage (
                source_key, batch_id, object_kind, source_fingerprint,
                target_id, outcome, recorded_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .bind(&record.source_key)
        .bind(record.batch_id.as_ref().map(MemoryImportBatchId::as_str))
        .bind(kind.as_db_str())
        .bind(&record.source_fingerprint)
        .bind(target_id)
        .bind(record.outcome.as_db_str())
        .bind(record.recorded_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to append memory source lineage mapping")?;

        transaction
            .commit()
            .await
            .context("failed to commit memory source lineage mapping")?;
        Ok(record)
    }

    async fn list_memory_source_lineage(
        &self,
        query: MemorySourceLineageQuery,
    ) -> Result<Vec<MemorySourceLineageRecord>> {
        query.validate()?;
        let target = query.target.as_ref().map(|target| {
            (
                target.object_kind().as_db_str().to_owned(),
                target.id().to_owned(),
            )
        });
        let rows = sqlx::query(
            "SELECT * FROM memory_source_lineage
             WHERE (?1 IS NULL OR source_key = ?1)
               AND (?2 IS NULL OR batch_id = ?2)
               AND (?3 IS NULL OR object_kind = ?3)
               AND (?4 IS NULL OR target_id = ?4)
             ORDER BY recorded_at_ms DESC, source_key ASC, object_kind ASC,
                      source_fingerprint ASC
             LIMIT ?5",
        )
        .bind(query.source_key)
        .bind(query.batch_id.as_ref().map(MemoryImportBatchId::as_str))
        .bind(target.as_ref().map(|value| value.0.as_str()))
        .bind(target.as_ref().map(|value| value.1.as_str()))
        .bind(i64::from(query.limit))
        .fetch_all(&self.pool)
        .await
        .context("failed to list memory source lineage mappings")?;
        rows.iter().map(lineage_from_row).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_core::{
        MemoryImportItemOutcome, MemoryImportItemReceipt, MemoryImportJournalStore,
        MemoryImportManifest, MemoryImportManifestInput, MemoryImportRelationshipOutcome,
        MemoryImportRelationshipReceipt, MemoryKind, MemoryNamespace, MemoryOrigin,
        MemoryProvenance, MemoryRelationKind, MemoryRelationStore, MemorySourceGovernanceStore,
        MemoryStore, NewMemory, NewMemoryRelation, RegisterMemorySourceRequest,
    };
    use tempfile::TempDir;

    async fn open_test_store(directory: &TempDir) -> SqliteSessionStore {
        SqliteSessionStore::open(crate::SqliteStoreOptions::new(
            directory.path().join("source-lineage.sqlite"),
        ))
        .await
        .unwrap()
    }

    fn source_request() -> RegisterMemorySourceRequest {
        RegisterMemorySourceRequest {
            source_key: "obsidian-main-vault".into(),
            label: "Primary Obsidian vault".into(),
            actor_id: "operator".into(),
            reason: "registered for lineage tests".into(),
            registered_at_ms: 1_000,
        }
    }

    fn import_manifest() -> MemoryImportManifest {
        MemoryImportManifest::new(MemoryImportManifestInput {
            source_key: "obsidian-main-vault".into(),
            agent_id: "assistant".into(),
            namespace: MemoryNamespace::agent("assistant").unwrap(),
            format_version: 1,
            bundle_sha256: "a".repeat(64),
            expected_memory_count: 1,
            expected_relationship_count: 1,
            started_at_ms: 1_000,
        })
        .unwrap()
    }

    async fn create_memory(store: &SqliteSessionStore, id: &str) {
        store
            .create_memory(NewMemory {
                id: astra_core::MemoryId::new(id).unwrap(),
                namespace: MemoryNamespace::agent("assistant").unwrap(),
                kind: MemoryKind::Fact,
                title: Some("Imported test memory".into()),
                content: "A test fact with source lineage.".into(),
                tags: vec!["lineage".into()],
                provenance: MemoryProvenance {
                    origin: MemoryOrigin::Imported,
                    reference: Some("astra-import:obsidian-main-vault:source-note-1".into()),
                },
                confidence: 90,
                importance: 3,
                created_at_ms: 1_000,
                expires_at_ms: None,
            })
            .await
            .unwrap();
    }

    async fn create_user_memory(store: &SqliteSessionStore, id: &str) {
        store
            .create_memory(NewMemory {
                id: astra_core::MemoryId::new(id).unwrap(),
                namespace: MemoryNamespace::agent("assistant").unwrap(),
                kind: MemoryKind::Fact,
                title: Some("User memory".into()),
                content: "This memory was not imported from the source.".into(),
                tags: vec!["lineage".into()],
                provenance: MemoryProvenance {
                    origin: MemoryOrigin::UserProvided,
                    reference: None,
                },
                confidence: 95,
                importance: 3,
                created_at_ms: 1_000,
                expires_at_ms: None,
            })
            .await
            .unwrap();
    }

    async fn setup_batch(store: &SqliteSessionStore) -> astra_core::MemoryImportBatch {
        store
            .register_memory_source(source_request())
            .await
            .unwrap();
        store.begin_memory_import(import_manifest()).await.unwrap()
    }

    fn memory_lineage(batch_id: MemoryImportBatchId) -> MemorySourceLineageRecord {
        MemorySourceLineageRecord {
            source_key: "obsidian-main-vault".into(),
            batch_id: Some(batch_id),
            source_fingerprint: format!("srcm-{}", "b".repeat(64)),
            target: MemorySourceLineageTarget::Memory(
                astra_core::MemoryId::new("lineage-memory").unwrap(),
            ),
            outcome: MemorySourceLineageOutcome::Created,
            recorded_at_ms: 1_100,
        }
    }

    #[tokio::test]
    async fn memory_lineage_is_receipt_backed_idempotent_and_queryable() {
        let directory = TempDir::new().unwrap();
        let store = open_test_store(&directory).await;
        let batch = setup_batch(&store).await;
        create_memory(&store, "lineage-memory").await;
        let fingerprint = format!("srcm-{}", "b".repeat(64));
        store
            .record_memory_import_item(MemoryImportItemReceipt {
                batch_id: batch.manifest.id.clone(),
                source_id: fingerprint,
                target_id: astra_core::MemoryId::new("lineage-memory").unwrap(),
                outcome: MemoryImportItemOutcome::Created,
                conflict_code: None,
                recorded_at_ms: 1_100,
            })
            .await
            .unwrap();

        let first = MemorySourceLineageStore::record_memory_source_lineage(
            &store,
            memory_lineage(batch.manifest.id.clone()),
        )
        .await
        .unwrap();
        let retry = MemorySourceLineageStore::record_memory_source_lineage(
            &store,
            MemorySourceLineageRecord {
                outcome: MemorySourceLineageOutcome::AlreadyPresent,
                recorded_at_ms: 1_200,
                ..memory_lineage(batch.manifest.id.clone())
            },
        )
        .await
        .unwrap();
        assert_eq!(retry, first);
        assert_eq!(retry.outcome, MemorySourceLineageOutcome::Created);

        let by_source = store
            .list_memory_source_lineage(MemorySourceLineageQuery {
                source_key: Some("obsidian-main-vault".into()),
                batch_id: None,
                target: None,
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(by_source, vec![first.clone()]);

        let by_target = store
            .list_memory_source_lineage(MemorySourceLineageQuery {
                source_key: None,
                batch_id: None,
                target: Some(first.target.clone()),
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(by_target, vec![first.clone()]);

        let by_batch = store
            .list_memory_source_lineage(MemorySourceLineageQuery {
                source_key: None,
                batch_id: Some(batch.manifest.id),
                target: None,
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(by_batch, vec![first]);
        store.close().await;
    }

    #[tokio::test]
    async fn lineage_rejects_remapping_a_source_item_or_target() {
        let directory = TempDir::new().unwrap();
        let store = open_test_store(&directory).await;
        let batch = setup_batch(&store).await;
        create_memory(&store, "lineage-memory").await;
        create_memory(&store, "another-memory").await;
        store
            .record_memory_import_item(MemoryImportItemReceipt {
                batch_id: batch.manifest.id.clone(),
                source_id: format!("srcm-{}", "b".repeat(64)),
                target_id: astra_core::MemoryId::new("lineage-memory").unwrap(),
                outcome: MemoryImportItemOutcome::Created,
                conflict_code: None,
                recorded_at_ms: 1_100,
            })
            .await
            .unwrap();
        store
            .record_memory_source_lineage(memory_lineage(batch.manifest.id.clone()))
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER conversation_memory_context_snapshots_no_update")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER conversation_memory_context_snapshots_no_delete")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX idx_conversation_memory_context_session")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE conversation_memory_context_snapshots")
            .execute(&store.pool)
            .await
            .unwrap();

        assert!(store
            .record_memory_source_lineage(MemorySourceLineageRecord {
                target: MemorySourceLineageTarget::Memory(
                    astra_core::MemoryId::new("another-memory").unwrap(),
                ),
                ..memory_lineage(batch.manifest.id.clone())
            })
            .await
            .is_err());
        assert!(store
            .record_memory_source_lineage(MemorySourceLineageRecord {
                source_fingerprint: format!("srcm-{}", "c".repeat(64)),
                ..memory_lineage(batch.manifest.id)
            })
            .await
            .is_err());
        store.close().await;
    }

    #[tokio::test]
    async fn relationship_lineage_is_typed_and_requires_a_success_receipt() {
        let directory = TempDir::new().unwrap();
        let store = open_test_store(&directory).await;
        let batch = setup_batch(&store).await;
        create_memory(&store, "lineage-source").await;
        create_memory(&store, "lineage-target").await;
        store
            .create_memory_relation(NewMemoryRelation {
                id: astra_core::MemoryRelationId::new("lineage-relation").unwrap(),
                source_id: astra_core::MemoryId::new("lineage-source").unwrap(),
                target_id: astra_core::MemoryId::new("lineage-target").unwrap(),
                kind: MemoryRelationKind::RelatedTo,
                created_at_ms: 1_100,
            })
            .await
            .unwrap();
        let fingerprint = format!("srcr-{}", "d".repeat(64));
        store
            .record_memory_import_relationship(MemoryImportRelationshipReceipt {
                batch_id: batch.manifest.id.clone(),
                source_id: fingerprint,
                target_id: astra_core::MemoryRelationId::new("lineage-relation").unwrap(),
                outcome: MemoryImportRelationshipOutcome::Created,
                recorded_at_ms: 1_100,
            })
            .await
            .unwrap();

        let record = MemorySourceLineageRecord {
            source_key: "obsidian-main-vault".into(),
            batch_id: Some(batch.manifest.id),
            source_fingerprint: format!("srcr-{}", "d".repeat(64)),
            target: MemorySourceLineageTarget::Relationship(
                astra_core::MemoryRelationId::new("lineage-relation").unwrap(),
            ),
            outcome: MemorySourceLineageOutcome::Created,
            recorded_at_ms: 1_100,
        };
        let stored = store.record_memory_source_lineage(record).await.unwrap();
        assert_eq!(
            stored.target.object_kind(),
            MemorySourceLineageObjectKind::Relationship
        );
        store.close().await;
    }

    #[tokio::test]
    async fn lineage_rejects_memory_without_matching_imported_provenance() {
        let directory = TempDir::new().unwrap();
        let store = open_test_store(&directory).await;
        setup_batch(&store).await;
        create_user_memory(&store, "user-memory-lineage").await;

        let record = MemorySourceLineageRecord {
            source_key: "obsidian-main-vault".into(),
            batch_id: None,
            source_fingerprint: format!("srcm-{}", "e".repeat(64)),
            target: MemorySourceLineageTarget::Memory(
                astra_core::MemoryId::new("user-memory-lineage").unwrap(),
            ),
            outcome: MemorySourceLineageOutcome::AlreadyPresent,
            recorded_at_ms: 1_100,
        };
        assert!(store.record_memory_source_lineage(record).await.is_err());
        let records = store
            .list_memory_source_lineage(MemorySourceLineageQuery {
                source_key: Some("obsidian-main-vault".into()),
                batch_id: None,
                target: None,
                limit: 10,
            })
            .await
            .unwrap();
        assert!(records.is_empty());
        store.close().await;
    }

    #[tokio::test]
    async fn source_lineage_is_immutable_at_the_database_boundary() {
        let directory = TempDir::new().unwrap();
        let store = open_test_store(&directory).await;
        let batch = setup_batch(&store).await;
        create_memory(&store, "lineage-memory").await;
        store
            .record_memory_import_item(MemoryImportItemReceipt {
                batch_id: batch.manifest.id.clone(),
                source_id: format!("srcm-{}", "b".repeat(64)),
                target_id: astra_core::MemoryId::new("lineage-memory").unwrap(),
                outcome: MemoryImportItemOutcome::Created,
                conflict_code: None,
                recorded_at_ms: 1_100,
            })
            .await
            .unwrap();
        store
            .record_memory_source_lineage(memory_lineage(batch.manifest.id))
            .await
            .unwrap();

        let update = sqlx::query(
            "UPDATE memory_source_lineage SET target_id = 'tampered' WHERE source_key = ?1",
        )
        .bind("obsidian-main-vault")
        .execute(&store.pool)
        .await;
        assert!(update.is_err());
        let delete = sqlx::query("DELETE FROM memory_source_lineage WHERE source_key = ?1")
            .bind("obsidian-main-vault")
            .execute(&store.pool)
            .await;
        assert!(delete.is_err());
        store.close().await;
    }

    #[tokio::test]
    async fn schema_v15_to_v18_migration_preserves_source_registry_and_import_batch() {
        let directory = TempDir::new().unwrap();
        let database_path = directory.path().join("source-lineage.sqlite");
        let store = SqliteSessionStore::open(crate::SqliteStoreOptions::new(&database_path))
            .await
            .unwrap();
        let batch = setup_batch(&store).await;
        create_memory(&store, "lineage-memory").await;
        store
            .record_memory_import_item(MemoryImportItemReceipt {
                batch_id: batch.manifest.id.clone(),
                source_id: format!("srcm-{}", "b".repeat(64)),
                target_id: astra_core::MemoryId::new("lineage-memory").unwrap(),
                outcome: MemoryImportItemOutcome::Created,
                conflict_code: None,
                recorded_at_ms: 1_100,
            })
            .await
            .unwrap();
        store
            .record_memory_source_lineage(memory_lineage(batch.manifest.id.clone()))
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER conversation_memory_context_snapshots_no_update")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TRIGGER conversation_memory_context_snapshots_no_delete")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX idx_conversation_memory_context_session")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE conversation_memory_context_snapshots")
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
        sqlx::query("PRAGMA user_version = 15")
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
        assert_eq!(version, 18);
        assert!(migrated
            .get_memory_source("obsidian-main-vault")
            .await
            .unwrap()
            .is_some());
        assert!(migrated
            .get_memory_import_batch(batch.manifest.id.clone())
            .await
            .unwrap()
            .is_some());
        let lineage = migrated
            .list_memory_source_lineage(MemorySourceLineageQuery {
                source_key: Some("obsidian-main-vault".into()),
                batch_id: None,
                target: None,
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(lineage.len(), 1);
        assert_eq!(lineage[0].target.id(), "lineage-memory");
        migrated.close().await;
    }
}
