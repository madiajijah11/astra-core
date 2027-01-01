//! SQLite implementation of the durable memory import journal.

use crate::SqliteSessionStore;
use anyhow::{bail, Context, Result};
use astra_core::{
    MemoryImportBatch, MemoryImportBatchId, MemoryImportBatchStatus, MemoryImportConflictCode,
    MemoryImportDetails, MemoryImportItemOutcome, MemoryImportItemReceipt,
    MemoryImportJournalErrorCode, MemoryImportJournalStore, MemoryImportListQuery,
    MemoryImportManifest, MemoryImportRelationshipOutcome, MemoryImportRelationshipReceipt,
    MemoryNamespace,
};
use sqlx::{sqlite::SqliteRow, Row};

fn namespace_columns(namespace: &MemoryNamespace) -> (&'static str, &str) {
    match namespace {
        MemoryNamespace::Shared => ("shared", ""),
        MemoryNamespace::Agent { agent_id } => ("agent", agent_id.as_str()),
    }
}

fn namespace_from_columns(kind: &str, agent_id: &str) -> Result<MemoryNamespace> {
    match kind {
        "shared" if agent_id.is_empty() => Ok(MemoryNamespace::Shared),
        "agent" => MemoryNamespace::agent(agent_id.to_owned()),
        _ => bail!("SQLite memory import namespace is invalid"),
    }
}

fn manifest_from_row(row: &SqliteRow) -> Result<MemoryImportManifest> {
    let namespace = namespace_from_columns(
        row.try_get::<String, _>("namespace_kind")?.as_str(),
        row.try_get::<String, _>("namespace_agent_id")?.as_str(),
    )?;
    let manifest = MemoryImportManifest::new(
        row.try_get("source_key")?,
        row.try_get("agent_id")?,
        namespace,
        u32::try_from(row.try_get::<i64, _>("format_version")?)?,
        row.try_get("bundle_sha256")?,
        u32::try_from(row.try_get::<i64, _>("expected_memory_count")?)?,
        u32::try_from(row.try_get::<i64, _>("expected_relationship_count")?)?,
        row.try_get("started_at_ms")?,
    )?;
    let stored_id = MemoryImportBatchId::new(row.try_get::<String, _>("batch_id")?)?;
    if stored_id != manifest.id {
        bail!("SQLite memory import batch identity does not match its manifest");
    }
    Ok(manifest)
}

fn batch_from_row(row: &SqliteRow) -> Result<MemoryImportBatch> {
    let batch = MemoryImportBatch {
        manifest: manifest_from_row(row)?,
        status: MemoryImportBatchStatus::from_db_str(
            row.try_get::<String, _>("status")?.as_str(),
        )?,
        completed_at_ms: row.try_get("completed_at_ms")?,
        created_count: u32::try_from(row.try_get::<i64, _>("created_count")?)?,
        already_present_count: u32::try_from(row.try_get::<i64, _>("already_present_count")?)?,
        conflict_count: u32::try_from(row.try_get::<i64, _>("conflict_count")?)?,
        relationships_created_count: u32::try_from(
            row.try_get::<i64, _>("relationships_created_count")?,
        )?,
        relationships_already_present_count: u32::try_from(
            row.try_get::<i64, _>("relationships_already_present_count")?,
        )?,
        last_error_code: row
            .try_get::<Option<String>, _>("last_error_code")?
            .map(|value| MemoryImportJournalErrorCode::from_db_str(&value))
            .transpose()?,
    };
    batch.validate()?;
    Ok(batch)
}

fn same_manifest_identity(
    existing: &MemoryImportManifest,
    requested: &MemoryImportManifest,
) -> bool {
    existing.id == requested.id
        && existing.source_key == requested.source_key
        && existing.agent_id == requested.agent_id
        && existing.namespace == requested.namespace
        && existing.format_version == requested.format_version
        && existing.bundle_sha256 == requested.bundle_sha256
        && existing.expected_memory_count == requested.expected_memory_count
        && existing.expected_relationship_count == requested.expected_relationship_count
}

async fn get_batch(
    pool: &sqlx::SqlitePool,
    id: &MemoryImportBatchId,
) -> Result<Option<MemoryImportBatch>> {
    let row = sqlx::query("SELECT * FROM memory_import_batches WHERE batch_id = ?1")
        .bind(id.as_str())
        .fetch_optional(pool)
        .await
        .context("failed to read memory import batch")?;
    row.as_ref().map(batch_from_row).transpose()
}

async fn get_batch_tx(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    id: &MemoryImportBatchId,
) -> Result<MemoryImportBatch> {
    let row = sqlx::query("SELECT * FROM memory_import_batches WHERE batch_id = ?1")
        .bind(id.as_str())
        .fetch_optional(&mut **transaction)
        .await
        .context("failed to read memory import batch in transaction")?
        .with_context(|| format!("memory import batch '{}' does not exist", id))?;
    batch_from_row(&row)
}

fn memory_receipt_from_row(row: SqliteRow) -> Result<MemoryImportItemReceipt> {
    let receipt = MemoryImportItemReceipt {
        batch_id: MemoryImportBatchId::new(row.try_get::<String, _>("batch_id")?)?,
        source_id: row.try_get("source_id")?,
        target_id: astra_core::MemoryId::new(row.try_get::<String, _>("target_memory_id")?)?,
        outcome: MemoryImportItemOutcome::from_db_str(
            row.try_get::<String, _>("outcome")?.as_str(),
        )?,
        conflict_code: row
            .try_get::<Option<String>, _>("conflict_code")?
            .map(|value| MemoryImportConflictCode::from_db_str(&value))
            .transpose()?,
        recorded_at_ms: row.try_get("recorded_at_ms")?,
    };
    receipt.validate()?;
    Ok(receipt)
}

fn relationship_receipt_from_row(row: SqliteRow) -> Result<MemoryImportRelationshipReceipt> {
    let receipt = MemoryImportRelationshipReceipt {
        batch_id: MemoryImportBatchId::new(row.try_get::<String, _>("batch_id")?)?,
        source_id: row.try_get("source_id")?,
        target_id: astra_core::MemoryRelationId::new(row.try_get::<String, _>("target_relation_id")?)?,
        outcome: MemoryImportRelationshipOutcome::from_db_str(
            row.try_get::<String, _>("outcome")?.as_str(),
        )?,
        recorded_at_ms: row.try_get("recorded_at_ms")?,
    };
    receipt.validate()?;
    Ok(receipt)
}

fn same_memory_receipt(
    existing: &MemoryImportItemReceipt,
    requested: &MemoryImportItemReceipt,
) -> bool {
    existing.batch_id == requested.batch_id
        && existing.source_id == requested.source_id
        && existing.target_id == requested.target_id
        && existing.outcome == requested.outcome
        && existing.conflict_code == requested.conflict_code
}

fn same_relationship_receipt(
    existing: &MemoryImportRelationshipReceipt,
    requested: &MemoryImportRelationshipReceipt,
) -> bool {
    existing.batch_id == requested.batch_id
        && existing.source_id == requested.source_id
        && existing.target_id == requested.target_id
        && existing.outcome == requested.outcome
}

#[async_trait::async_trait]
impl MemoryImportJournalStore for SqliteSessionStore {
    async fn begin_memory_import(&self, manifest: MemoryImportManifest) -> Result<MemoryImportBatch> {
        manifest.validate()?;
        let (namespace_kind, namespace_agent_id) = namespace_columns(&manifest.namespace);
        let mut transaction = self.pool.begin().await?;

        sqlx::query(
            r#"
            INSERT INTO memory_import_batches (
                batch_id, source_key, agent_id, namespace_kind, namespace_agent_id,
                format_version, bundle_sha256, expected_memory_count,
                expected_relationship_count, started_at_ms, status
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'in_progress')
            ON CONFLICT(batch_id) DO NOTHING
            "#,
        )
        .bind(manifest.id.as_str())
        .bind(&manifest.source_key)
        .bind(&manifest.agent_id)
        .bind(namespace_kind)
        .bind(namespace_agent_id)
        .bind(i64::from(manifest.format_version))
        .bind(&manifest.bundle_sha256)
        .bind(i64::from(manifest.expected_memory_count))
        .bind(i64::from(manifest.expected_relationship_count))
        .bind(manifest.started_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to begin memory import journal batch")?;

        let row = sqlx::query("SELECT * FROM memory_import_batches WHERE batch_id = ?1")
            .bind(manifest.id.as_str())
            .fetch_one(&mut *transaction)
            .await
            .context("failed to read created memory import batch")?;
        let batch = batch_from_row(&row)?;
        if !same_manifest_identity(&batch.manifest, &manifest) {
            bail!("memory import batch ID is already bound to a different manifest");
        }
        transaction.commit().await?;
        Ok(batch)
    }

    async fn get_memory_import_batch(
        &self,
        id: MemoryImportBatchId,
    ) -> Result<Option<MemoryImportBatch>> {
        get_batch(&self.pool, &id).await
    }

    async fn record_memory_import_item(
        &self,
        receipt: MemoryImportItemReceipt,
    ) -> Result<MemoryImportItemReceipt> {
        receipt.validate()?;
        let mut transaction = self.pool.begin().await?;
        let batch = get_batch_tx(&mut transaction, &receipt.batch_id).await?;

        let existing = sqlx::query(
            "SELECT * FROM memory_import_items WHERE batch_id = ?1 AND source_id = ?2",
        )
        .bind(receipt.batch_id.as_str())
        .bind(&receipt.source_id)
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to check existing memory import receipt")?;
        if let Some(row) = existing {
            let existing = memory_receipt_from_row(row)?;
            if !same_memory_receipt(&existing, &receipt) {
                bail!("memory import receipt replay conflicts with its immutable prior outcome");
            }
            transaction.commit().await?;
            return Ok(existing);
        }

        if batch.status != MemoryImportBatchStatus::InProgress {
            bail!("memory import batch is not accepting new item receipts");
        }
        let current_count = batch.created_count + batch.already_present_count + batch.conflict_count;
        if current_count >= batch.manifest.expected_memory_count {
            bail!("memory import batch already has all expected memory receipts");
        }

        sqlx::query(
            "INSERT INTO memory_import_items (
                batch_id, source_id, target_memory_id, outcome, conflict_code, recorded_at_ms
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )
        .bind(receipt.batch_id.as_str())
        .bind(&receipt.source_id)
        .bind(receipt.target_id.as_str())
        .bind(receipt.outcome.as_db_str())
        .bind(receipt.conflict_code.map(MemoryImportConflictCode::as_db_str))
        .bind(receipt.recorded_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to write memory import item receipt")?;

        let updated = sqlx::query(
            "UPDATE memory_import_batches SET
                created_count = created_count + CASE WHEN ?2 = 'created' THEN 1 ELSE 0 END,
                already_present_count = already_present_count + CASE WHEN ?2 = 'already_present' THEN 1 ELSE 0 END,
                conflict_count = conflict_count + CASE WHEN ?2 = 'conflict' THEN 1 ELSE 0 END
             WHERE batch_id = ?1 AND status = 'in_progress'",
        )
        .bind(receipt.batch_id.as_str())
        .bind(receipt.outcome.as_db_str())
        .execute(&mut *transaction)
        .await?;
        if updated.rows_affected() != 1 {
            bail!("memory import batch changed state while recording an item receipt");
        }
        transaction.commit().await?;
        Ok(receipt)
    }

    async fn record_memory_import_relationship(
        &self,
        receipt: MemoryImportRelationshipReceipt,
    ) -> Result<MemoryImportRelationshipReceipt> {
        receipt.validate()?;
        let mut transaction = self.pool.begin().await?;
        let batch = get_batch_tx(&mut transaction, &receipt.batch_id).await?;

        let existing = sqlx::query(
            "SELECT * FROM memory_import_relationships WHERE batch_id = ?1 AND source_id = ?2",
        )
        .bind(receipt.batch_id.as_str())
        .bind(&receipt.source_id)
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to check existing memory import relationship receipt")?;
        if let Some(row) = existing {
            let existing = relationship_receipt_from_row(row)?;
            if !same_relationship_receipt(&existing, &receipt) {
                bail!("memory import relationship receipt replay conflicts with its immutable prior outcome");
            }
            transaction.commit().await?;
            return Ok(existing);
        }

        if batch.status != MemoryImportBatchStatus::InProgress {
            bail!("memory import batch is not accepting new relationship receipts");
        }
        let current_count =
            batch.relationships_created_count + batch.relationships_already_present_count;
        if current_count >= batch.manifest.expected_relationship_count {
            bail!("memory import batch already has all expected relationship receipts");
        }

        sqlx::query(
            "INSERT INTO memory_import_relationships (
                batch_id, source_id, target_relation_id, outcome, recorded_at_ms
            ) VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(receipt.batch_id.as_str())
        .bind(&receipt.source_id)
        .bind(receipt.target_id.as_str())
        .bind(receipt.outcome.as_db_str())
        .bind(receipt.recorded_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to write memory import relationship receipt")?;

        let updated = sqlx::query(
            "UPDATE memory_import_batches SET
                relationships_created_count = relationships_created_count + CASE WHEN ?2 = 'created' THEN 1 ELSE 0 END,
                relationships_already_present_count = relationships_already_present_count + CASE WHEN ?2 = 'already_present' THEN 1 ELSE 0 END
             WHERE batch_id = ?1 AND status = 'in_progress'",
        )
        .bind(receipt.batch_id.as_str())
        .bind(receipt.outcome.as_db_str())
        .execute(&mut *transaction)
        .await?;
        if updated.rows_affected() != 1 {
            bail!("memory import batch changed state while recording a relationship receipt");
        }
        transaction.commit().await?;
        Ok(receipt)
    }

    async fn mark_memory_import_blocked(
        &self,
        id: MemoryImportBatchId,
        completed_at_ms: i64,
        error_code: MemoryImportJournalErrorCode,
    ) -> Result<MemoryImportBatch> {
        if completed_at_ms < 0 {
            bail!("memory import completion timestamp must not be negative");
        }
        let mut transaction = self.pool.begin().await?;
        let current = get_batch_tx(&mut transaction, &id).await?;
        if current.status == MemoryImportBatchStatus::Blocked {
            transaction.commit().await?;
            return Ok(current);
        }
        if current.status != MemoryImportBatchStatus::InProgress {
            bail!("only an in-progress memory import can be blocked");
        }
        if completed_at_ms < current.manifest.started_at_ms {
            bail!("memory import completion cannot precede its start");
        }
        sqlx::query(
            "UPDATE memory_import_batches SET status = 'blocked',
                completed_at_ms = ?2, last_error_code = ?3
             WHERE batch_id = ?1 AND status = 'in_progress'",
        )
        .bind(id.as_str())
        .bind(completed_at_ms)
        .bind(error_code.as_db_str())
        .execute(&mut *transaction)
        .await
        .context("failed to block conflicting memory import batch")?;
        let batch = get_batch_tx(&mut transaction, &id).await?;
        transaction.commit().await?;
        Ok(batch)
    }

    async fn mark_memory_import_interrupted(
        &self,
        id: MemoryImportBatchId,
        error_code: MemoryImportJournalErrorCode,
    ) -> Result<MemoryImportBatch> {
        let mut transaction = self.pool.begin().await?;
        let current = get_batch_tx(&mut transaction, &id).await?;
        if current.status != MemoryImportBatchStatus::InProgress {
            bail!("only an in-progress memory import can be marked interrupted");
        }
        sqlx::query(
            "UPDATE memory_import_batches SET last_error_code = ?2
             WHERE batch_id = ?1 AND status = 'in_progress'",
        )
        .bind(id.as_str())
        .bind(error_code.as_db_str())
        .execute(&mut *transaction)
        .await
        .context("failed to record memory import interruption")?;
        let batch = get_batch_tx(&mut transaction, &id).await?;
        transaction.commit().await?;
        Ok(batch)
    }

    async fn complete_memory_import(
        &self,
        id: MemoryImportBatchId,
        completed_at_ms: i64,
    ) -> Result<MemoryImportBatch> {
        if completed_at_ms < 0 {
            bail!("memory import completion timestamp must not be negative");
        }
        let mut transaction = self.pool.begin().await?;
        let current = get_batch_tx(&mut transaction, &id).await?;
        if current.status == MemoryImportBatchStatus::Completed {
            transaction.commit().await?;
            return Ok(current);
        }
        if current.status != MemoryImportBatchStatus::InProgress {
            bail!("blocked memory import batch cannot be completed");
        }
        if completed_at_ms < current.manifest.started_at_ms {
            bail!("memory import completion cannot precede its start");
        }
        let complete = sqlx::query(
            "UPDATE memory_import_batches SET status = 'completed',
                completed_at_ms = ?2, last_error_code = NULL
             WHERE batch_id = ?1 AND status = 'in_progress' AND conflict_count = 0
               AND created_count + already_present_count = expected_memory_count
               AND relationships_created_count + relationships_already_present_count
                    = expected_relationship_count",
        )
        .bind(id.as_str())
        .bind(completed_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to complete memory import batch")?;
        if complete.rows_affected() != 1 {
            bail!("memory import cannot complete until all expected receipts are present");
        }
        let batch = get_batch_tx(&mut transaction, &id).await?;
        transaction.commit().await?;
        Ok(batch)
    }

    async fn list_memory_import_batches(
        &self,
        query: MemoryImportListQuery,
    ) -> Result<Vec<MemoryImportBatch>> {
        query.validate()?;
        let namespace = query.namespace.as_ref().map(namespace_columns);
        let row_filter = namespace.map(|(kind, agent)| (kind.to_owned(), agent.to_owned()));
        let rows = sqlx::query(
            "SELECT * FROM memory_import_batches
             WHERE (?1 IS NULL OR source_key = ?1)
               AND (?2 IS NULL OR namespace_kind = ?2)
               AND (?3 IS NULL OR namespace_agent_id = ?3)
             ORDER BY started_at_ms DESC, batch_id ASC LIMIT ?4",
        )
        .bind(query.source_key)
        .bind(row_filter.as_ref().map(|value| value.0.as_str()))
        .bind(row_filter.as_ref().map(|value| value.1.as_str()))
        .bind(i64::from(query.limit))
        .fetch_all(&self.pool)
        .await
        .context("failed to list memory import batches")?;
        rows.iter().map(batch_from_row).collect()
    }

    async fn get_memory_import_details(
        &self,
        id: MemoryImportBatchId,
    ) -> Result<Option<MemoryImportDetails>> {
        let Some(batch) = get_batch(&self.pool, &id).await? else {
            return Ok(None);
        };
        let memory_rows = sqlx::query(
            "SELECT * FROM memory_import_items WHERE batch_id = ?1 ORDER BY source_id ASC",
        )
        .bind(id.as_str())
        .fetch_all(&self.pool)
        .await
        .context("failed to list memory import item receipts")?;
        let relationship_rows = sqlx::query(
            "SELECT * FROM memory_import_relationships WHERE batch_id = ?1 ORDER BY source_id ASC",
        )
        .bind(id.as_str())
        .fetch_all(&self.pool)
        .await
        .context("failed to list memory import relationship receipts")?;
        Ok(Some(MemoryImportDetails {
            batch,
            memory_items: memory_rows
                .into_iter()
                .map(memory_receipt_from_row)
                .collect::<Result<Vec<_>>>()?,
            relationships: relationship_rows
                .into_iter()
                .map(relationship_receipt_from_row)
                .collect::<Result<Vec<_>>>()?,
        }))
    }
}
