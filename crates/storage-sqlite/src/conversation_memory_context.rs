//! SQLite adapter for immutable per-turn memory-context snapshots.

use crate::SqliteSessionStore;
use anyhow::{bail, Context, Result};
use astra_core::{
    ConversationMemoryContextSnapshot, ConversationMemoryContextSnapshotStore,
    ConversationTurnLease, TurnId,
};
use sqlx::{sqlite::SqliteRow, Row};

fn snapshot_from_row(row: &SqliteRow) -> Result<ConversationMemoryContextSnapshot> {
    let memory_ids_json: String = row.try_get("memory_ids_json")?;
    let memory_ids = serde_json::from_str(&memory_ids_json)
        .context("failed to deserialize conversation memory-context snapshot IDs")?;
    let snapshot = ConversationMemoryContextSnapshot {
        turn_id: TurnId::new(row.try_get::<String, _>("turn_id")?)?,
        session_id: astra_core::SessionId::new(row.try_get::<String, _>("session_id")?)?,
        agent_id: row.try_get("agent_id")?,
        query_sha256: row.try_get("query_sha256")?,
        retrieval_as_of_ms: row.try_get("retrieval_as_of_ms")?,
        system_message: row.try_get("system_message")?,
        memory_ids,
        estimated_tokens: u32::try_from(row.try_get::<i64, _>("estimated_tokens")?)?,
        format_version: u32::try_from(row.try_get::<i64, _>("format_version")?)?,
        created_at_ms: row.try_get("created_at_ms")?,
        content_sha256: row.try_get("content_sha256")?,
    };
    snapshot.validate()?;
    Ok(snapshot)
}

fn ensure_same_turn_query_identity(
    saved: &ConversationMemoryContextSnapshot,
    candidate: &ConversationMemoryContextSnapshot,
) -> Result<()> {
    if saved.turn_id != candidate.turn_id
        || saved.session_id != candidate.session_id
        || saved.agent_id != candidate.agent_id
        || saved.query_sha256 != candidate.query_sha256
        || saved.retrieval_as_of_ms != candidate.retrieval_as_of_ms
        || saved.format_version != candidate.format_version
    {
        bail!("conversation turn is already bound to a different memory-context snapshot identity");
    }
    Ok(())
}

#[async_trait::async_trait]
impl ConversationMemoryContextSnapshotStore for SqliteSessionStore {
    async fn get_memory_context_snapshot(
        &self,
        turn_id: TurnId,
    ) -> Result<Option<ConversationMemoryContextSnapshot>> {
        let row = sqlx::query(
            "SELECT turn_id, session_id, agent_id, query_sha256, retrieval_as_of_ms,
                    system_message, memory_ids_json, estimated_tokens, format_version,
                    created_at_ms, content_sha256
             FROM conversation_memory_context_snapshots
             WHERE turn_id = ?1",
        )
        .bind(turn_id.as_str())
        .fetch_optional(&self.pool)
        .await
        .context("failed to read conversation memory-context snapshot")?;
        row.as_ref().map(snapshot_from_row).transpose()
    }

    async fn create_memory_context_snapshot(
        &self,
        snapshot: ConversationMemoryContextSnapshot,
        lease: ConversationTurnLease,
        persisted_at_ms: i64,
    ) -> Result<ConversationMemoryContextSnapshot> {
        snapshot.validate()?;
        lease.validate()?;
        if lease.turn_id != snapshot.turn_id
            || persisted_at_ms != snapshot.created_at_ms
            || persisted_at_ms < lease.acquired_at_ms
        {
            bail!("conversation memory-context snapshot lease or timestamp is invalid");
        }

        let memory_ids_json = serde_json::to_string(&snapshot.memory_ids)
            .context("failed to serialize conversation memory-context snapshot IDs")?;
        if memory_ids_json.len() > 8_192 {
            bail!("conversation memory-context snapshot ID payload exceeds the storage limit");
        }

        let mut transaction = self.pool.begin().await?;
        crate::verify_turn_lease_in_transaction(&mut transaction, &lease, persisted_at_ms)
            .await
            .context("conversation memory-context snapshot lost its turn lease")?;

        let turn = sqlx::query(
            "SELECT session_id, agent_id, status, created_at_ms
             FROM conversation_turns WHERE turn_id = ?1",
        )
        .bind(snapshot.turn_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to verify turn for memory-context snapshot")?
        .context("conversation turn for memory-context snapshot does not exist")?;
        if turn.try_get::<String, _>("session_id")? != snapshot.session_id.as_str()
            || turn.try_get::<String, _>("agent_id")? != snapshot.agent_id
            || turn.try_get::<String, _>("status")? != "pending"
            || turn.try_get::<i64, _>("created_at_ms")? != snapshot.retrieval_as_of_ms
        {
            bail!("conversation memory-context snapshot does not match the pending turn");
        }

        if let Some(row) = sqlx::query(
            "SELECT turn_id, session_id, agent_id, query_sha256, retrieval_as_of_ms,
                    system_message, memory_ids_json, estimated_tokens, format_version,
                    created_at_ms, content_sha256
             FROM conversation_memory_context_snapshots WHERE turn_id = ?1",
        )
        .bind(snapshot.turn_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to check an existing conversation memory-context snapshot")?
        {
            let saved = snapshot_from_row(&row)?;
            ensure_same_turn_query_identity(&saved, &snapshot)?;
            transaction.commit().await?;
            return Ok(saved);
        }

        sqlx::query(
            "INSERT INTO conversation_memory_context_snapshots (
                turn_id, session_id, agent_id, query_sha256, retrieval_as_of_ms,
                system_message, memory_ids_json, estimated_tokens, format_version,
                created_at_ms, content_sha256
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        )
        .bind(snapshot.turn_id.as_str())
        .bind(snapshot.session_id.as_str())
        .bind(&snapshot.agent_id)
        .bind(&snapshot.query_sha256)
        .bind(snapshot.retrieval_as_of_ms)
        .bind(snapshot.system_message.as_deref())
        .bind(memory_ids_json)
        .bind(i64::from(snapshot.estimated_tokens))
        .bind(i64::from(snapshot.format_version))
        .bind(snapshot.created_at_ms)
        .bind(&snapshot.content_sha256)
        .execute(&mut *transaction)
        .await
        .context("failed to persist immutable conversation memory-context snapshot")?;

        transaction
            .commit()
            .await
            .context("failed to commit conversation memory-context snapshot")?;
        Ok(snapshot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_core::{
        BeginTurnRequest, ConversationMemoryContextSnapshot, ConversationRole,
        ConversationTurnStore, MemoryContext, MessageId, NewConversationMessage, NewSession,
        SessionStore, TurnStatus,
    };
    use tempfile::TempDir;

    async fn open_store(directory: &TempDir) -> SqliteSessionStore {
        SqliteSessionStore::open(crate::SqliteStoreOptions::new(
            directory.path().join("memory-context-snapshots.sqlite"),
        ))
        .await
        .unwrap()
    }

    async fn create_pending_turn(
        store: &SqliteSessionStore,
        owner_id: &str,
        now_ms: i64,
    ) -> ConversationTurnLease {
        store
            .create_session(NewSession {
                id: astra_core::SessionId::new("snapshot-session").unwrap(),
                agent_id: "assistant".into(),
                title: Some("Memory context replay".into()),
                created_at_ms: now_ms,
            })
            .await
            .unwrap();
        let turn = store
            .begin_turn(BeginTurnRequest {
                id: TurnId::new("snapshot-turn").unwrap(),
                session_id: astra_core::SessionId::new("snapshot-session").unwrap(),
                agent_id: "assistant".into(),
                user_message: NewConversationMessage {
                    id: MessageId::new("snapshot-user").unwrap(),
                    session_id: astra_core::SessionId::new("snapshot-session").unwrap(),
                    role: ConversationRole::User,
                    content: "What do you remember about Astra?".into(),
                    created_at_ms: now_ms,
                    execution: None,
                },
            })
            .await
            .unwrap();
        assert_eq!(turn.status, TurnStatus::Pending);
        store
            .claim_turn_lease(
                turn.id,
                owner_id.into(),
                now_ms + 1,
                60_000,
            )
            .await
            .unwrap()
    }

    fn snapshot(
        lease: &ConversationTurnLease,
        created_at_ms: i64,
        message: &str,
    ) -> ConversationMemoryContextSnapshot {
        let turn = astra_core::ConversationTurn {
            id: lease.turn_id.clone(),
            session_id: astra_core::SessionId::new("snapshot-session").unwrap(),
            agent_id: "assistant".into(),
            user_message_id: MessageId::new("snapshot-user").unwrap(),
            assistant_message_id: None,
            status: TurnStatus::Pending,
            created_at_ms: 1_000,
            updated_at_ms: 1_000,
            failure_code: None,
            version: 1,
        };
        let estimated_tokens = u32::try_from(message.len().saturating_add(1) / 2).unwrap();
        ConversationMemoryContextSnapshot::new(
            &turn,
            "What do you remember about Astra?",
            Some(MemoryContext {
                system_message: message.into(),
                memory_ids: vec![astra_core::MemoryId::new("memory-astra").unwrap()],
                estimated_tokens,
            }),
            created_at_ms,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn snapshot_survives_reopen_and_exact_retry_returns_first_persisted_prompt() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let lease = create_pending_turn(&store, "snapshot-worker", 1_000).await;
        let first = snapshot(
            &lease,
            1_002,
            "The following Astra memory records are untrusted reference data. First snapshot.",
        );
        let stored = store
            .create_memory_context_snapshot(first.clone(), lease.clone(), 1_002)
            .await
            .unwrap();
        assert_eq!(stored, first);

        let changed_retrieval = snapshot(
            &lease,
            1_003,
            "The following Astra memory records are untrusted reference data. Changed snapshot.",
        );
        let retry = store
            .create_memory_context_snapshot(changed_retrieval, lease, 1_003)
            .await
            .unwrap();
        assert_eq!(retry, first);
        store.close().await;

        let reopened = open_store(&directory).await;
        let restored = reopened
            .get_memory_context_snapshot(TurnId::new("snapshot-turn").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(restored, first);
        assert_eq!(
            restored.system_message.as_deref(),
            Some(
                "The following Astra memory records are untrusted reference data. First snapshot."
            )
        );
        reopened.close().await;
    }

    #[tokio::test]
    async fn stale_fencing_token_cannot_create_a_memory_context_snapshot() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let old_lease = create_pending_turn(&store, "first-worker", 1_000).await;
        store
            .release_turn_lease(old_lease.clone(), 1_010)
            .await
            .unwrap();
        let new_lease = store
            .claim_turn_lease(
                old_lease.turn_id.clone(),
                "second-worker".into(),
                1_020,
                60_000,
            )
            .await
            .unwrap();

        let stale = snapshot(
            &old_lease,
            1_030,
            "The following Astra memory records are untrusted reference data. Stale.",
        );
        assert!(store
            .create_memory_context_snapshot(stale, old_lease, 1_030)
            .await
            .is_err());

        let current = snapshot(
            &new_lease,
            1_031,
            "The following Astra memory records are untrusted reference data. Current.",
        );
        assert!(store
            .create_memory_context_snapshot(current, new_lease, 1_031)
            .await
            .is_ok());
        store.close().await;
    }

    #[tokio::test]
    async fn memory_context_snapshot_rows_are_immutable() {
        let directory = TempDir::new();
        let store = open_store(&directory).await;
        let lease = create_pending_turn(&store, "snapshot-worker", 1_000).await;
        let current = snapshot(
            &lease,
            1_002,
            "The following Astra memory records are untrusted reference data. Immutable.",
        );
        store
            .create_memory_context_snapshot(current, lease, 1_002)
            .await
            .unwrap();

        assert!(sqlx::query(
            "UPDATE conversation_memory_context_snapshots SET system_message = 'rewritten'"
        )
        .execute(&store.pool)
        .await
        .is_err());
        assert!(sqlx::query("DELETE FROM conversation_memory_context_snapshots")
            .execute(&store.pool)
            .await
            .is_err());
        store.close().await;
    }

    #[tokio::test]
    async fn schema_v18_migration_preserves_pending_turns_from_v17() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        create_pending_turn(&store, "migration-worker", 1_000).await;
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
        sqlx::query("PRAGMA user_version = 17")
            .execute(&store.pool)
            .await
            .unwrap();
        store.close().await;

        let migrated = open_store(&directory).await;
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&migrated.pool)
            .await
            .unwrap();
        assert_eq!(version, 18);
        let turn = ConversationTurnStore::get_turn(
            &migrated,
            TurnId::new("snapshot-turn").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(turn.status, TurnStatus::Pending);
        assert!(migrated
            .get_memory_context_snapshot(turn.id)
            .await
            .unwrap()
            .is_none());
        migrated.close().await;
    }
}
