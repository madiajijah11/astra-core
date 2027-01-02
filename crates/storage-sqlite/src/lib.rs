//! SQLite implementation of Astra Core's provider-neutral SessionStore port.
//!
//! This crate owns the SQL schema, connection policy, migrations, and transaction
//! boundaries. No SQLx or SQLite type is exposed by astra-core.

use anyhow::{bail, Context, Result};
use astra_core::{
    cosine_similarity, memory_content_sha256, memory_query_terms, memory_relevance_score,
    sort_memory_search_results, sort_memory_vector_search_results, ApproveMemoryReviewRequest,
    ArchiveMemoryRequest, AssistantExecutionMetadata, BeginTurnRequest, CompleteTurnRequest,
    ConsumeToolApprovalRequest, ConversationMessage, ConversationRole, ConversationTurn,
    ConversationTurnLease, ConversationTurnStore, EmbeddingModel, EmbeddingVector, FailTurnRequest,
    MemoryConsolidationSourceSnapshot, MemoryEmbedding, MemoryId, MemoryKind,
    MemoryMaintenanceCheckpoint, MemoryMaintenanceFailureCode, MemoryMaintenanceLease,
    MemoryMaintenanceSchedule, MemoryMaintenanceScheduleId, MemoryMaintenanceStore,
    MemoryNamespace, MemoryOrigin, MemoryProvenance, MemoryRecord, MemoryRelation,
    MemoryRelationId, MemoryRelationKind, MemoryRelationStore, MemoryReviewCandidate,
    MemoryReviewDecision, MemoryReviewId, MemoryReviewListQuery, MemoryReviewStatus,
    MemoryReviewStore, MemoryScanQuery, MemoryScanStore, MemorySearchQuery, MemorySearchResult,
    MemorySearchScope, MemoryStatus, MemoryStore, MemorySupersession, MemoryVectorSearchQuery,
    MemoryVectorSearchResult, MemoryVectorStore, MessageId, MessageListQuery,
    NewConversationMessage, NewMemory, NewMemoryRelation, NewSession, PendingTurnQuery,
    RejectMemoryReviewRequest, Session, SessionId, SessionListQuery, SessionStatus, SessionStore,
    SubmitMemoryReviewRequest, SupersedeMemoryRequest, ToolApprovalDecision,
    ToolApprovalDecisionRequest, ToolApprovalId, ToolApprovalRecord, ToolApprovalStatus,
    ToolApprovalStore, ToolApprovalStoreError, ToolApprovalStoreErrorCode, ToolAuditEvent,
    ToolAuditEventKind, ToolAuditSink, ToolBatchCheckpoint, ToolBatchCheckpointState, ToolCallId,
    ToolCheckpointCall, ToolErrorCode, ToolExecutionLedger, ToolExecutionLedgerRecord,
    ToolExecutionLedgerStatus, ToolExecutionResolution, ToolId, ToolResultCheckpoint,
    TurnFailureCode, TurnId, TurnStatus, UpdateMemoryRequest, MAX_EMBEDDING_DIMENSIONS,
    MAX_PAGE_SIZE,
};
use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteRow},
    Row, SqlitePool,
};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

mod conversation_memory_context;
mod import_journal;
mod maintenance;
mod operations;
mod source_governance;

mod source_lifecycle;
mod source_lifecycle_automation;
mod source_lineage;
pub use operations::{
    backup_database, restore_database, verify_database, BackupReport, DatabaseVerification,
    RestoreReport,
};
pub use maintenance::SqliteMemoryMaintenanceCandidateSource;

const SCHEMA_VERSION: i64 = 18;
/// Latest schema version understood by Astra Core; older versions 0 through 18 are migratable.
pub const CURRENT_SCHEMA_VERSION: i64 = SCHEMA_VERSION;
const MAX_SQLITE_INTEGER: i64 = i64::MAX;

/// Connection and durability settings for the SQLite session store.
#[derive(Debug, Clone)]
pub struct SqliteStoreOptions {
    database_path: PathBuf,
    max_connections: u32,
    busy_timeout: Duration,
}

impl SqliteStoreOptions {
    /// Create options for a file-backed SQLite database.
    pub fn new(database_path: impl Into<PathBuf>) -> Self {
        Self {
            database_path: database_path.into(),
            max_connections: 8,
            busy_timeout: Duration::from_secs(10),
        }
    }

    /// Maximum number of pooled connections. SQLite still serializes writers.
    pub fn with_max_connections(mut self, max_connections: u32) -> Self {
        self.max_connections = max_connections;
        self
    }

    /// Maximum time a connection waits for another SQLite writer to release its lock.
    pub fn with_busy_timeout(mut self, busy_timeout: Duration) -> Self {
        self.busy_timeout = busy_timeout;
        self
    }

    pub fn database_path(&self) -> &Path {
        &self.database_path
    }

    fn validate(&self) -> Result<()> {
        if self.database_path.as_os_str().is_empty() {
            bail!("SQLite database_path must not be empty");
        }
        if self.max_connections == 0 {
            bail!("SQLite max_connections must be greater than zero");
        }
        if self.busy_timeout.is_zero() {
            bail!("SQLite busy_timeout must be greater than zero");
        }
        Ok(())
    }
}

/// Durable SQLite-backed session storage.
#[derive(Clone)]
pub struct SqliteSessionStore {
    pool: SqlitePool,
}

impl SqliteSessionStore {
    /// Open a file-backed SQLite database, configure each connection, and migrate the schema.
    pub async fn open(options: SqliteStoreOptions) -> Result<Self> {
        options.validate()?;

        if let Some(parent) = options
            .database_path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            tokio::fs::create_dir_all(parent).await.with_context(|| {
                format!(
                    "failed to create SQLite database directory {}",
                    parent.display()
                )
            })?;
        }

        let connect_options = SqliteConnectOptions::new()
            .filename(&options.database_path)
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal)
            .busy_timeout(options.busy_timeout);

        let pool = SqlitePoolOptions::new()
            .max_connections(options.max_connections)
            .connect_with(connect_options)
            .await
            .with_context(|| {
                format!(
                    "failed to open SQLite session database {}",
                    options.database_path.display()
                )
            })?;

        if let Err(error) = migrate(&pool).await {
            pool.close().await;
            return Err(error).context("failed to migrate SQLite session database");
        }

        Ok(Self { pool })
    }

    /// Verify that the SQLite pool can execute a lightweight read query.
    pub async fn ping(&self) -> Result<()> {
        sqlx::query_scalar::<_, i64>("SELECT 1")
            .fetch_one(&self.pool)
            .await
            .context("SQLite readiness ping failed")?;
        Ok(())
    }

    /// Close all pooled connections and wait for in-flight operations to finish.
    pub async fn close(&self) {
        self.pool.close().await;
    }
}

async fn migrate(pool: &SqlitePool) -> Result<()> {
    let current_version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(pool)
        .await
        .context("failed to read SQLite schema version")?;

    if current_version > SCHEMA_VERSION {
        bail!(
            "SQLite session database schema version {current_version} is newer than supported version {SCHEMA_VERSION}"
        );
    }
    if current_version == SCHEMA_VERSION {
        return Ok(());
    }

    let mut transaction = pool
        .begin()
        .await
        .context("failed to begin SQLite schema migration")?;

    // Re-check after obtaining the transaction in case another process migrated first.
    let transaction_version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&mut *transaction)
        .await
        .context("failed to read SQLite schema version in migration transaction")?;

    match transaction_version {
        0 => {
            create_schema_v1(&mut transaction).await?;
            create_schema_v2(&mut transaction).await?;
            create_schema_v3(&mut transaction).await?;
            create_schema_v4(&mut transaction).await?;
            create_schema_v5(&mut transaction).await?;
            create_schema_v6(&mut transaction).await?;
            create_schema_v7(&mut transaction).await?;
            create_schema_v8(&mut transaction).await?;
            create_schema_v9(&mut transaction).await?;
            create_schema_v10(&mut transaction).await?;
            create_schema_v11(&mut transaction).await?;
            create_schema_v12(&mut transaction).await?;
            create_schema_v13(&mut transaction).await?;
            create_schema_v14(&mut transaction).await?;
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        1 => {
            create_schema_v2(&mut transaction).await?;
            create_schema_v3(&mut transaction).await?;
            create_schema_v4(&mut transaction).await?;
            create_schema_v5(&mut transaction).await?;
            create_schema_v6(&mut transaction).await?;
            create_schema_v7(&mut transaction).await?;
            create_schema_v8(&mut transaction).await?;
            create_schema_v9(&mut transaction).await?;
            create_schema_v10(&mut transaction).await?;
            create_schema_v11(&mut transaction).await?;
            create_schema_v12(&mut transaction).await?;
            create_schema_v13(&mut transaction).await?;
            create_schema_v14(&mut transaction).await?;
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        2 => {
            create_schema_v3(&mut transaction).await?;
            create_schema_v4(&mut transaction).await?;
            create_schema_v5(&mut transaction).await?;
            create_schema_v6(&mut transaction).await?;
            create_schema_v7(&mut transaction).await?;
            create_schema_v8(&mut transaction).await?;
            create_schema_v9(&mut transaction).await?;
            create_schema_v10(&mut transaction).await?;
            create_schema_v11(&mut transaction).await?;
            create_schema_v12(&mut transaction).await?;
            create_schema_v13(&mut transaction).await?;
            create_schema_v14(&mut transaction).await?;
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        3 => {
            create_schema_v4(&mut transaction).await?;
            create_schema_v5(&mut transaction).await?;
            create_schema_v6(&mut transaction).await?;
            create_schema_v7(&mut transaction).await?;
            create_schema_v8(&mut transaction).await?;
            create_schema_v9(&mut transaction).await?;
            create_schema_v10(&mut transaction).await?;
            create_schema_v11(&mut transaction).await?;
            create_schema_v12(&mut transaction).await?;
            create_schema_v13(&mut transaction).await?;
            create_schema_v14(&mut transaction).await?;
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        4 => {
            create_schema_v5(&mut transaction).await?;
            create_schema_v6(&mut transaction).await?;
            create_schema_v7(&mut transaction).await?;
            create_schema_v8(&mut transaction).await?;
            create_schema_v9(&mut transaction).await?;
            create_schema_v10(&mut transaction).await?;
            create_schema_v11(&mut transaction).await?;
            create_schema_v12(&mut transaction).await?;
            create_schema_v13(&mut transaction).await?;
            create_schema_v14(&mut transaction).await?;
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        5 => {
            create_schema_v6(&mut transaction).await?;
            create_schema_v7(&mut transaction).await?;
            create_schema_v8(&mut transaction).await?;
            create_schema_v9(&mut transaction).await?;
            create_schema_v10(&mut transaction).await?;
            create_schema_v11(&mut transaction).await?;
            create_schema_v12(&mut transaction).await?;
            create_schema_v13(&mut transaction).await?;
            create_schema_v14(&mut transaction).await?;
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        6 => {
            create_schema_v7(&mut transaction).await?;
            create_schema_v8(&mut transaction).await?;
            create_schema_v9(&mut transaction).await?;
            create_schema_v10(&mut transaction).await?;
            create_schema_v11(&mut transaction).await?;
            create_schema_v12(&mut transaction).await?;
            create_schema_v13(&mut transaction).await?;
            create_schema_v14(&mut transaction).await?;
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        7 => {
            create_schema_v8(&mut transaction).await?;
            create_schema_v9(&mut transaction).await?;
            create_schema_v10(&mut transaction).await?;
            create_schema_v11(&mut transaction).await?;
            create_schema_v12(&mut transaction).await?;
            create_schema_v13(&mut transaction).await?;
            create_schema_v14(&mut transaction).await?;
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        8 => {
            create_schema_v9(&mut transaction).await?;
            create_schema_v10(&mut transaction).await?;
            create_schema_v11(&mut transaction).await?;
            create_schema_v12(&mut transaction).await?;
            create_schema_v13(&mut transaction).await?;
            create_schema_v14(&mut transaction).await?;
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        9 => {
            create_schema_v10(&mut transaction).await?;
            create_schema_v11(&mut transaction).await?;
            create_schema_v12(&mut transaction).await?;
            create_schema_v13(&mut transaction).await?;
            create_schema_v14(&mut transaction).await?;
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        10 => {
            create_schema_v11(&mut transaction).await?;
            create_schema_v12(&mut transaction).await?;
            create_schema_v13(&mut transaction).await?;
            create_schema_v14(&mut transaction).await?;
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        11 => {
            create_schema_v12(&mut transaction).await?;
            create_schema_v13(&mut transaction).await?;
            create_schema_v14(&mut transaction).await?;
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        12 => {
            create_schema_v13(&mut transaction).await?;
            create_schema_v14(&mut transaction).await?;
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        13 => {
            create_schema_v14(&mut transaction).await?;
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        14 => {
            create_schema_v15(&mut transaction).await?;
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        15 => {
            create_schema_v16(&mut transaction).await?;
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        16 => {
            create_schema_v17(&mut transaction).await?;
            create_schema_v18(&mut transaction).await?;
        }
        17 => create_schema_v18(&mut transaction).await?,
        SCHEMA_VERSION => {}
        version => {
            bail!(
                "SQLite session database schema version {version} is unsupported; expected a version from 0 through {SCHEMA_VERSION}"
            );
        }
    }

    transaction
        .commit()
        .await
        .context("failed to commit SQLite schema migration")?;
    Ok(())
}

async fn create_schema_v1(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE sessions (
            id TEXT PRIMARY KEY NOT NULL,
            agent_id TEXT NOT NULL CHECK(length(trim(agent_id)) > 0),
            title TEXT CHECK(title IS NULL OR length(title) <= 200),
            status TEXT NOT NULL CHECK(status IN ('active', 'archived')),
            created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0),
            updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms >= created_at_ms),
            version INTEGER NOT NULL CHECK(version > 0)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create sessions table")?;

    sqlx::query(
        r#"
        CREATE INDEX idx_sessions_agent_status_created
        ON sessions(agent_id, status, created_at_ms, id)
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create session listing index")?;

    sqlx::query(
        r#"
        CREATE TABLE conversation_messages (
            id TEXT PRIMARY KEY NOT NULL,
            session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
            sequence INTEGER NOT NULL CHECK(sequence > 0),
            role TEXT NOT NULL CHECK(role IN ('user', 'assistant')),
            content TEXT NOT NULL CHECK(length(trim(content)) > 0),
            created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0),
            execution_json TEXT,
            UNIQUE(session_id, sequence),
            CHECK(role = 'assistant' OR execution_json IS NULL)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create conversation_messages table")?;

    sqlx::query(
        r#"
        CREATE INDEX idx_messages_session_sequence
        ON conversation_messages(session_id, sequence)
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create message history index")?;

    sqlx::query("PRAGMA user_version = 1")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 1")?;

    Ok(())
}

async fn create_schema_v2(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    // Composite parent key is required to guarantee that turn message references
    // belong to the same session as the turn.
    sqlx::query(
        r#"
        CREATE UNIQUE INDEX idx_messages_id_session
        ON conversation_messages(id, session_id)
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create composite message/session key")?;

    sqlx::query(
        r#"
        CREATE TABLE conversation_turns (
            turn_id TEXT PRIMARY KEY NOT NULL,
            session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
            agent_id TEXT NOT NULL CHECK(length(trim(agent_id)) > 0),
            user_message_id TEXT NOT NULL UNIQUE,
            assistant_message_id TEXT UNIQUE,
            status TEXT NOT NULL CHECK(status IN ('pending', 'completed', 'failed')),
            created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0),
            updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms >= created_at_ms),
            failure_code TEXT CHECK(
                failure_code IS NULL OR (
                    length(failure_code) BETWEEN 1 AND 64
                    AND failure_code NOT GLOB '*[^A-Za-z0-9_.-]*'
                )
            ),
            version INTEGER NOT NULL CHECK(version > 0),
            FOREIGN KEY(user_message_id, session_id)
                REFERENCES conversation_messages(id, session_id),
            FOREIGN KEY(assistant_message_id, session_id)
                REFERENCES conversation_messages(id, session_id),
            CHECK(
                (status = 'pending' AND assistant_message_id IS NULL AND failure_code IS NULL)
                OR
                (status = 'completed' AND assistant_message_id IS NOT NULL AND failure_code IS NULL)
                OR
                (status = 'failed' AND assistant_message_id IS NULL AND failure_code IS NOT NULL)
            )
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create conversation_turns table")?;

    sqlx::query(
        r#"
        CREATE UNIQUE INDEX idx_one_pending_turn_per_session
        ON conversation_turns(session_id)
        WHERE status = 'pending'
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create pending-turn uniqueness index")?;

    sqlx::query(
        r#"
        CREATE INDEX idx_pending_turns_recovery
        ON conversation_turns(status, created_at_ms, turn_id)
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create pending-turn recovery index")?;

    sqlx::query("PRAGMA user_version = 2")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 2")?;

    Ok(())
}

async fn create_schema_v3(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE tool_execution_ledger (
            call_id TEXT PRIMARY KEY NOT NULL,
            tool_id TEXT NOT NULL CHECK(length(tool_id) BETWEEN 1 AND 128),
            agent_id TEXT NOT NULL CHECK(length(agent_id) BETWEEN 1 AND 128),
            session_id TEXT,
            status TEXT NOT NULL CHECK(status IN (
                'started', 'completed', 'failed', 'denied', 'unknown',
                'reconciled_completed', 'reconciled_failed', 'reconciled_not_executed'
            )),
            first_seen_at_ms INTEGER NOT NULL CHECK(first_seen_at_ms >= 0),
            updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms >= first_seen_at_ms),
            duration_ms INTEGER CHECK(duration_ms IS NULL OR duration_ms >= 0),
            failure_code TEXT CHECK(
                failure_code IS NULL OR (
                    length(failure_code) BETWEEN 1 AND 64
                    AND failure_code NOT GLOB '*[^A-Za-z0-9_.-]*'
                )
            ),
            execution_started INTEGER NOT NULL CHECK(execution_started IN (0, 1)),
            resolution TEXT CHECK(resolution IS NULL OR resolution IN (
                'confirmed_completed', 'confirmed_failed', 'confirmed_not_executed'
            )),
            CHECK(
                (status = 'started' AND execution_started = 1 AND failure_code IS NULL AND resolution IS NULL)
                OR
                (status = 'completed' AND execution_started = 1 AND duration_ms IS NOT NULL
                    AND failure_code IS NULL AND resolution IS NULL)
                OR
                (status = 'failed' AND failure_code IS NOT NULL AND resolution IS NULL)
                OR
                (status = 'denied' AND execution_started = 0 AND failure_code IS NOT NULL
                    AND resolution IS NULL)
                OR
                (status = 'unknown' AND execution_started = 1 AND failure_code IS NULL
                    AND resolution IS NULL)
                OR
                (status = 'reconciled_completed' AND execution_started = 1
                    AND resolution = 'confirmed_completed')
                OR
                (status = 'reconciled_failed' AND execution_started = 1
                    AND resolution = 'confirmed_failed')
                OR
                (status = 'reconciled_not_executed' AND execution_started = 1
                    AND resolution = 'confirmed_not_executed')
            )
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create tool_execution_ledger table")?;

    sqlx::query(
        r#"
        CREATE INDEX idx_tool_execution_ledger_unresolved
        ON tool_execution_ledger(status, first_seen_at_ms, call_id)
        WHERE status IN ('started', 'unknown')
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create unresolved tool execution index")?;

    sqlx::query("PRAGMA user_version = 3")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 3")?;

    Ok(())
}

async fn create_schema_v4(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE tool_approvals (
            approval_id TEXT PRIMARY KEY NOT NULL CHECK(length(approval_id) BETWEEN 1 AND 128),
            call_id TEXT NOT NULL UNIQUE CHECK(length(call_id) BETWEEN 1 AND 128),
            tool_id TEXT NOT NULL CHECK(length(tool_id) BETWEEN 1 AND 128),
            tool_name TEXT NOT NULL CHECK(length(trim(tool_name)) BETWEEN 1 AND 128),
            summary TEXT NOT NULL CHECK(length(trim(summary)) BETWEEN 1 AND 512),
            agent_id TEXT NOT NULL CHECK(length(agent_id) BETWEEN 1 AND 128),
            session_id TEXT,
            input_sha256 TEXT NOT NULL CHECK(
                length(input_sha256) = 64
                AND input_sha256 NOT GLOB '*[^0-9a-f]*'
            ),
            status TEXT NOT NULL CHECK(status IN (
                'pending', 'approved', 'rejected', 'expired', 'consumed'
            )),
            requested_at_ms INTEGER NOT NULL CHECK(requested_at_ms >= 0),
            expires_at_ms INTEGER NOT NULL CHECK(
                expires_at_ms > requested_at_ms
                AND expires_at_ms - requested_at_ms <= 900000
            ),
            updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms >= requested_at_ms),
            decision TEXT CHECK(decision IS NULL OR decision IN ('approve', 'reject')),
            approver_id TEXT CHECK(
                approver_id IS NULL OR length(approver_id) BETWEEN 1 AND 128
            ),
            decided_at_ms INTEGER CHECK(decided_at_ms IS NULL OR decided_at_ms >= requested_at_ms),
            consumed_at_ms INTEGER CHECK(consumed_at_ms IS NULL OR consumed_at_ms >= decided_at_ms),
            version INTEGER NOT NULL CHECK(version > 0),
            CHECK(
                (status = 'pending' AND decision IS NULL AND approver_id IS NULL
                    AND decided_at_ms IS NULL AND consumed_at_ms IS NULL)
                OR
                (status = 'approved' AND decision = 'approve' AND approver_id IS NOT NULL
                    AND decided_at_ms IS NOT NULL AND consumed_at_ms IS NULL)
                OR
                (status = 'rejected' AND decision = 'reject' AND approver_id IS NOT NULL
                    AND decided_at_ms IS NOT NULL AND consumed_at_ms IS NULL)
                OR
                (status = 'expired' AND decision IS NOT 'reject' AND consumed_at_ms IS NULL)
                OR
                (status = 'consumed' AND decision = 'approve' AND approver_id IS NOT NULL
                    AND decided_at_ms IS NOT NULL AND consumed_at_ms IS NOT NULL
                    AND consumed_at_ms < expires_at_ms)
            )
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create tool_approvals table")?;

    sqlx::query(
        r#"
        CREATE INDEX idx_tool_approvals_pending
        ON tool_approvals(status, requested_at_ms, approval_id)
        WHERE status = 'pending'
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create pending tool approvals index")?;

    sqlx::query(
        r#"
        CREATE INDEX idx_tool_approvals_call
        ON tool_approvals(call_id, status)
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create tool approval call index")?;

    sqlx::query("PRAGMA user_version = 4")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 4")?;

    Ok(())
}

async fn create_schema_v5(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE tool_execution_batches (
            turn_id TEXT NOT NULL REFERENCES conversation_turns(turn_id) ON DELETE CASCADE,
            round_index INTEGER NOT NULL CHECK(round_index BETWEEN 1 AND 8),
            agent_id TEXT NOT NULL CHECK(length(agent_id) BETWEEN 1 AND 128),
            session_id TEXT,
            assistant_content TEXT NOT NULL CHECK(length(CAST(assistant_content AS BLOB)) <= 1048576),
            finish_reason TEXT NOT NULL CHECK(finish_reason IN ('stop', 'length', 'content_filter', 'other')),
            usage_json TEXT,
            calls_json TEXT NOT NULL CHECK(length(CAST(calls_json AS BLOB)) <= 8388608),
            created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0),
            PRIMARY KEY(turn_id, round_index)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create tool_execution_batches table")?;

    sqlx::query(
        r#"
        CREATE TABLE tool_execution_results (
            execution_call_id TEXT PRIMARY KEY NOT NULL
                REFERENCES tool_execution_ledger(call_id) ON DELETE RESTRICT,
            turn_id TEXT NOT NULL,
            round_index INTEGER NOT NULL,
            ordinal INTEGER NOT NULL CHECK(ordinal > 0),
            tool_call_id TEXT NOT NULL CHECK(length(tool_call_id) BETWEEN 1 AND 128),
            tool_name TEXT NOT NULL CHECK(length(tool_name) BETWEEN 1 AND 128),
            result_content TEXT NOT NULL CHECK(length(CAST(result_content AS BLOB)) <= 4194304),
            checkpointed_at_ms INTEGER NOT NULL CHECK(checkpointed_at_ms >= 0),
            FOREIGN KEY(turn_id, round_index)
                REFERENCES tool_execution_batches(turn_id, round_index) ON DELETE CASCADE,
            UNIQUE(turn_id, ordinal)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create tool_execution_results table")?;

    sqlx::query(
        r#"
        CREATE INDEX idx_tool_execution_batches_turn
        ON tool_execution_batches(turn_id, round_index)
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create tool execution batch index")?;

    sqlx::query("PRAGMA user_version = 5")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 5")?;

    Ok(())
}

async fn create_schema_v6(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        "ALTER TABLE tool_execution_batches ADD COLUMN fencing_token INTEGER
         CHECK(fencing_token IS NULL OR fencing_token > 0)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to add tool batch fencing token")?;

    sqlx::query(
        "ALTER TABLE tool_execution_results ADD COLUMN fencing_token INTEGER
         CHECK(fencing_token IS NULL OR fencing_token > 0)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to add tool result fencing token")?;

    sqlx::query(
        r#"
        CREATE TABLE conversation_turn_leases (
            turn_id TEXT PRIMARY KEY NOT NULL
                REFERENCES conversation_turns(turn_id) ON DELETE CASCADE,
            owner_id TEXT NOT NULL CHECK(length(owner_id) BETWEEN 1 AND 128),
            fencing_token INTEGER NOT NULL CHECK(fencing_token > 0),
            acquired_at_ms INTEGER NOT NULL CHECK(acquired_at_ms >= 0),
            expires_at_ms INTEGER NOT NULL CHECK(expires_at_ms > acquired_at_ms),
            updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms >= acquired_at_ms)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create conversation_turn_leases table")?;

    sqlx::query(
        "CREATE INDEX idx_conversation_turn_leases_expiry
         ON conversation_turn_leases(expires_at_ms, turn_id)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create conversation turn lease expiry index")?;

    sqlx::query("PRAGMA user_version = 6")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 6")?;

    Ok(())
}

async fn create_schema_v7(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE memories (
            memory_id TEXT PRIMARY KEY NOT NULL
                CHECK(length(memory_id) BETWEEN 1 AND 128 AND length(trim(memory_id)) > 0),
            namespace_kind TEXT NOT NULL CHECK(namespace_kind IN ('shared', 'agent')),
            agent_id TEXT,
            kind TEXT NOT NULL CHECK(kind IN ('fact', 'preference', 'procedure', 'episode', 'note')),
            title TEXT CHECK(title IS NULL OR length(title) <= 200),
            content TEXT NOT NULL
                CHECK(length(trim(content)) > 0 AND length(CAST(content AS BLOB)) <= 32768),
            provenance_origin TEXT NOT NULL CHECK(provenance_origin IN (
                'user_provided', 'conversation_extracted', 'tool_observed', 'imported'
            )),
            provenance_reference TEXT CHECK(
                provenance_reference IS NULL OR length(provenance_reference) <= 256
            ),
            confidence INTEGER NOT NULL CHECK(confidence BETWEEN 0 AND 100),
            importance INTEGER NOT NULL CHECK(importance BETWEEN 1 AND 5),
            status TEXT NOT NULL CHECK(status IN ('active', 'archived')),
            created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0),
            updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms >= created_at_ms),
            expires_at_ms INTEGER CHECK(expires_at_ms IS NULL OR expires_at_ms > created_at_ms),
            version INTEGER NOT NULL CHECK(version > 0),
            CHECK(
                (namespace_kind = 'shared' AND agent_id IS NULL)
                OR
                (namespace_kind = 'agent' AND agent_id IS NOT NULL
                    AND length(trim(agent_id)) BETWEEN 1 AND 128)
            )
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memories table")?;

    sqlx::query(
        r#"
        CREATE TABLE memory_tags (
            memory_id TEXT NOT NULL REFERENCES memories(memory_id) ON DELETE CASCADE,
            tag TEXT NOT NULL CHECK(length(trim(tag)) BETWEEN 1 AND 192),
            PRIMARY KEY(memory_id, tag)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory_tags table")?;

    sqlx::query(
        "CREATE INDEX idx_memories_shared_status_updated
         ON memories(status, updated_at_ms DESC, memory_id)
         WHERE namespace_kind = 'shared'",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create shared memory retrieval index")?;

    sqlx::query(
        "CREATE INDEX idx_memories_agent_status_updated
         ON memories(agent_id, status, updated_at_ms DESC, memory_id)
         WHERE namespace_kind = 'agent'",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create agent memory retrieval index")?;

    sqlx::query(
        "CREATE INDEX idx_memories_expiry
         ON memories(status, expires_at_ms, memory_id)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory expiry index")?;

    sqlx::query("CREATE INDEX idx_memory_tags_tag_memory ON memory_tags(tag, memory_id)")
        .execute(&mut **transaction)
        .await
        .context("failed to create memory tag lookup index")?;

    sqlx::query("PRAGMA user_version = 7")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 7")?;

    Ok(())
}

async fn create_schema_v8(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE memory_embeddings (
            memory_id TEXT NOT NULL REFERENCES memories(memory_id) ON DELETE CASCADE,
            provider_id TEXT NOT NULL CHECK(length(trim(provider_id)) BETWEEN 1 AND 128),
            model_id TEXT NOT NULL CHECK(length(trim(model_id)) BETWEEN 1 AND 128),
            space_id TEXT NOT NULL CHECK(length(trim(space_id)) BETWEEN 1 AND 128),
            dimensions INTEGER NOT NULL CHECK(dimensions BETWEEN 1 AND 4096),
            vector_blob BLOB NOT NULL CHECK(
                length(vector_blob) = dimensions * 4
                AND length(vector_blob) <= 16384
            ),
            source_content_sha256 TEXT NOT NULL CHECK(
                length(source_content_sha256) = 64
                AND source_content_sha256 NOT GLOB '*[^0-9a-f]*'
            ),
            indexed_at_ms INTEGER NOT NULL CHECK(indexed_at_ms >= 0),
            PRIMARY KEY(memory_id, provider_id, model_id, space_id)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory_embeddings table")?;

    sqlx::query(
        "CREATE INDEX idx_memory_embeddings_model_space
         ON memory_embeddings(provider_id, model_id, space_id, memory_id)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory embedding model index")?;

    sqlx::query("PRAGMA user_version = 8")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 8")?;

    Ok(())
}

async fn create_schema_v9(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE memory_relations (
            relation_id TEXT PRIMARY KEY NOT NULL
                CHECK(length(trim(relation_id)) BETWEEN 1 AND 128),
            source_memory_id TEXT NOT NULL
                REFERENCES memories(memory_id) ON DELETE CASCADE,
            target_memory_id TEXT NOT NULL
                REFERENCES memories(memory_id) ON DELETE CASCADE,
            relation_kind TEXT NOT NULL
                CHECK(relation_kind IN ('related_to', 'contradicts', 'derived_from', 'supersedes')),
            created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0),
            CHECK(source_memory_id <> target_memory_id),
            UNIQUE(source_memory_id, target_memory_id, relation_kind)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory_relations table")?;

    sqlx::query(
        "CREATE INDEX idx_memory_relations_source
         ON memory_relations(source_memory_id, created_at_ms, relation_id)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory relation source index")?;

    sqlx::query(
        "CREATE INDEX idx_memory_relations_target
         ON memory_relations(target_memory_id, created_at_ms, relation_id)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory relation target index")?;

    sqlx::query("PRAGMA user_version = 9")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 9")?;

    Ok(())
}

async fn create_schema_v10(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE memory_review_candidates (
            candidate_id TEXT PRIMARY KEY NOT NULL
                CHECK(length(trim(candidate_id)) BETWEEN 1 AND 128),
            memory_id TEXT NOT NULL
                CHECK(length(trim(memory_id)) BETWEEN 1 AND 128),
            namespace_kind TEXT NOT NULL
                CHECK(namespace_kind IN ('shared', 'agent')),
            agent_id TEXT,
            kind TEXT NOT NULL
                CHECK(kind IN ('fact', 'preference', 'procedure', 'episode', 'note')),
            title TEXT,
            content TEXT NOT NULL CHECK(length(CAST(content AS BLOB)) BETWEEN 1 AND 32768),
            tags_json TEXT NOT NULL,
            provenance_origin TEXT NOT NULL
                CHECK(provenance_origin IN (
                    'user_provided', 'conversation_extracted', 'tool_observed', 'imported'
                )),
            provenance_reference TEXT,
            confidence INTEGER NOT NULL CHECK(confidence BETWEEN 0 AND 100),
            importance INTEGER NOT NULL CHECK(importance BETWEEN 1 AND 5),
            created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0),
            expires_at_ms INTEGER,
            status TEXT NOT NULL CHECK(status IN ('pending', 'approved', 'rejected')),
            submitted_at_ms INTEGER NOT NULL CHECK(submitted_at_ms >= created_at_ms),
            reviewed_at_ms INTEGER,
            reviewer_id TEXT,
            rejection_reason TEXT,
            version INTEGER NOT NULL CHECK(version IN (1, 2)),
            CHECK(
                (namespace_kind = 'shared' AND agent_id IS NULL)
                OR
                (namespace_kind = 'agent' AND agent_id IS NOT NULL
                    AND length(trim(agent_id)) BETWEEN 1 AND 128)
            ),
            CHECK(expires_at_ms IS NULL OR expires_at_ms >= created_at_ms),
            CHECK(
                (status = 'pending'
                    AND reviewed_at_ms IS NULL AND reviewer_id IS NULL
                    AND rejection_reason IS NULL AND version = 1)
                OR
                (status = 'approved'
                    AND reviewed_at_ms >= submitted_at_ms
                    AND reviewer_id IS NOT NULL
                    AND length(trim(reviewer_id)) BETWEEN 1 AND 128
                    AND rejection_reason IS NULL AND version = 2)
                OR
                (status = 'rejected'
                    AND reviewed_at_ms >= submitted_at_ms
                    AND reviewer_id IS NOT NULL
                    AND length(trim(reviewer_id)) BETWEEN 1 AND 128
                    AND rejection_reason IS NOT NULL
                    AND length(trim(rejection_reason)) BETWEEN 1 AND 1000
                    AND version = 2)
            )
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory_review_candidates table")?;

    sqlx::query(
        "CREATE UNIQUE INDEX idx_memory_review_pending_memory
         ON memory_review_candidates(memory_id) WHERE status = 'pending'",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create unique pending memory review index")?;

    sqlx::query(
        "CREATE INDEX idx_memory_review_status_queue
         ON memory_review_candidates(status, submitted_at_ms, candidate_id)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory review queue index")?;

    sqlx::query("PRAGMA user_version = 10")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 10")?;

    Ok(())
}

async fn create_schema_v11(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        "ALTER TABLE memory_review_candidates
         ADD COLUMN consolidation_sources_json TEXT NOT NULL DEFAULT '[]'",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to add consolidation source snapshots to memory review candidates")?;

    sqlx::query("PRAGMA user_version = 11")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 11")?;

    Ok(())
}

async fn create_schema_v12(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE memory_maintenance_schedules (
            schedule_id TEXT PRIMARY KEY NOT NULL,
            enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
            interval_ms INTEGER NOT NULL CHECK (interval_ms BETWEEN 1000 AND 2592000000),
            batch_size INTEGER NOT NULL CHECK (batch_size BETWEEN 1 AND 100),
            max_candidates_per_memory INTEGER NOT NULL CHECK (max_candidates_per_memory BETWEEN 1 AND 100),
            max_sources_per_plan INTEGER NOT NULL CHECK (max_sources_per_plan BETWEEN 2 AND 10),
            lease_ttl_ms INTEGER NOT NULL CHECK (lease_ttl_ms BETWEEN 1000 AND 86400000),
            max_attempts INTEGER NOT NULL CHECK (max_attempts BETWEEN 1 AND 10),
            next_run_at_ms INTEGER NOT NULL CHECK (next_run_at_ms >= 0),
            created_at_ms INTEGER NOT NULL CHECK (created_at_ms >= 0),
            version INTEGER NOT NULL CHECK (version > 0)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory maintenance schedules table")?;

    sqlx::query(
        r#"
        CREATE TABLE memory_maintenance_runs (
            run_id TEXT PRIMARY KEY NOT NULL,
            schedule_id TEXT NOT NULL,
            scheduled_for_ms INTEGER NOT NULL CHECK (scheduled_for_ms >= 0),
            started_at_ms INTEGER NOT NULL CHECK (started_at_ms >= scheduled_for_ms),
            cursor_after_memory_id TEXT,
            processed_count INTEGER NOT NULL DEFAULT 0 CHECK (processed_count >= 0),
            proposals_persisted INTEGER NOT NULL DEFAULT 0 CHECK (proposals_persisted >= 0),
            skipped_without_duplicates INTEGER NOT NULL DEFAULT 0 CHECK (skipped_without_duplicates >= 0),
            skipped_with_insufficient_sources INTEGER NOT NULL DEFAULT 0 CHECK (skipped_with_insufficient_sources >= 0),
            status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'retry_wait', 'completed', 'failed')),
            attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
            fencing_token INTEGER NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
            lease_owner_id TEXT,
            lease_acquired_at_ms INTEGER,
            lease_expires_at_ms INTEGER,
            next_attempt_at_ms INTEGER,
            last_error_code TEXT,
            completed_at_ms INTEGER,
            UNIQUE (schedule_id, scheduled_for_ms),
            FOREIGN KEY (schedule_id) REFERENCES memory_maintenance_schedules(schedule_id),
            CHECK (
                (status = 'running' AND lease_owner_id IS NOT NULL
                    AND lease_acquired_at_ms IS NOT NULL AND lease_expires_at_ms IS NOT NULL)
                OR
                (status != 'running' AND lease_owner_id IS NULL
                    AND lease_acquired_at_ms IS NULL AND lease_expires_at_ms IS NULL)
            ),
            CHECK ((status = 'retry_wait' AND next_attempt_at_ms IS NOT NULL)
                OR (status != 'retry_wait' AND next_attempt_at_ms IS NULL))
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory maintenance runs table")?;

    sqlx::query(
        "CREATE INDEX idx_memory_maintenance_due
         ON memory_maintenance_schedules(enabled, next_run_at_ms)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory maintenance due index")?;
    sqlx::query(
        "CREATE INDEX idx_memory_maintenance_run_status
         ON memory_maintenance_runs(schedule_id, status, next_attempt_at_ms)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory maintenance run status index")?;
    sqlx::query("PRAGMA user_version = 12")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 12")?;
    Ok(())
}

async fn create_schema_v13(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE memory_import_batches (
            batch_id TEXT PRIMARY KEY NOT NULL
                CHECK(length(batch_id) = 68 AND substr(batch_id, 1, 4) = 'imp-'),
            source_key TEXT NOT NULL CHECK(length(trim(source_key)) BETWEEN 1 AND 96),
            agent_id TEXT NOT NULL CHECK(length(trim(agent_id)) BETWEEN 1 AND 128),
            namespace_kind TEXT NOT NULL CHECK(namespace_kind IN ('shared', 'agent')),
            namespace_agent_id TEXT NOT NULL,
            format_version INTEGER NOT NULL CHECK(format_version > 0),
            bundle_sha256 TEXT NOT NULL CHECK(
                length(bundle_sha256) = 64 AND bundle_sha256 NOT GLOB '*[^0-9a-f]*'
            ),
            expected_memory_count INTEGER NOT NULL CHECK(expected_memory_count BETWEEN 0 AND 1000),
            expected_relationship_count INTEGER NOT NULL CHECK(expected_relationship_count BETWEEN 0 AND 5000),
            started_at_ms INTEGER NOT NULL CHECK(started_at_ms >= 0),
            status TEXT NOT NULL CHECK(status IN ('in_progress', 'completed', 'blocked')),
            completed_at_ms INTEGER,
            created_count INTEGER NOT NULL DEFAULT 0 CHECK(created_count >= 0),
            already_present_count INTEGER NOT NULL DEFAULT 0 CHECK(already_present_count >= 0),
            conflict_count INTEGER NOT NULL DEFAULT 0 CHECK(conflict_count >= 0),
            relationships_created_count INTEGER NOT NULL DEFAULT 0 CHECK(relationships_created_count >= 0),
            relationships_already_present_count INTEGER NOT NULL DEFAULT 0
                CHECK(relationships_already_present_count >= 0),
            last_error_code TEXT CHECK(last_error_code IS NULL OR last_error_code IN (
                'storage_unavailable', 'target_mismatch', 'relationship_conflict', 'interrupted'
            )),
            UNIQUE(source_key, agent_id, namespace_kind, namespace_agent_id, format_version, bundle_sha256),
            CHECK(
                (namespace_kind = 'shared' AND namespace_agent_id = '')
                OR
                (namespace_kind = 'agent' AND length(trim(namespace_agent_id)) BETWEEN 1 AND 128)
            ),
            CHECK(
                (status = 'in_progress' AND completed_at_ms IS NULL)
                OR
                (status IN ('completed', 'blocked') AND completed_at_ms IS NOT NULL
                    AND completed_at_ms >= started_at_ms)
            ),
            CHECK(status != 'blocked' OR (conflict_count > 0 OR last_error_code IS NOT NULL)),
            CHECK(status != 'completed' OR (
                conflict_count = 0
                AND created_count + already_present_count = expected_memory_count
                AND relationships_created_count + relationships_already_present_count
                    = expected_relationship_count
            ))
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory import batches table")?;

    sqlx::query(
        r#"
        CREATE TABLE memory_import_items (
            batch_id TEXT NOT NULL REFERENCES memory_import_batches(batch_id) ON DELETE CASCADE,
            source_id TEXT NOT NULL CHECK(length(source_id) = 69 AND substr(source_id, 1, 5) = 'srcm-' AND substr(source_id, 6) NOT GLOB '*[^0-9a-f]*'),
            target_memory_id TEXT NOT NULL CHECK(length(trim(target_memory_id)) BETWEEN 1 AND 128),
            outcome TEXT NOT NULL CHECK(outcome IN ('created', 'already_present', 'conflict')),
            conflict_code TEXT CHECK(conflict_code IS NULL OR conflict_code IN (
                'target_id_collision', 'target_changed_since_preview', 'target_archived_or_expired'
            )),
            recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms >= 0),
            PRIMARY KEY(batch_id, source_id),
            UNIQUE(batch_id, target_memory_id),
            CHECK((outcome = 'conflict' AND conflict_code IS NOT NULL)
                OR (outcome != 'conflict' AND conflict_code IS NULL))
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory import item receipts table")?;

    sqlx::query(
        r#"
        CREATE TABLE memory_import_relationships (
            batch_id TEXT NOT NULL REFERENCES memory_import_batches(batch_id) ON DELETE CASCADE,
            source_id TEXT NOT NULL CHECK(length(source_id) = 69 AND substr(source_id, 1, 5) = 'srcr-' AND substr(source_id, 6) NOT GLOB '*[^0-9a-f]*'),
            target_relation_id TEXT NOT NULL CHECK(length(trim(target_relation_id)) BETWEEN 1 AND 128),
            outcome TEXT NOT NULL CHECK(outcome IN ('created', 'already_present')),
            recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms >= 0),
            PRIMARY KEY(batch_id, source_id),
            UNIQUE(batch_id, target_relation_id)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory import relationship receipts table")?;

    sqlx::query(
        "CREATE INDEX idx_memory_import_batches_source_time
         ON memory_import_batches(source_key, started_at_ms DESC, batch_id)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory import source index")?;
    sqlx::query(
        "CREATE INDEX idx_memory_import_batches_status
         ON memory_import_batches(status, started_at_ms DESC)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory import status index")?;
    sqlx::query(
        "CREATE INDEX idx_memory_import_items_batch
         ON memory_import_items(batch_id, source_id)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory import item index")?;
    sqlx::query(
        "CREATE INDEX idx_memory_import_relationships_batch
         ON memory_import_relationships(batch_id, source_id)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory import relationship index")?;
    sqlx::query("PRAGMA user_version = 13")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 13")?;
    Ok(())
}

async fn create_schema_v14(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE memory_sources (
            source_key TEXT PRIMARY KEY NOT NULL
                CHECK(length(trim(source_key)) BETWEEN 1 AND 96
                    AND instr(source_key, '/') = 0
                    AND instr(source_key, char(92)) = 0
                    AND instr(source_key, ':') = 0),
            label TEXT NOT NULL CHECK(length(trim(label)) BETWEEN 1 AND 128),
            trust_status TEXT NOT NULL CHECK(trust_status IN ('untrusted', 'trusted', 'blocked')),
            registered_at_ms INTEGER NOT NULL CHECK(registered_at_ms >= 0),
            updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms >= registered_at_ms),
            updated_by TEXT NOT NULL CHECK(length(trim(updated_by)) BETWEEN 1 AND 128),
            decision_reason TEXT NOT NULL CHECK(length(trim(decision_reason)) BETWEEN 1 AND 1000),
            version INTEGER NOT NULL CHECK(version > 0)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory sources table")?;

    sqlx::query(
        r#"
        CREATE TABLE memory_source_trust_events (
            event_id INTEGER PRIMARY KEY AUTOINCREMENT,
            source_key TEXT NOT NULL REFERENCES memory_sources(source_key) ON DELETE RESTRICT,
            version INTEGER NOT NULL CHECK(version > 0),
            previous_trust_status TEXT CHECK(
                previous_trust_status IS NULL
                OR previous_trust_status IN ('untrusted', 'trusted', 'blocked')
            ),
            trust_status TEXT NOT NULL CHECK(trust_status IN ('untrusted', 'trusted', 'blocked')),
            actor_id TEXT NOT NULL CHECK(length(trim(actor_id)) BETWEEN 1 AND 128),
            reason TEXT NOT NULL CHECK(length(trim(reason)) BETWEEN 1 AND 1000),
            changed_at_ms INTEGER NOT NULL CHECK(changed_at_ms >= 0),
            UNIQUE(source_key, version),
            CHECK(
                (version = 1 AND previous_trust_status IS NULL AND trust_status = 'untrusted')
                OR
                (version > 1 AND previous_trust_status IS NOT NULL
                    AND previous_trust_status != trust_status)
            )
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory source trust events table")?;

    sqlx::query(
        "CREATE INDEX idx_memory_source_events_source_version
         ON memory_source_trust_events(source_key, version DESC)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory source trust event index")?;

    sqlx::query(
        r#"
        CREATE TRIGGER memory_source_trust_events_no_update
        BEFORE UPDATE ON memory_source_trust_events
        BEGIN
            SELECT RAISE(ABORT, 'memory source trust events are immutable');
        END
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to protect memory source trust events from updates")?;

    sqlx::query(
        r#"
        CREATE TRIGGER memory_source_trust_events_no_delete
        BEFORE DELETE ON memory_source_trust_events
        BEGIN
            SELECT RAISE(ABORT, 'memory source trust events are immutable');
        END
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to protect memory source trust events from deletion")?;

    sqlx::query("PRAGMA user_version = 14")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 14")?;
    Ok(())
}

async fn create_schema_v15(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE memory_source_lineage (
            source_key TEXT NOT NULL
                REFERENCES memory_sources(source_key) ON DELETE RESTRICT,
            batch_id TEXT
                REFERENCES memory_import_batches(batch_id) ON DELETE RESTRICT,
            object_kind TEXT NOT NULL CHECK(object_kind IN ('memory', 'relationship')),
            source_fingerprint TEXT NOT NULL CHECK(
                (object_kind = 'memory'
                    AND length(source_fingerprint) = 69
                    AND substr(source_fingerprint, 1, 5) = 'srcm-'
                    AND substr(source_fingerprint, 6) NOT GLOB '*[^0-9a-f]*')
                OR
                (object_kind = 'relationship'
                    AND length(source_fingerprint) = 69
                    AND substr(source_fingerprint, 1, 5) = 'srcr-'
                    AND substr(source_fingerprint, 6) NOT GLOB '*[^0-9a-f]*')
            ),
            target_id TEXT NOT NULL CHECK(length(trim(target_id)) BETWEEN 1 AND 128),
            outcome TEXT NOT NULL CHECK(outcome IN ('created', 'already_present')),
            recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms >= 0),
            PRIMARY KEY(source_key, object_kind, source_fingerprint),
            UNIQUE(source_key, object_kind, target_id)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory source lineage table")?;

    sqlx::query(
        "CREATE INDEX idx_memory_source_lineage_source
         ON memory_source_lineage(source_key, recorded_at_ms DESC, object_kind, source_fingerprint)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory source lineage source index")?;

    sqlx::query(
        "CREATE INDEX idx_memory_source_lineage_target
         ON memory_source_lineage(object_kind, target_id, recorded_at_ms DESC)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory source lineage target index")?;

    sqlx::query(
        "CREATE INDEX idx_memory_source_lineage_batch
         ON memory_source_lineage(batch_id, recorded_at_ms DESC)
         WHERE batch_id IS NOT NULL",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory source lineage batch index")?;

    sqlx::query(
        r#"
        CREATE TRIGGER memory_source_lineage_no_update
        BEFORE UPDATE ON memory_source_lineage
        BEGIN
            SELECT RAISE(ABORT, 'memory source lineage is immutable');
        END
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to protect memory source lineage from updates")?;

    sqlx::query(
        r#"
        CREATE TRIGGER memory_source_lineage_no_delete
        BEFORE DELETE ON memory_source_lineage
        BEGIN
            SELECT RAISE(ABORT, 'memory source lineage is immutable');
        END
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to protect memory source lineage from deletion")?;

    sqlx::query("PRAGMA user_version = 15")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 15")?;
    Ok(())
}

async fn create_schema_v16(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE memory_source_retention_policies (
            source_key TEXT PRIMARY KEY NOT NULL
                REFERENCES memory_sources(source_key) ON DELETE RESTRICT,
            retention_ms INTEGER CHECK(
                retention_ms IS NULL OR retention_ms BETWEEN 1000 AND 315360000000
            ),
            review_on_block INTEGER NOT NULL CHECK(review_on_block IN (0, 1)),
            updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms >= 0),
            updated_by TEXT NOT NULL CHECK(length(trim(updated_by)) BETWEEN 1 AND 128),
            reason TEXT NOT NULL CHECK(length(trim(reason)) BETWEEN 1 AND 1000),
            version INTEGER NOT NULL CHECK(version > 0)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory source retention policy table")?;

    sqlx::query(
        r#"
        CREATE TABLE memory_source_retention_events (
            source_key TEXT NOT NULL
                REFERENCES memory_sources(source_key) ON DELETE RESTRICT,
            version INTEGER NOT NULL CHECK(version > 0),
            retention_ms INTEGER CHECK(
                retention_ms IS NULL OR retention_ms BETWEEN 1000 AND 315360000000
            ),
            review_on_block INTEGER NOT NULL CHECK(review_on_block IN (0, 1)),
            actor_id TEXT NOT NULL CHECK(length(trim(actor_id)) BETWEEN 1 AND 128),
            reason TEXT NOT NULL CHECK(length(trim(reason)) BETWEEN 1 AND 1000),
            changed_at_ms INTEGER NOT NULL CHECK(changed_at_ms >= 0),
            PRIMARY KEY(source_key, version)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory source retention event table")?;

    sqlx::query(
        r#"
        CREATE TABLE memory_lifecycle_cases (
            case_id TEXT PRIMARY KEY NOT NULL CHECK(
                length(case_id) = 68 AND substr(case_id, 1, 4) = 'lcs-'
                AND substr(case_id, 5) NOT GLOB '*[^0-9a-f]*'
            ),
            source_key TEXT NOT NULL
                REFERENCES memory_sources(source_key) ON DELETE RESTRICT,
            trigger TEXT NOT NULL CHECK(trigger IN ('source_blocked', 'retention_due')),
            source_trust TEXT NOT NULL CHECK(source_trust IN ('untrusted', 'trusted', 'blocked')),
            source_trust_version INTEGER NOT NULL CHECK(source_trust_version > 0),
            policy_version INTEGER NOT NULL CHECK(policy_version > 0),
            created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0),
            CHECK(trigger <> 'source_blocked' OR source_trust = 'blocked')
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory lifecycle case table")?;

    sqlx::query(
        "CREATE INDEX idx_memory_lifecycle_cases_source
         ON memory_lifecycle_cases(source_key, created_at_ms DESC, case_id DESC)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory lifecycle case index")?;

    sqlx::query(
        r#"
        CREATE TABLE memory_lifecycle_case_items (
            case_id TEXT NOT NULL
                REFERENCES memory_lifecycle_cases(case_id) ON DELETE RESTRICT,
            source_fingerprint TEXT NOT NULL CHECK(
                length(source_fingerprint) = 69
                AND substr(source_fingerprint, 1, 5) = 'srcm-'
                AND substr(source_fingerprint, 6) NOT GLOB '*[^0-9a-f]*'
            ),
            target_memory_id TEXT NOT NULL
                REFERENCES memories(memory_id) ON DELETE RESTRICT,
            expected_memory_version INTEGER NOT NULL CHECK(expected_memory_version > 0),
            source_recorded_at_ms INTEGER NOT NULL CHECK(source_recorded_at_ms >= 0),
            PRIMARY KEY(case_id, source_fingerprint),
            UNIQUE(case_id, target_memory_id)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory lifecycle case item table")?;

    sqlx::query(
        "CREATE INDEX idx_memory_lifecycle_items_target
         ON memory_lifecycle_case_items(target_memory_id, case_id)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory lifecycle target index")?;

    sqlx::query(
        r#"
        CREATE TABLE memory_lifecycle_decisions (
            case_id TEXT NOT NULL,
            source_fingerprint TEXT NOT NULL,
            target_memory_id TEXT NOT NULL
                REFERENCES memories(memory_id) ON DELETE RESTRICT,
            decision TEXT NOT NULL CHECK(decision IN ('retain', 'archive')),
            actor_id TEXT NOT NULL CHECK(length(trim(actor_id)) BETWEEN 1 AND 128),
            reason TEXT NOT NULL CHECK(length(trim(reason)) BETWEEN 1 AND 1000),
            decided_at_ms INTEGER NOT NULL CHECK(decided_at_ms >= 0),
            resulting_memory_version INTEGER NOT NULL CHECK(resulting_memory_version > 0),
            PRIMARY KEY(case_id, source_fingerprint),
            FOREIGN KEY(case_id, source_fingerprint)
                REFERENCES memory_lifecycle_case_items(case_id, source_fingerprint)
                ON DELETE RESTRICT
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory lifecycle decision table")?;

    sqlx::query(
        "CREATE INDEX idx_memory_lifecycle_decisions_time
         ON memory_lifecycle_decisions(decided_at_ms DESC, case_id)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create memory lifecycle decision index")?;

    for (name, table) in [
        (
            "memory_source_retention_events_no_update",
            "memory_source_retention_events",
        ),
        (
            "memory_source_retention_events_no_delete",
            "memory_source_retention_events",
        ),
        ("memory_lifecycle_cases_no_update", "memory_lifecycle_cases"),
        ("memory_lifecycle_cases_no_delete", "memory_lifecycle_cases"),
        (
            "memory_lifecycle_items_no_update",
            "memory_lifecycle_case_items",
        ),
        (
            "memory_lifecycle_items_no_delete",
            "memory_lifecycle_case_items",
        ),
        (
            "memory_lifecycle_decisions_no_update",
            "memory_lifecycle_decisions",
        ),
        (
            "memory_lifecycle_decisions_no_delete",
            "memory_lifecycle_decisions",
        ),
    ] {
        let operation = if name.ends_with("no_update") {
            "UPDATE"
        } else {
            "DELETE"
        };
        let sql = format!(
            "CREATE TRIGGER {name} BEFORE {operation} ON {table}
             BEGIN SELECT RAISE(ABORT, 'memory lifecycle audit data is immutable'); END"
        );
        sqlx::query(&sql)
            .execute(&mut **transaction)
            .await
            .with_context(|| format!("failed to create immutable lifecycle trigger {name}"))?;
    }

    sqlx::query("PRAGMA user_version = 16")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 16")?;
    Ok(())
}

async fn create_schema_v17(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE memory_lifecycle_automation_checkpoints (
            run_id TEXT PRIMARY KEY NOT NULL
                REFERENCES memory_maintenance_runs(run_id) ON DELETE RESTRICT,
            schedule_id TEXT NOT NULL
                REFERENCES memory_maintenance_schedules(schedule_id) ON DELETE RESTRICT,
            scheduled_for_ms INTEGER NOT NULL CHECK(scheduled_for_ms >= 0),
            source_cursor_after TEXT CHECK(
                source_cursor_after IS NULL
                OR length(trim(source_cursor_after)) BETWEEN 1 AND 96
            ),
            sources_scanned INTEGER NOT NULL DEFAULT 0 CHECK(sources_scanned >= 0),
            cases_opened INTEGER NOT NULL DEFAULT 0 CHECK(cases_opened >= 0),
            reminders_queued INTEGER NOT NULL DEFAULT 0 CHECK(reminders_queued >= 0),
            completed INTEGER NOT NULL DEFAULT 0 CHECK(completed IN (0, 1)),
            updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms >= scheduled_for_ms),
            CHECK(cases_opened <= sources_scanned)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create lifecycle automation checkpoint table")?;

    sqlx::query(
        r#"
        CREATE TABLE memory_lifecycle_review_reminders (
            reminder_id TEXT PRIMARY KEY NOT NULL CHECK(
                length(reminder_id) = 68 AND substr(reminder_id, 1, 4) = 'lrm-'
                AND substr(reminder_id, 5) NOT GLOB '*[^0-9a-f]*'
            ),
            case_id TEXT NOT NULL
                REFERENCES memory_lifecycle_cases(case_id) ON DELETE RESTRICT,
            source_key TEXT NOT NULL
                REFERENCES memory_sources(source_key) ON DELETE RESTRICT,
            pending_items INTEGER NOT NULL CHECK(pending_items BETWEEN 1 AND 100),
            window_start_ms INTEGER NOT NULL CHECK(window_start_ms >= 0),
            queued_at_ms INTEGER NOT NULL CHECK(queued_at_ms >= window_start_ms),
            UNIQUE(case_id, window_start_ms)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create lifecycle review reminder outbox")?;

    sqlx::query(
        "CREATE INDEX idx_memory_lifecycle_reminders_pending
         ON memory_lifecycle_review_reminders(source_key, queued_at_ms DESC, reminder_id DESC)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create lifecycle reminder outbox index")?;

    sqlx::query(
        r#"
        CREATE TABLE memory_lifecycle_review_reminder_acks (
            reminder_id TEXT PRIMARY KEY NOT NULL
                REFERENCES memory_lifecycle_review_reminders(reminder_id) ON DELETE RESTRICT,
            actor_id TEXT NOT NULL CHECK(length(trim(actor_id)) BETWEEN 1 AND 128),
            reason TEXT NOT NULL CHECK(length(trim(reason)) BETWEEN 1 AND 1000),
            acknowledged_at_ms INTEGER NOT NULL CHECK(acknowledged_at_ms >= 0)
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create lifecycle reminder acknowledgement table")?;

    for (name, table) in [
        (
            "memory_lifecycle_reminders_no_update",
            "memory_lifecycle_review_reminders",
        ),
        (
            "memory_lifecycle_reminders_no_delete",
            "memory_lifecycle_review_reminders",
        ),
        (
            "memory_lifecycle_reminder_acks_no_update",
            "memory_lifecycle_review_reminder_acks",
        ),
        (
            "memory_lifecycle_reminder_acks_no_delete",
            "memory_lifecycle_review_reminder_acks",
        ),
    ] {
        let operation = if name.ends_with("no_update") {
            "UPDATE"
        } else {
            "DELETE"
        };
        let sql = format!(
            "CREATE TRIGGER {name} BEFORE {operation} ON {table}
             BEGIN SELECT RAISE(ABORT, 'memory lifecycle reminder records are immutable'); END"
        );
        sqlx::query(&sql)
            .execute(&mut **transaction)
            .await
            .with_context(|| format!("failed to create immutable reminder trigger {name}"))?;
    }

    sqlx::query("PRAGMA user_version = 17")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 17")?;
    Ok(())
}

async fn create_schema_v18(transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE conversation_memory_context_snapshots (
            turn_id TEXT PRIMARY KEY NOT NULL
                REFERENCES conversation_turns(turn_id) ON DELETE RESTRICT,
            session_id TEXT NOT NULL
                REFERENCES sessions(id) ON DELETE RESTRICT,
            agent_id TEXT NOT NULL CHECK(length(trim(agent_id)) BETWEEN 1 AND 128),
            query_sha256 TEXT NOT NULL CHECK(
                length(query_sha256) = 64
                AND query_sha256 NOT GLOB '*[^0-9a-f]*'
            ),
            retrieval_as_of_ms INTEGER NOT NULL CHECK(retrieval_as_of_ms >= 0),
            system_message TEXT CHECK(
                system_message IS NULL
                OR length(CAST(system_message AS BLOB)) BETWEEN 1 AND 16384
            ),
            memory_ids_json TEXT NOT NULL CHECK(length(memory_ids_json) <= 8192),
            estimated_tokens INTEGER NOT NULL CHECK(estimated_tokens BETWEEN 0 AND 8192),
            format_version INTEGER NOT NULL CHECK(format_version = 1),
            created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= retrieval_as_of_ms),
            content_sha256 TEXT NOT NULL CHECK(
                length(content_sha256) = 64
                AND content_sha256 NOT GLOB '*[^0-9a-f]*'
            ),
            CHECK(
                (system_message IS NULL AND memory_ids_json = '[]' AND estimated_tokens = 0)
                OR
                (system_message IS NOT NULL AND length(trim(system_message)) > 0
                    AND memory_ids_json <> '[]' AND estimated_tokens > 0)
            )
        )
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create conversation memory-context snapshot table")?;

    sqlx::query(
        "CREATE INDEX idx_conversation_memory_context_session
         ON conversation_memory_context_snapshots(session_id, created_at_ms, turn_id)",
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create conversation memory-context snapshot index")?;

    sqlx::query(
        r#"
        CREATE TRIGGER conversation_memory_context_snapshots_no_update
        BEFORE UPDATE ON conversation_memory_context_snapshots
        BEGIN SELECT RAISE(ABORT, 'conversation memory-context snapshots are immutable'); END
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create immutable conversation memory-context update trigger")?;

    sqlx::query(
        r#"
        CREATE TRIGGER conversation_memory_context_snapshots_no_delete
        BEFORE DELETE ON conversation_memory_context_snapshots
        BEGIN SELECT RAISE(ABORT, 'conversation memory-context snapshots are immutable'); END
        "#,
    )
    .execute(&mut **transaction)
    .await
    .context("failed to create immutable conversation memory-context delete trigger")?;

    sqlx::query("PRAGMA user_version = 18")
        .execute(&mut **transaction)
        .await
        .context("failed to set SQLite schema version 18")?;
    Ok(())
}

fn maintenance_schedule_from_row(row: SqliteRow) -> Result<MemoryMaintenanceSchedule> {
    let schedule = MemoryMaintenanceSchedule {
        id: MemoryMaintenanceScheduleId::new(row.try_get::<String, _>("schedule_id")?)?,
        enabled: row.try_get::<i64, _>("enabled")? == 1,
        interval_ms: row.try_get("interval_ms")?,
        batch_size: u32::try_from(row.try_get::<i64, _>("batch_size")?)?,
        max_candidates_per_memory: u32::try_from(
            row.try_get::<i64, _>("max_candidates_per_memory")?,
        )?,
        max_sources_per_plan: u32::try_from(row.try_get::<i64, _>("max_sources_per_plan")?)?,
        lease_ttl_ms: row.try_get("lease_ttl_ms")?,
        max_attempts: u32::try_from(row.try_get::<i64, _>("max_attempts")?)?,
        next_run_at_ms: row.try_get("next_run_at_ms")?,
        created_at_ms: row.try_get("created_at_ms")?,
        version: u64::try_from(row.try_get::<i64, _>("version")?)?,
    };
    schedule.validate()?;
    Ok(schedule)
}

fn maintenance_checkpoint_from_row(row: SqliteRow) -> Result<MemoryMaintenanceCheckpoint> {
    let lease = MemoryMaintenanceLease {
        schedule_id: MemoryMaintenanceScheduleId::new(row.try_get::<String, _>("schedule_id")?)?,
        run_id: row.try_get("run_id")?,
        owner_id: row
            .try_get::<Option<String>, _>("lease_owner_id")?
            .context("SQLite maintenance lease owner is missing")?,
        fencing_token: u64::try_from(row.try_get::<i64, _>("fencing_token")?)?,
        acquired_at_ms: row
            .try_get::<Option<i64>, _>("lease_acquired_at_ms")?
            .context("SQLite maintenance lease acquisition time is missing")?,
        expires_at_ms: row
            .try_get::<Option<i64>, _>("lease_expires_at_ms")?
            .context("SQLite maintenance lease expiry is missing")?,
    };
    let checkpoint = MemoryMaintenanceCheckpoint {
        lease,
        scheduled_for_ms: row.try_get("scheduled_for_ms")?,
        started_at_ms: row.try_get("started_at_ms")?,
        cursor_after: row
            .try_get::<Option<String>, _>("cursor_after_memory_id")?
            .map(MemoryId::new)
            .transpose()?,
        processed_count: u64::try_from(row.try_get::<i64, _>("processed_count")?)?,
        proposals_persisted: u64::try_from(row.try_get::<i64, _>("proposals_persisted")?)?,
        skipped_without_duplicates: u64::try_from(
            row.try_get::<i64, _>("skipped_without_duplicates")?,
        )?,
        skipped_with_insufficient_sources: u64::try_from(
            row.try_get::<i64, _>("skipped_with_insufficient_sources")?,
        )?,
        attempt_count: u32::try_from(row.try_get::<i64, _>("attempt_count")?)?,
    };
    checkpoint.validate()?;
    Ok(checkpoint)
}

const MAINTENANCE_RUN_COLUMNS: &str =
    "run_id, schedule_id, scheduled_for_ms, started_at_ms, cursor_after_memory_id,
     processed_count, proposals_persisted, skipped_without_duplicates,
     skipped_with_insufficient_sources, status, attempt_count, fencing_token,
     lease_owner_id, lease_acquired_at_ms, lease_expires_at_ms, next_attempt_at_ms";

const MAINTENANCE_SCHEDULE_COLUMNS: &str =
    "schedule_id, enabled, interval_ms, batch_size, max_candidates_per_memory,
     max_sources_per_plan, lease_ttl_ms, max_attempts, next_run_at_ms,
     created_at_ms, version";

fn turn_lease_from_row(row: SqliteRow) -> Result<ConversationTurnLease> {
    let lease = ConversationTurnLease {
        turn_id: TurnId::new(row.try_get::<String, _>("turn_id")?)?,
        owner_id: row.try_get("owner_id")?,
        fencing_token: u64::try_from(row.try_get::<i64, _>("fencing_token")?)
            .context("SQLite conversation lease fencing token is invalid")?,
        acquired_at_ms: row.try_get("acquired_at_ms")?,
        expires_at_ms: row.try_get("expires_at_ms")?,
    };
    lease.validate()?;
    Ok(lease)
}

fn memory_kind_to_db(kind: MemoryKind) -> &'static str {
    match kind {
        MemoryKind::Fact => "fact",
        MemoryKind::Preference => "preference",
        MemoryKind::Procedure => "procedure",
        MemoryKind::Episode => "episode",
        MemoryKind::Note => "note",
    }
}

fn memory_kind_from_db(value: &str) -> Result<MemoryKind> {
    match value {
        "fact" => Ok(MemoryKind::Fact),
        "preference" => Ok(MemoryKind::Preference),
        "procedure" => Ok(MemoryKind::Procedure),
        "episode" => Ok(MemoryKind::Episode),
        "note" => Ok(MemoryKind::Note),
        other => bail!("SQLite returned unknown memory kind '{other}'"),
    }
}

fn memory_origin_to_db(origin: MemoryOrigin) -> &'static str {
    match origin {
        MemoryOrigin::UserProvided => "user_provided",
        MemoryOrigin::ConversationExtracted => "conversation_extracted",
        MemoryOrigin::ToolObserved => "tool_observed",
        MemoryOrigin::Imported => "imported",
    }
}

fn memory_origin_from_db(value: &str) -> Result<MemoryOrigin> {
    match value {
        "user_provided" => Ok(MemoryOrigin::UserProvided),
        "conversation_extracted" => Ok(MemoryOrigin::ConversationExtracted),
        "tool_observed" => Ok(MemoryOrigin::ToolObserved),
        "imported" => Ok(MemoryOrigin::Imported),
        other => bail!("SQLite returned unknown memory origin '{other}'"),
    }
}

fn memory_status_from_db(value: &str) -> Result<MemoryStatus> {
    match value {
        "active" => Ok(MemoryStatus::Active),
        "archived" => Ok(MemoryStatus::Archived),
        other => bail!("SQLite returned unknown memory status '{other}'"),
    }
}

fn memory_namespace_to_db(namespace: &MemoryNamespace) -> Result<(&'static str, Option<&str>)> {
    match namespace {
        MemoryNamespace::Shared => Ok(("shared", None)),
        MemoryNamespace::Agent { agent_id } => {
            if agent_id.trim().is_empty() || agent_id.len() > 128 {
                bail!("memory agent namespace is invalid");
            }
            Ok(("agent", Some(agent_id.as_str())))
        }
    }
}

fn memory_from_row(row: SqliteRow, tags: Vec<String>) -> Result<MemoryRecord> {
    let namespace_kind: String = row.try_get("namespace_kind")?;
    let agent_id: Option<String> = row.try_get("agent_id")?;
    let namespace = match (namespace_kind.as_str(), agent_id) {
        ("shared", None) => MemoryNamespace::Shared,
        ("agent", Some(agent_id)) => MemoryNamespace::agent(agent_id)?,
        _ => bail!("SQLite memory namespace fields are inconsistent"),
    };
    let record = MemoryRecord {
        id: MemoryId::new(row.try_get::<String, _>("memory_id")?)?,
        namespace,
        kind: memory_kind_from_db(&row.try_get::<String, _>("kind")?)?,
        title: row.try_get("title")?,
        content: row.try_get("content")?,
        tags,
        provenance: MemoryProvenance {
            origin: memory_origin_from_db(&row.try_get::<String, _>("provenance_origin")?)?,
            reference: row.try_get("provenance_reference")?,
        },
        confidence: u8::try_from(row.try_get::<i64, _>("confidence")?)
            .context("SQLite memory confidence is out of range")?,
        importance: u8::try_from(row.try_get::<i64, _>("importance")?)
            .context("SQLite memory importance is out of range")?,
        status: memory_status_from_db(&row.try_get::<String, _>("status")?)?,
        created_at_ms: row.try_get("created_at_ms")?,
        updated_at_ms: row.try_get("updated_at_ms")?,
        expires_at_ms: row.try_get("expires_at_ms")?,
        version: u64::try_from(row.try_get::<i64, _>("version")?)
            .context("SQLite memory version is out of range")?,
    };
    record.validate()?;
    Ok(record)
}

const MEMORY_COLUMNS: &str = "
    memory_id, namespace_kind, agent_id, kind, title, content,
    provenance_origin, provenance_reference, confidence, importance,
    status, created_at_ms, updated_at_ms, expires_at_ms, version
";

async fn memory_tags_for_id_tx(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    memory_id: &str,
) -> Result<Vec<String>> {
    let rows = sqlx::query("SELECT tag FROM memory_tags WHERE memory_id = ?1 ORDER BY tag")
        .bind(memory_id)
        .fetch_all(&mut **transaction)
        .await
        .context("failed to read memory tags in transaction")?;
    rows.into_iter()
        .map(|row| row.try_get("tag").map_err(Into::into))
        .collect()
}

async fn memory_tags_for_ids_tx(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    memory_ids: &[String],
) -> Result<std::collections::BTreeMap<String, Vec<String>>> {
    let mut tags_by_memory = std::collections::BTreeMap::<String, Vec<String>>::new();
    for chunk in memory_ids.chunks(400) {
        let mut builder = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            "SELECT memory_id, tag FROM memory_tags WHERE memory_id IN (",
        );
        let mut separated = builder.separated(", ");
        for memory_id in chunk {
            separated.push_bind(memory_id);
        }
        separated.push_unseparated(") ORDER BY memory_id, tag");
        let rows = builder
            .build()
            .fetch_all(&mut **transaction)
            .await
            .context("failed to read memory tags for vector search")?;
        for row in rows {
            let memory_id: String = row.try_get("memory_id")?;
            let tag: String = row.try_get("tag")?;
            tags_by_memory.entry(memory_id).or_default().push(tag);
        }
    }
    Ok(tags_by_memory)
}

async fn insert_memory_tags(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    memory_id: &str,
    tags: &[String],
) -> Result<()> {
    for tag in tags {
        sqlx::query("INSERT INTO memory_tags(memory_id, tag) VALUES (?1, ?2)")
            .bind(memory_id)
            .bind(tag)
            .execute(&mut **transaction)
            .await
            .context("failed to persist memory tag")?;
    }
    Ok(())
}

fn encode_embedding_vector(vector: &EmbeddingVector) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(vector.dimensions() * 4);
    for value in vector.values() {
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    bytes
}

fn decode_embedding_vector(
    blob: &[u8],
    dimensions: i64,
    model: &EmbeddingModel,
) -> Result<EmbeddingVector> {
    let dimensions =
        usize::try_from(dimensions).context("SQLite embedding dimension is out of range")?;
    if dimensions == 0 || dimensions > MAX_EMBEDDING_DIMENSIONS || dimensions != model.dimensions {
        bail!("SQLite embedding dimensions do not match the requested model");
    }
    let expected_bytes = dimensions
        .checked_mul(4)
        .context("SQLite embedding vector byte length overflow")?;
    if blob.len() != expected_bytes {
        bail!("SQLite embedding vector blob has an invalid byte length");
    }
    let values = blob
        .chunks_exact(4)
        .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
        .collect();
    let vector = EmbeddingVector::new(values)?;
    vector.validate_for(model)?;
    Ok(vector)
}

fn memory_embedding_from_row(row: SqliteRow) -> Result<MemoryEmbedding> {
    let model = EmbeddingModel {
        provider_id: row.try_get("provider_id")?,
        model_id: row.try_get("model_id")?,
        space_id: row.try_get("space_id")?,
        dimensions: usize::try_from(row.try_get::<i64, _>("dimensions")?)
            .context("SQLite embedding dimension is out of range")?,
    };
    model.validate()?;
    let blob: Vec<u8> = row.try_get("vector_blob")?;
    let embedding = MemoryEmbedding {
        memory_id: MemoryId::new(row.try_get::<String, _>("memory_id")?)?,
        vector: decode_embedding_vector(&blob, model.dimensions as i64, &model)?,
        model,
        source_content_sha256: row.try_get("source_content_sha256")?,
        indexed_at_ms: row.try_get("indexed_at_ms")?,
    };
    embedding.validate()?;
    Ok(embedding)
}

fn memory_review_candidate_from_row(row: SqliteRow) -> Result<MemoryReviewCandidate> {
    let namespace_kind: String = row.try_get("namespace_kind")?;
    let agent_id: Option<String> = row.try_get("agent_id")?;
    let namespace = match (namespace_kind.as_str(), agent_id) {
        ("shared", None) => MemoryNamespace::Shared,
        ("agent", Some(agent_id)) => MemoryNamespace::agent(agent_id)?,
        _ => bail!("SQLite memory review namespace fields are inconsistent"),
    };
    let tags_json: String = row.try_get("tags_json")?;
    let tags: Vec<String> =
        serde_json::from_str(&tags_json).context("SQLite memory review tags JSON is invalid")?;
    let memory = NewMemory {
        id: MemoryId::new(row.try_get::<String, _>("memory_id")?)?,
        namespace,
        kind: memory_kind_from_db(&row.try_get::<String, _>("kind")?)?,
        title: row.try_get("title")?,
        content: row.try_get("content")?,
        tags,
        provenance: MemoryProvenance {
            origin: memory_origin_from_db(&row.try_get::<String, _>("provenance_origin")?)?,
            reference: row.try_get("provenance_reference")?,
        },
        confidence: u8::try_from(row.try_get::<i64, _>("confidence")?)
            .context("SQLite review confidence is out of range")?,
        importance: u8::try_from(row.try_get::<i64, _>("importance")?)
            .context("SQLite review importance is out of range")?,
        created_at_ms: row.try_get("created_at_ms")?,
        expires_at_ms: row.try_get("expires_at_ms")?,
    };
    let consolidation_sources_json: String = row.try_get("consolidation_sources_json")?;
    let consolidation_sources: Vec<MemoryConsolidationSourceSnapshot> =
        serde_json::from_str(&consolidation_sources_json)
            .context("SQLite consolidation source snapshot JSON is invalid")?;
    let candidate = MemoryReviewCandidate {
        id: MemoryReviewId::new(row.try_get::<String, _>("candidate_id")?)?,
        memory,
        consolidation_sources,
        status: MemoryReviewStatus::from_db_str(&row.try_get::<String, _>("status")?)?,
        submitted_at_ms: row.try_get("submitted_at_ms")?,
        reviewed_at_ms: row.try_get("reviewed_at_ms")?,
        reviewer_id: row.try_get("reviewer_id")?,
        rejection_reason: row.try_get("rejection_reason")?,
        version: u64::try_from(row.try_get::<i64, _>("version")?)
            .context("SQLite memory review version is out of range")?,
    };
    candidate.validate()?;
    Ok(candidate)
}

const MEMORY_REVIEW_COLUMNS: &str = "
    candidate_id, memory_id, namespace_kind, agent_id, kind, title, content,
    tags_json, provenance_origin, provenance_reference, confidence, importance,
    created_at_ms, expires_at_ms, status, submitted_at_ms, reviewed_at_ms,
    reviewer_id, rejection_reason, version, consolidation_sources_json
";

async fn reserve_memory_review_writer(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    candidate_id: &MemoryReviewId,
) -> Result<()> {
    sqlx::query("UPDATE memory_review_candidates SET version = version WHERE candidate_id = ?1")
        .bind(candidate_id.as_str())
        .execute(&mut **transaction)
        .await
        .context("failed to reserve memory review writer")?;
    Ok(())
}

async fn validate_consolidation_sources_tx(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    candidate: &MemoryReviewCandidate,
    reviewed_at_ms: i64,
) -> Result<()> {
    for source in &candidate.consolidation_sources {
        let row = sqlx::query(
            r#"
            SELECT namespace_kind, agent_id, kind, status, version, content,
                   provenance_origin, provenance_reference, created_at_ms,
                   updated_at_ms, expires_at_ms
            FROM memories
            WHERE memory_id = ?1
            "#,
        )
        .bind(source.memory_id.as_str())
        .fetch_optional(&mut **transaction)
        .await
        .context("failed to load consolidation source memory")?
        .with_context(|| {
            format!(
                "consolidation source '{}' no longer exists",
                source.memory_id
            )
        })?;

        let namespace_kind: String = row.try_get("namespace_kind")?;
        let agent_id: Option<String> = row.try_get("agent_id")?;
        let namespace = match (namespace_kind.as_str(), agent_id) {
            ("shared", None) => MemoryNamespace::Shared,
            ("agent", Some(agent_id)) => MemoryNamespace::agent(agent_id)?,
            _ => bail!("consolidation source namespace fields are inconsistent"),
        };
        let kind = memory_kind_from_db(&row.try_get::<String, _>("kind")?)?;
        let status: String = row.try_get("status")?;
        let version: i64 = row.try_get("version")?;
        let content: String = row.try_get("content")?;
        let provenance = MemoryProvenance {
            origin: memory_origin_from_db(&row.try_get::<String, _>("provenance_origin")?)?,
            reference: row.try_get("provenance_reference")?,
        };
        let created_at_ms: i64 = row.try_get("created_at_ms")?;
        let updated_at_ms: i64 = row.try_get("updated_at_ms")?;
        let expires_at_ms: Option<i64> = row.try_get("expires_at_ms")?;

        if status != "active"
            || version != i64::try_from(source.expected_version)?
            || namespace != source.namespace
            || kind != source.kind
            || provenance != source.provenance
            || created_at_ms != source.created_at_ms
            || updated_at_ms != source.updated_at_ms
            || memory_content_sha256(&content) != source.source_content_sha256
        {
            bail!(
                "consolidation source '{}' changed after the proposal was generated",
                source.memory_id
            );
        }
        if updated_at_ms > reviewed_at_ms {
            bail!(
                "consolidation decision timestamp precedes source '{}' update time",
                source.memory_id
            );
        }
        if expires_at_ms.is_some_and(|expires| expires <= reviewed_at_ms) {
            bail!(
                "expired source '{}' cannot be consolidated",
                source.memory_id
            );
        }
        if version == i64::MAX {
            bail!("consolidation source version cannot be incremented");
        }
    }
    Ok(())
}

async fn apply_consolidation_sources_tx(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    candidate: &MemoryReviewCandidate,
    reviewed_at_ms: i64,
) -> Result<()> {
    for source in &candidate.consolidation_sources {
        for relation_kind in ["derived_from", "supersedes"] {
            let relation_material = format!(
                "{}|{}|{}",
                candidate.id.as_str(),
                source.memory_id.as_str(),
                relation_kind
            );
            let relation_id = format!(
                "consolidation-{}",
                memory_content_sha256(&relation_material)
            );
            sqlx::query(
                "INSERT INTO memory_relations (
                    relation_id, source_memory_id, target_memory_id, relation_kind, created_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5)",
            )
            .bind(relation_id)
            .bind(candidate.memory.id.as_str())
            .bind(source.memory_id.as_str())
            .bind(relation_kind)
            .bind(reviewed_at_ms)
            .execute(&mut **transaction)
            .await
            .context("failed to create consolidation lineage relationship")?;
        }

        let archived = sqlx::query(
            "UPDATE memories
             SET status = 'archived', updated_at_ms = ?3, version = version + 1
             WHERE memory_id = ?1 AND version = ?2 AND status = 'active'
               AND updated_at_ms <= ?3 AND version < ?4",
        )
        .bind(source.memory_id.as_str())
        .bind(i64::try_from(source.expected_version)?)
        .bind(reviewed_at_ms)
        .bind(i64::MAX)
        .execute(&mut **transaction)
        .await
        .context("failed to archive consolidated source memory")?;
        if archived.rows_affected() != 1 {
            bail!(
                "consolidation source '{}' changed during approval",
                source.memory_id
            );
        }
    }
    Ok(())
}

fn memory_relation_from_row(row: SqliteRow) -> Result<MemoryRelation> {
    let relation = MemoryRelation {
        id: MemoryRelationId::new(row.try_get::<String, _>("relation_id")?)?,
        source_id: MemoryId::new(row.try_get::<String, _>("source_memory_id")?)?,
        target_id: MemoryId::new(row.try_get::<String, _>("target_memory_id")?)?,
        kind: MemoryRelationKind::from_db_str(&row.try_get::<String, _>("relation_kind")?)?,
        created_at_ms: row.try_get("created_at_ms")?,
    };
    relation.validate()?;
    Ok(relation)
}

async fn reserve_memory_relation_writer(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    source_id: &MemoryId,
    target_id: &MemoryId,
) -> Result<()> {
    // Acquire SQLite's writer reservation before reading endpoint state.
    sqlx::query(
        "UPDATE memories SET version = version
         WHERE memory_id = ?1 OR memory_id = ?2",
    )
    .bind(source_id.as_str())
    .bind(target_id.as_str())
    .execute(&mut **transaction)
    .await
    .context("failed to reserve memory relationship writer")?;
    Ok(())
}

async fn validate_relation_endpoints(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    source_id: &MemoryId,
    target_id: &MemoryId,
) -> Result<(String, Option<String>)> {
    let row = sqlx::query(
        r#"
        SELECT
            source.namespace_kind AS source_namespace_kind,
            source.agent_id AS source_agent_id,
            source.status AS source_status,
            target.namespace_kind AS target_namespace_kind,
            target.agent_id AS target_agent_id,
            target.status AS target_status
        FROM memories AS source
        INNER JOIN memories AS target
            ON target.memory_id = ?2
        WHERE source.memory_id = ?1
        "#,
    )
    .bind(source_id.as_str())
    .bind(target_id.as_str())
    .fetch_optional(&mut **transaction)
    .await
    .context("failed to load memory relationship endpoints")?
    .with_context(|| {
        format!(
            "memory relationship endpoints '{}' and '{}' must both exist",
            source_id, target_id
        )
    })?;

    let source_namespace: String = row.try_get("source_namespace_kind")?;
    let source_agent: Option<String> = row.try_get("source_agent_id")?;
    let source_status: String = row.try_get("source_status")?;
    let target_namespace: String = row.try_get("target_namespace_kind")?;
    let target_agent: Option<String> = row.try_get("target_agent_id")?;
    let target_status: String = row.try_get("target_status")?;

    if source_namespace != target_namespace || source_agent != target_agent {
        bail!("memory relationships cannot cross namespace boundaries");
    }
    if source_status != "active" || target_status != "active" {
        bail!("memory relationships require both endpoints to be active");
    }
    Ok((source_namespace, source_agent))
}

fn status_to_db(status: SessionStatus) -> &'static str {
    match status {
        SessionStatus::Active => "active",
        SessionStatus::Archived => "archived",
    }
}

fn status_from_db(status: &str) -> Result<SessionStatus> {
    match status {
        "active" => Ok(SessionStatus::Active),
        "archived" => Ok(SessionStatus::Archived),
        other => bail!("SQLite returned unknown session status '{other}'"),
    }
}

fn role_to_db(role: ConversationRole) -> &'static str {
    match role {
        ConversationRole::User => "user",
        ConversationRole::Assistant => "assistant",
    }
}

fn role_from_db(role: &str) -> Result<ConversationRole> {
    match role {
        "user" => Ok(ConversationRole::User),
        "assistant" => Ok(ConversationRole::Assistant),
        other => bail!("SQLite returned unknown conversation role '{other}'"),
    }
}

fn turn_status_from_db(status: &str) -> Result<TurnStatus> {
    match status {
        "pending" => Ok(TurnStatus::Pending),
        "completed" => Ok(TurnStatus::Completed),
        "failed" => Ok(TurnStatus::Failed),
        other => bail!("SQLite returned unknown turn status '{other}'"),
    }
}

fn turn_from_row(row: SqliteRow) -> Result<ConversationTurn> {
    let turn = ConversationTurn {
        id: TurnId::new(row.try_get::<String, _>("turn_id")?)?,
        session_id: SessionId::new(row.try_get::<String, _>("session_id")?)?,
        agent_id: row.try_get("agent_id")?,
        user_message_id: MessageId::new(row.try_get::<String, _>("user_message_id")?)?,
        assistant_message_id: row
            .try_get::<Option<String>, _>("assistant_message_id")?
            .map(MessageId::new)
            .transpose()?,
        status: turn_status_from_db(&row.try_get::<String, _>("status")?)?,
        created_at_ms: row.try_get("created_at_ms")?,
        updated_at_ms: row.try_get("updated_at_ms")?,
        failure_code: row
            .try_get::<Option<String>, _>("failure_code")?
            .map(TurnFailureCode::new)
            .transpose()?,
        version: u64::try_from(row.try_get::<i64, _>("version")?)
            .context("SQLite conversation turn version is negative")?,
    };
    turn.validate()?;
    Ok(turn)
}

const TURN_COLUMNS: &str = "
    turn_id, session_id, agent_id, user_message_id, assistant_message_id,
    status, created_at_ms, updated_at_ms, failure_code, version
";

const TURN_COLUMNS_QUALIFIED: &str = "
    turn.turn_id, turn.session_id, turn.agent_id, turn.user_message_id,
    turn.assistant_message_id, turn.status, turn.created_at_ms,
    turn.updated_at_ms, turn.failure_code, turn.version
";

async fn reserve_session_writer(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    session_id: &str,
) -> Result<()> {
    sqlx::query("UPDATE sessions SET version = version WHERE id = ?1")
        .bind(session_id)
        .execute(&mut **transaction)
        .await
        .context("failed to reserve SQLite session writer")?;
    Ok(())
}

async fn verify_turn_fencing_token_in_transaction(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    turn_id: &TurnId,
    fencing_token: u64,
    now_ms: i64,
) -> Result<()> {
    if fencing_token == 0 || fencing_token > i64::MAX as u64 || now_ms < 0 {
        bail!("conversation turn fencing token or timestamp is invalid");
    }
    let active: bool = sqlx::query_scalar(
        "SELECT EXISTS(
            SELECT 1 FROM conversation_turn_leases
            WHERE turn_id = ?1 AND fencing_token = ?2 AND expires_at_ms > ?3
        )",
    )
    .bind(turn_id.as_str())
    .bind(i64::try_from(fencing_token)?)
    .bind(now_ms)
    .fetch_one(&mut **transaction)
    .await
    .context("failed to verify tool checkpoint worker fence")?;
    if !active {
        bail!("stale conversation worker fence; tool checkpoint write rejected");
    }
    Ok(())
}

async fn verify_turn_tool_owner_in_transaction(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    turn_id: &TurnId,
    agent_id: &str,
    session_id: Option<&str>,
) -> Result<()> {
    let row = sqlx::query(
        "SELECT agent_id, session_id, status
         FROM conversation_turns WHERE turn_id = ?1",
    )
    .bind(turn_id.as_str())
    .fetch_optional(&mut **transaction)
    .await
    .context("failed to read conversation turn tool owner")?
    .context("conversation turn for tool execution does not exist")?;
    let stored_agent_id: String = row.try_get("agent_id")?;
    let stored_session_id: String = row.try_get("session_id")?;
    let status: String = row.try_get("status")?;
    if stored_agent_id != agent_id
        || Some(stored_session_id.as_str()) != session_id
        || status != "pending"
    {
        bail!("tool execution identity does not match its pending conversation turn");
    }
    Ok(())
}

async fn verify_tool_event_fence_in_transaction(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    event: &ToolAuditEvent,
) -> Result<()> {
    event.validate_fence()?;
    if let (Some(turn_id), Some(fencing_token)) = (&event.turn_id, event.fencing_token) {
        reserve_turn_writer(transaction, turn_id.as_str()).await?;
        verify_turn_fencing_token_in_transaction(
            transaction,
            turn_id,
            fencing_token,
            sqlite_integer(event.occurred_at_ms, "tool event timestamp")?,
        )
        .await?;
        verify_turn_tool_owner_in_transaction(
            transaction,
            turn_id,
            &event.agent_id,
            event.session_id.as_ref().map(SessionId::as_str),
        )
        .await?;
    }
    Ok(())
}

async fn verify_turn_lease_in_transaction(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    lease: &ConversationTurnLease,
    now_ms: i64,
) -> Result<()> {
    lease.validate()?;
    if !lease.is_active_at(now_ms) {
        bail!("conversation turn lease has expired");
    }
    let row = sqlx::query(
        "SELECT owner_id, fencing_token, expires_at_ms
         FROM conversation_turn_leases WHERE turn_id = ?1",
    )
    .bind(lease.turn_id.as_str())
    .fetch_optional(&mut **transaction)
    .await
    .context("failed to verify conversation turn lease")?
    .context("conversation turn lease does not exist")?;
    let owner_id: String = row.try_get("owner_id")?;
    let fencing_token: i64 = row.try_get("fencing_token")?;
    let expires_at_ms: i64 = row.try_get("expires_at_ms")?;
    if owner_id != lease.owner_id
        || fencing_token != i64::try_from(lease.fencing_token)?
        || expires_at_ms <= now_ms
    {
        bail!("conversation turn lease fencing check failed");
    }
    Ok(())
}

async fn reserve_turn_writer(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    turn_id: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE sessions SET version = version
         WHERE id = (SELECT session_id FROM conversation_turns WHERE turn_id = ?1)",
    )
    .bind(turn_id)
    .execute(&mut **transaction)
    .await
    .context("failed to reserve SQLite turn writer")?;
    Ok(())
}

fn same_persisted_message(saved: &ConversationMessage, input: &NewConversationMessage) -> bool {
    saved.id == input.id
        && saved.session_id == input.session_id
        && saved.role == input.role
        && saved.content == input.content
        && saved.created_at_ms == input.created_at_ms
        && saved.execution == input.execution
}

fn session_from_row(row: SqliteRow) -> Result<Session> {
    let id = SessionId::new(row.try_get::<String, _>("id")?)?;
    let agent_id: String = row.try_get("agent_id")?;
    let title: Option<String> = row.try_get("title")?;
    let status: String = row.try_get("status")?;
    let created_at_ms: i64 = row.try_get("created_at_ms")?;
    let updated_at_ms: i64 = row.try_get("updated_at_ms")?;
    let version: i64 = row.try_get("version")?;

    let session = Session {
        id,
        agent_id,
        title,
        status: status_from_db(&status)?,
        created_at_ms,
        updated_at_ms,
        version: u64::try_from(version).context("SQLite session version is negative")?,
    };
    session.validate()?;
    Ok(session)
}

fn message_from_row(row: SqliteRow) -> Result<ConversationMessage> {
    let id = MessageId::new(row.try_get::<String, _>("id")?)?;
    let session_id = SessionId::new(row.try_get::<String, _>("session_id")?)?;
    let sequence: i64 = row.try_get("sequence")?;
    let role: String = row.try_get("role")?;
    let content: String = row.try_get("content")?;
    let created_at_ms: i64 = row.try_get("created_at_ms")?;
    let execution_json: Option<String> = row.try_get("execution_json")?;
    let execution = execution_json
        .map(|json| {
            serde_json::from_str::<AssistantExecutionMetadata>(&json)
                .context("SQLite assistant execution metadata is invalid")
        })
        .transpose()?;

    let message = ConversationMessage {
        id,
        session_id,
        sequence: u64::try_from(sequence).context("SQLite message sequence is negative")?,
        role: role_from_db(&role)?,
        content,
        created_at_ms,
        execution,
    };
    message.validate()?;
    Ok(message)
}

#[async_trait::async_trait]
impl SessionStore for SqliteSessionStore {
    async fn create_session(&self, input: NewSession) -> Result<Session> {
        input.validate()?;
        let session = Session::from_new(input)?;

        sqlx::query(
            r#"
            INSERT INTO sessions (
                id, agent_id, title, status, created_at_ms, updated_at_ms, version
            ) VALUES (?1, ?2, ?3, 'active', ?4, ?4, 1)
            "#,
        )
        .bind(session.id.as_str())
        .bind(&session.agent_id)
        .bind(session.title.as_deref())
        .bind(session.created_at_ms)
        .execute(&self.pool)
        .await
        .with_context(|| format!("failed to create session '{}'", session.id))?;

        Ok(session)
    }

    async fn get_session(&self, session_id: SessionId) -> Result<Option<Session>> {
        let row = sqlx::query(
            r#"
            SELECT id, agent_id, title, status, created_at_ms, updated_at_ms, version
            FROM sessions
            WHERE id = ?1
            "#,
        )
        .bind(session_id.as_str())
        .fetch_optional(&self.pool)
        .await
        .with_context(|| format!("failed to read session '{session_id}'"))?;

        row.map(session_from_row).transpose()
    }

    async fn list_sessions(&self, query: SessionListQuery) -> Result<Vec<Session>> {
        query.validate()?;
        let offset = i64::try_from(query.offset)
            .context("session list offset exceeds SQLite integer range")?;
        let status = query.status.map(status_to_db);

        let rows = sqlx::query(
            r#"
            SELECT id, agent_id, title, status, created_at_ms, updated_at_ms, version
            FROM sessions
            WHERE (?1 IS NULL OR agent_id = ?1)
              AND (?2 IS NULL OR status = ?2)
            ORDER BY created_at_ms ASC, id ASC
            LIMIT ?3 OFFSET ?4
            "#,
        )
        .bind(query.agent_id.as_deref())
        .bind(status)
        .bind(i64::from(query.limit))
        .bind(offset)
        .fetch_all(&self.pool)
        .await
        .context("failed to list sessions")?;

        rows.into_iter().map(session_from_row).collect()
    }

    async fn archive_session(&self, session_id: SessionId, archived_at_ms: i64) -> Result<Session> {
        if archived_at_ms < 0 {
            bail!("archived_at_ms must not be negative");
        }

        let mut transaction = self.pool.begin().await?;
        let update = sqlx::query(
            r#"
            UPDATE sessions
            SET status = 'archived',
                updated_at_ms = CASE
                    WHEN updated_at_ms < ?1 THEN ?1
                    ELSE updated_at_ms
                END,
                version = version + 1
            WHERE id = ?2
              AND status = 'active'
              AND version < ?3
              AND NOT EXISTS (
                  SELECT 1 FROM conversation_turns
                  WHERE session_id = ?2 AND status = 'pending'
              )
            "#,
        )
        .bind(archived_at_ms)
        .bind(session_id.as_str())
        .bind(MAX_SQLITE_INTEGER)
        .execute(&mut *transaction)
        .await
        .with_context(|| format!("failed to archive session '{session_id}'"))?;

        let row = sqlx::query(
            r#"
            SELECT id, agent_id, title, status, created_at_ms, updated_at_ms, version
            FROM sessions
            WHERE id = ?1
            "#,
        )
        .bind(session_id.as_str())
        .fetch_optional(&mut *transaction)
        .await?;

        let row = row.with_context(|| format!("session '{session_id}' does not exist"))?;
        let session = session_from_row(row)?;

        if update.rows_affected() == 0 && session.status == SessionStatus::Active {
            let has_pending_turn: bool = sqlx::query_scalar(
                "SELECT EXISTS(
                SELECT 1 FROM conversation_turns
                WHERE session_id = ?1 AND status = 'pending'
            )",
            )
            .bind(session_id.as_str())
            .fetch_one(&mut *transaction)
            .await?;
            if has_pending_turn {
                bail!("session '{session_id}' has a pending turn and cannot be archived");
            }
            bail!("session '{session_id}' version cannot be incremented");
        }

        transaction.commit().await?;
        Ok(session)
    }

    async fn append_message(&self, input: NewConversationMessage) -> Result<ConversationMessage> {
        input.validate()?;
        let execution_json = input
            .execution
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .context("failed to encode assistant execution metadata")?;

        // The first write obtains SQLite's writer reservation before sequence
        // allocation. Competing writers wait under busy_timeout and then see the
        // committed sequence, preventing duplicate per-session sequence values.
        let mut transaction = self.pool.begin().await?;
        let update = sqlx::query(
            r#"
            UPDATE sessions
            SET updated_at_ms = CASE
                    WHEN updated_at_ms < ?1 THEN ?1
                    ELSE updated_at_ms
                END,
                version = version + 1
            WHERE id = ?2
              AND status = 'active'
              AND version < ?3
              AND NOT EXISTS (
                  SELECT 1 FROM conversation_turns
                  WHERE session_id = ?2 AND status = 'pending'
              )
            "#,
        )
        .bind(input.created_at_ms)
        .bind(input.session_id.as_str())
        .bind(MAX_SQLITE_INTEGER)
        .execute(&mut *transaction)
        .await
        .with_context(|| {
            format!(
                "failed to reserve append for session '{}'",
                input.session_id
            )
        })?;

        if update.rows_affected() == 0 {
            let row = sqlx::query("SELECT status, version FROM sessions WHERE id = ?1")
                .bind(input.session_id.as_str())
                .fetch_optional(&mut *transaction)
                .await?;

            match row {
                None => bail!("session '{}' does not exist", input.session_id),
                Some(row) => {
                    let status: String = row.try_get("status")?;
                    let version: i64 = row.try_get("version")?;
                    if status == "archived" {
                        bail!("session '{}' is archived", input.session_id);
                    }
                    if version == MAX_SQLITE_INTEGER {
                        bail!(
                            "session '{}' version cannot be incremented",
                            input.session_id
                        );
                    }
                    let has_pending_turn: bool = sqlx::query_scalar(
                        "SELECT EXISTS(
                            SELECT 1 FROM conversation_turns
                            WHERE session_id = ?1 AND status = 'pending'
                        )",
                    )
                    .bind(input.session_id.as_str())
                    .fetch_one(&mut *transaction)
                    .await?;
                    if has_pending_turn {
                        bail!("session '{}' has a pending turn", input.session_id);
                    }
                    bail!("session '{}' is not writable", input.session_id);
                }
            }
        }

        let last_sequence: Option<i64> = sqlx::query_scalar(
            "SELECT MAX(sequence) FROM conversation_messages WHERE session_id = ?1",
        )
        .bind(input.session_id.as_str())
        .fetch_one(&mut *transaction)
        .await
        .context("failed to allocate conversation message sequence")?;

        let sequence = match last_sequence {
            Some(previous) => previous
                .checked_add(1)
                .context("conversation message sequence overflow")?,
            None => 1,
        };

        sqlx::query(
            r#"
            INSERT INTO conversation_messages (
                id, session_id, sequence, role, content, created_at_ms, execution_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            "#,
        )
        .bind(input.id.as_str())
        .bind(input.session_id.as_str())
        .bind(sequence)
        .bind(role_to_db(input.role))
        .bind(&input.content)
        .bind(input.created_at_ms)
        .bind(execution_json)
        .execute(&mut *transaction)
        .await
        .with_context(|| {
            format!(
                "failed to append message '{}' to session '{}'",
                input.id, input.session_id
            )
        })?;

        transaction
            .commit()
            .await
            .context("failed to commit conversation message")?;

        Ok(ConversationMessage {
            id: input.id,
            session_id: input.session_id,
            sequence: u64::try_from(sequence).context("allocated message sequence is negative")?,
            role: input.role,
            content: input.content,
            created_at_ms: input.created_at_ms,
            execution: input.execution,
        })
    }

    async fn list_messages(&self, query: MessageListQuery) -> Result<Vec<ConversationMessage>> {
        query.validate()?;

        let session_exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM sessions WHERE id = ?1)")
                .bind(query.session_id.as_str())
                .fetch_one(&self.pool)
                .await
                .context("failed to verify conversation session")?;
        if !session_exists {
            bail!("session '{}' does not exist", query.session_id);
        }

        let after_sequence = query
            .after_sequence
            .map(i64::try_from)
            .transpose()
            .context("message cursor exceeds SQLite integer range")?;

        let rows = sqlx::query(
            r#"
            SELECT id, session_id, sequence, role, content, created_at_ms, execution_json
            FROM conversation_messages
            WHERE session_id = ?1
              AND (?2 IS NULL OR sequence > ?2)
            ORDER BY sequence ASC
            LIMIT ?3
            "#,
        )
        .bind(query.session_id.as_str())
        .bind(after_sequence)
        .bind(i64::from(query.limit))
        .fetch_all(&self.pool)
        .await
        .with_context(|| format!("failed to list messages for session '{}'", query.session_id))?;

        rows.into_iter().map(message_from_row).collect()
    }
}

#[async_trait::async_trait]
impl ConversationTurnStore for SqliteSessionStore {
    async fn begin_turn(&self, request: BeginTurnRequest) -> Result<ConversationTurn> {
        request.validate()?;
        let mut transaction = self.pool.begin().await?;
        reserve_session_writer(&mut transaction, request.session_id.as_str()).await?;

        // An exact retry of the same pending turn is idempotent and does not
        // increment the owning session version or append a duplicate user message.
        let existing_row = sqlx::query(&format!(
            "SELECT {TURN_COLUMNS} FROM conversation_turns WHERE turn_id = ?1"
        ))
        .bind(request.id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to check existing conversation turn")?;

        if let Some(row) = existing_row {
            let existing = turn_from_row(row)?;
            if existing.status == TurnStatus::Pending
                && existing.session_id == request.session_id
                && existing.agent_id == request.agent_id
                && existing.user_message_id == request.user_message.id
            {
                let saved_row = sqlx::query(
                    "SELECT id, session_id, sequence, role, content, created_at_ms, execution_json
                     FROM conversation_messages WHERE id = ?1",
                )
                .bind(request.user_message.id.as_str())
                .fetch_optional(&mut *transaction)
                .await
                .context("failed to read existing turn user message")?;
                let saved = saved_row
                    .map(message_from_row)
                    .transpose()?
                    .context("pending turn user message is missing")?;
                if same_persisted_message(&saved, &request.user_message) {
                    transaction.commit().await?;
                    return Ok(existing);
                }
            }
            bail!(
                "turn '{}' already exists with a conflicting request or terminal status",
                request.id
            );
        }

        // This write obtains SQLite's writer reservation before sequence allocation.
        let session_update = sqlx::query(
            r#"
            UPDATE sessions
            SET updated_at_ms = CASE
                    WHEN updated_at_ms < ?1 THEN ?1
                    ELSE updated_at_ms
                END,
                version = version + 1
            WHERE id = ?2
              AND agent_id = ?3
              AND status = 'active'
              AND version < ?4
            "#,
        )
        .bind(request.created_at_ms())
        .bind(request.session_id.as_str())
        .bind(&request.agent_id)
        .bind(MAX_SQLITE_INTEGER)
        .execute(&mut *transaction)
        .await
        .context("failed to reserve session for beginning a turn")?;

        if session_update.rows_affected() == 0 {
            let row = sqlx::query("SELECT agent_id, status, version FROM sessions WHERE id = ?1")
                .bind(request.session_id.as_str())
                .fetch_optional(&mut *transaction)
                .await?;
            match row {
                None => bail!("session '{}' does not exist", request.session_id),
                Some(row) => {
                    let agent_id: String = row.try_get("agent_id")?;
                    let status: String = row.try_get("status")?;
                    let version: i64 = row.try_get("version")?;
                    if status == "archived" {
                        bail!("session '{}' is archived", request.session_id);
                    }
                    if agent_id != request.agent_id {
                        bail!("turn agent_id does not match the owning session agent");
                    }
                    if version == MAX_SQLITE_INTEGER {
                        bail!(
                            "session '{}' version cannot be incremented",
                            request.session_id
                        );
                    }
                    bail!("session '{}' is not writable", request.session_id);
                }
            }
        }

        let pending_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM conversation_turns
                WHERE session_id = ?1 AND status = 'pending'
            )",
        )
        .bind(request.session_id.as_str())
        .fetch_one(&mut *transaction)
        .await?;
        if pending_exists {
            bail!(
                "session '{}' already has a pending turn",
                request.session_id
            );
        }

        let last_sequence: Option<i64> = sqlx::query_scalar(
            "SELECT MAX(sequence) FROM conversation_messages WHERE session_id = ?1",
        )
        .bind(request.session_id.as_str())
        .fetch_one(&mut *transaction)
        .await?;
        let sequence = match last_sequence {
            Some(previous) => previous
                .checked_add(1)
                .context("conversation message sequence overflow")?,
            None => 1,
        };

        sqlx::query(
            r#"
            INSERT INTO conversation_messages (
                id, session_id, sequence, role, content, created_at_ms, execution_json
            ) VALUES (?1, ?2, ?3, 'user', ?4, ?5, NULL)
            "#,
        )
        .bind(request.user_message.id.as_str())
        .bind(request.session_id.as_str())
        .bind(sequence)
        .bind(&request.user_message.content)
        .bind(request.user_message.created_at_ms)
        .execute(&mut *transaction)
        .await
        .with_context(|| {
            format!(
                "failed to persist user message '{}' for turn '{}'",
                request.user_message.id, request.id
            )
        })?;

        // Read the timestamp before moving owned fields out of the request.
        let created_at_ms = request.created_at_ms();
        let turn = ConversationTurn {
            id: request.id,
            session_id: request.session_id,
            agent_id: request.agent_id,
            user_message_id: request.user_message.id,
            assistant_message_id: None,
            status: TurnStatus::Pending,
            created_at_ms,
            updated_at_ms: created_at_ms,
            failure_code: None,
            version: 1,
        };
        turn.validate()?;

        sqlx::query(
            r#"
            INSERT INTO conversation_turns (
                turn_id, session_id, agent_id, user_message_id, assistant_message_id,
                status, created_at_ms, updated_at_ms, failure_code, version
            ) VALUES (?1, ?2, ?3, ?4, NULL, 'pending', ?5, ?5, NULL, 1)
            "#,
        )
        .bind(turn.id.as_str())
        .bind(turn.session_id.as_str())
        .bind(&turn.agent_id)
        .bind(turn.user_message_id.as_str())
        .bind(turn.created_at_ms)
        .execute(&mut *transaction)
        .await
        .with_context(|| format!("failed to create pending turn '{}'", turn.id))?;

        transaction
            .commit()
            .await
            .context("failed to commit pending turn")?;
        Ok(turn)
    }

    async fn get_turn(&self, turn_id: TurnId) -> Result<Option<ConversationTurn>> {
        let row = sqlx::query(&format!(
            "SELECT {TURN_COLUMNS} FROM conversation_turns WHERE turn_id = ?1"
        ))
        .bind(turn_id.as_str())
        .fetch_optional(&self.pool)
        .await
        .with_context(|| format!("failed to read turn '{turn_id}'"))?;
        row.map(turn_from_row).transpose()
    }

    async fn list_pending_turns(&self, query: PendingTurnQuery) -> Result<Vec<ConversationTurn>> {
        query.validate()?;
        let after_turn_id = query.after_turn_id.as_ref().map(TurnId::as_str);
        let rows = sqlx::query(&format!(
            r#"
            SELECT {TURN_COLUMNS}
            FROM conversation_turns
            WHERE status = 'pending'
              AND (?1 IS NULL OR agent_id = ?1)
              AND (
                  ?2 IS NULL
                  OR created_at_ms > ?2
                  OR (created_at_ms = ?2 AND turn_id > ?3)
              )
            ORDER BY created_at_ms ASC, turn_id ASC
            LIMIT ?4
            "#
        ))
        .bind(query.agent_id.as_deref())
        .bind(query.after_created_at_ms)
        .bind(after_turn_id)
        .bind(i64::from(query.limit))
        .fetch_all(&self.pool)
        .await
        .context("failed to list pending conversation turns")?;

        rows.into_iter().map(turn_from_row).collect()
    }

    async fn list_completed_turn_messages(
        &self,
        session_id: SessionId,
        limit: u32,
    ) -> Result<Vec<ConversationMessage>> {
        if !(1..=astra_core::MAX_PAGE_SIZE).contains(&limit) {
            bail!(
                "completed turn history limit must be between 1 and {}",
                astra_core::MAX_PAGE_SIZE
            );
        }

        let rows = sqlx::query(
            r#"
            WITH recent_turns AS (
                SELECT user_message_id, assistant_message_id
                FROM conversation_turns
                WHERE session_id = ?1 AND status = 'completed'
                ORDER BY updated_at_ms DESC, turn_id DESC
                LIMIT ?2
            )
            SELECT
                message.id,
                message.session_id,
                message.sequence,
                message.role,
                message.content,
                message.created_at_ms,
                message.execution_json
            FROM recent_turns AS turn
            JOIN conversation_messages AS message
              ON message.id = turn.user_message_id
              OR message.id = turn.assistant_message_id
            WHERE message.session_id = ?1
            ORDER BY message.sequence ASC
            "#,
        )
        .bind(session_id.as_str())
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await
        .with_context(|| {
            format!("failed to list completed turn history for session '{session_id}'")
        })?;

        rows.into_iter().map(message_from_row).collect()
    }

    async fn complete_turn(&self, request: CompleteTurnRequest) -> Result<ConversationTurn> {
        request.validate()?;
        let mut transaction = self.pool.begin().await?;
        reserve_turn_writer(&mut transaction, request.turn_id.as_str()).await?;
        let turn_row = sqlx::query(&format!(
            "SELECT {TURN_COLUMNS} FROM conversation_turns WHERE turn_id = ?1"
        ))
        .bind(request.turn_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to read turn before completion")?;
        let turn = turn_row
            .map(turn_from_row)
            .transpose()?
            .with_context(|| format!("turn '{}' does not exist", request.turn_id))?;

        if turn.status == TurnStatus::Completed {
            if turn.assistant_message_id.as_ref() == Some(&request.assistant_message.id)
                && turn.updated_at_ms == request.completed_at_ms
            {
                let row = sqlx::query(
                    "SELECT id, session_id, sequence, role, content, created_at_ms, execution_json
                     FROM conversation_messages WHERE id = ?1",
                )
                .bind(request.assistant_message.id.as_str())
                .fetch_optional(&mut *transaction)
                .await?;
                let saved = row
                    .map(message_from_row)
                    .transpose()?
                    .context("completed turn assistant message is missing")?;
                if same_persisted_message(&saved, &request.assistant_message) {
                    transaction.commit().await?;
                    return Ok(turn);
                }
            }
            bail!(
                "turn '{}' is already completed with a different result",
                request.turn_id
            );
        }
        if turn.status != TurnStatus::Pending {
            bail!("turn '{}' is not pending", request.turn_id);
        }
        if request.assistant_message.session_id != turn.session_id {
            bail!("assistant message session_id does not match turn session_id");
        }
        if request.completed_at_ms < turn.created_at_ms
            || request.assistant_message.created_at_ms < turn.created_at_ms
            || request.assistant_message.created_at_ms > request.completed_at_ms
        {
            bail!("assistant message and completion timestamps must follow turn creation");
        }

        let session_update = sqlx::query(
            r#"
            UPDATE sessions
            SET updated_at_ms = CASE
                    WHEN updated_at_ms < ?1 THEN ?1
                    ELSE updated_at_ms
                END,
                version = version + 1
            WHERE id = ?2 AND status = 'active' AND version < ?3
            "#,
        )
        .bind(request.assistant_message.created_at_ms)
        .bind(turn.session_id.as_str())
        .bind(MAX_SQLITE_INTEGER)
        .execute(&mut *transaction)
        .await
        .context("failed to reserve session for turn completion")?;
        if session_update.rows_affected() == 0 {
            let status: Option<String> =
                sqlx::query_scalar("SELECT status FROM sessions WHERE id = ?1")
                    .bind(turn.session_id.as_str())
                    .fetch_optional(&mut *transaction)
                    .await?;
            match status.as_deref() {
                None => bail!("session '{}' does not exist", turn.session_id),
                Some("archived") => bail!("session '{}' is archived", turn.session_id),
                _ => bail!(
                    "session '{}' version cannot be incremented",
                    turn.session_id
                ),
            }
        }

        let last_sequence: Option<i64> = sqlx::query_scalar(
            "SELECT MAX(sequence) FROM conversation_messages WHERE session_id = ?1",
        )
        .bind(turn.session_id.as_str())
        .fetch_one(&mut *transaction)
        .await?;
        let sequence = match last_sequence {
            Some(previous) => previous
                .checked_add(1)
                .context("conversation message sequence overflow")?,
            None => 1,
        };

        let execution_json = request
            .assistant_message
            .execution
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .context("failed to encode assistant execution metadata")?;
        sqlx::query(
            r#"
            INSERT INTO conversation_messages (
                id, session_id, sequence, role, content, created_at_ms, execution_json
            ) VALUES (?1, ?2, ?3, 'assistant', ?4, ?5, ?6)
            "#,
        )
        .bind(request.assistant_message.id.as_str())
        .bind(turn.session_id.as_str())
        .bind(sequence)
        .bind(&request.assistant_message.content)
        .bind(request.assistant_message.created_at_ms)
        .bind(execution_json)
        .execute(&mut *transaction)
        .await
        .with_context(|| format!("failed to persist assistant message for turn '{}'", turn.id))?;

        let update = sqlx::query(
            r#"
            UPDATE conversation_turns
            SET assistant_message_id = ?1,
                status = 'completed',
                updated_at_ms = ?2,
                version = version + 1
            WHERE turn_id = ?3 AND status = 'pending' AND version < ?4
            "#,
        )
        .bind(request.assistant_message.id.as_str())
        .bind(request.completed_at_ms)
        .bind(turn.id.as_str())
        .bind(MAX_SQLITE_INTEGER)
        .execute(&mut *transaction)
        .await
        .context("failed to mark conversation turn completed")?;
        if update.rows_affected() != 1 {
            bail!("turn '{}' could not transition to completed", turn.id);
        }

        let row = sqlx::query(&format!(
            "SELECT {TURN_COLUMNS} FROM conversation_turns WHERE turn_id = ?1"
        ))
        .bind(turn.id.as_str())
        .fetch_one(&mut *transaction)
        .await?;
        let completed = turn_from_row(row)?;
        transaction
            .commit()
            .await
            .context("failed to commit completed conversation turn")?;
        Ok(completed)
    }

    async fn fail_turn(&self, request: FailTurnRequest) -> Result<ConversationTurn> {
        request.validate()?;
        let mut transaction = self.pool.begin().await?;
        reserve_turn_writer(&mut transaction, request.turn_id.as_str()).await?;
        let row = sqlx::query(&format!(
            "SELECT {TURN_COLUMNS} FROM conversation_turns WHERE turn_id = ?1"
        ))
        .bind(request.turn_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to read turn before failure transition")?;
        let turn = row
            .map(turn_from_row)
            .transpose()?
            .with_context(|| format!("turn '{}' does not exist", request.turn_id))?;

        if turn.status == TurnStatus::Failed
            && turn.failure_code.as_ref() == Some(&request.failure_code)
            && turn.updated_at_ms == request.failed_at_ms
        {
            transaction.commit().await?;
            return Ok(turn);
        }
        if turn.status != TurnStatus::Pending {
            bail!("turn '{}' is not pending", request.turn_id);
        }
        if request.failed_at_ms < turn.created_at_ms {
            bail!("failed_at_ms must not precede turn creation");
        }

        let session_update = sqlx::query(
            r#"
            UPDATE sessions
            SET updated_at_ms = CASE
                    WHEN updated_at_ms < ?1 THEN ?1
                    ELSE updated_at_ms
                END,
                version = version + 1
            WHERE id = ?2 AND status = 'active' AND version < ?3
            "#,
        )
        .bind(request.failed_at_ms)
        .bind(turn.session_id.as_str())
        .bind(MAX_SQLITE_INTEGER)
        .execute(&mut *transaction)
        .await
        .context("failed to reserve session for turn failure")?;
        if session_update.rows_affected() == 0 {
            bail!(
                "session '{}' is not writable for turn failure",
                turn.session_id
            );
        }

        let update = sqlx::query(
            r#"
            UPDATE conversation_turns
            SET status = 'failed',
                failure_code = ?1,
                updated_at_ms = ?2,
                version = version + 1
            WHERE turn_id = ?3 AND status = 'pending' AND version < ?4
            "#,
        )
        .bind(request.failure_code.as_str())
        .bind(request.failed_at_ms)
        .bind(turn.id.as_str())
        .bind(MAX_SQLITE_INTEGER)
        .execute(&mut *transaction)
        .await
        .context("failed to mark conversation turn failed")?;
        if update.rows_affected() != 1 {
            bail!("turn '{}' could not transition to failed", turn.id);
        }

        let row = sqlx::query(&format!(
            "SELECT {TURN_COLUMNS} FROM conversation_turns WHERE turn_id = ?1"
        ))
        .bind(turn.id.as_str())
        .fetch_one(&mut *transaction)
        .await?;
        let failed = turn_from_row(row)?;
        transaction
            .commit()
            .await
            .context("failed to commit failed conversation turn")?;
        Ok(failed)
    }

    async fn claim_turn_lease(
        &self,
        turn_id: TurnId,
        owner_id: String,
        now_ms: i64,
        ttl_ms: i64,
    ) -> Result<ConversationTurnLease> {
        self.claim_turn_lease_impl(turn_id, owner_id, now_ms, ttl_ms)
            .await
    }

    async fn get_turn_lease(&self, turn_id: TurnId) -> Result<Option<ConversationTurnLease>> {
        self.get_turn_lease_impl(turn_id).await
    }

    async fn release_turn_lease(
        &self,
        lease: ConversationTurnLease,
        released_at_ms: i64,
    ) -> Result<bool> {
        self.release_turn_lease_impl(lease, released_at_ms).await
    }

    async fn complete_turn_with_lease(
        &self,
        request: CompleteTurnRequest,
        lease: ConversationTurnLease,
    ) -> Result<ConversationTurn> {
        self.complete_turn_with_lease_impl(request, lease).await
    }

    async fn fail_turn_with_lease(
        &self,
        request: FailTurnRequest,
        lease: ConversationTurnLease,
    ) -> Result<ConversationTurn> {
        self.fail_turn_with_lease_impl(request, lease).await
    }

    async fn list_recoverable_pending_turns(
        &self,
        query: PendingTurnQuery,
        now_ms: i64,
    ) -> Result<Vec<ConversationTurn>> {
        self.list_recoverable_pending_turns_impl(query, now_ms)
            .await
    }
}

fn sqlite_integer(value: u64, field: &str) -> Result<i64> {
    i64::try_from(value).with_context(|| format!("{field} exceeds SQLite's integer range"))
}

fn tool_error_code_to_db(code: ToolErrorCode) -> &'static str {
    match code {
        ToolErrorCode::ToolNotFound => "tool_not_found",
        ToolErrorCode::InvalidInvocation => "invalid_invocation",
        ToolErrorCode::PolicyDenied => "policy_denied",
        ToolErrorCode::ApprovalRequired => "approval_required",
        ToolErrorCode::PolicyUnavailable => "policy_unavailable",
        ToolErrorCode::AuditUnavailable => "audit_unavailable",
        ToolErrorCode::DeadlineExceeded => "deadline_exceeded",
        ToolErrorCode::ConcurrencyUnavailable => "concurrency_unavailable",
        ToolErrorCode::ExecutionFailed => "execution_failed",
        ToolErrorCode::OutputTooLarge => "output_too_large",
        ToolErrorCode::ApprovalExpired => "approval_expired",
        ToolErrorCode::ApprovalRejected => "approval_rejected",
        ToolErrorCode::ApprovalMismatch => "approval_mismatch",
        ToolErrorCode::ApprovalAlreadyConsumed => "approval_already_consumed",
        ToolErrorCode::ApprovalUnavailable => "approval_unavailable",
    }
}

fn tool_error_code_from_db(value: &str) -> Result<ToolErrorCode> {
    match value {
        "tool_not_found" => Ok(ToolErrorCode::ToolNotFound),
        "invalid_invocation" => Ok(ToolErrorCode::InvalidInvocation),
        "policy_denied" => Ok(ToolErrorCode::PolicyDenied),
        "approval_required" => Ok(ToolErrorCode::ApprovalRequired),
        "policy_unavailable" => Ok(ToolErrorCode::PolicyUnavailable),
        "audit_unavailable" => Ok(ToolErrorCode::AuditUnavailable),
        "deadline_exceeded" => Ok(ToolErrorCode::DeadlineExceeded),
        "concurrency_unavailable" => Ok(ToolErrorCode::ConcurrencyUnavailable),
        "execution_failed" => Ok(ToolErrorCode::ExecutionFailed),
        "output_too_large" => Ok(ToolErrorCode::OutputTooLarge),
        "approval_expired" => Ok(ToolErrorCode::ApprovalExpired),
        "approval_rejected" => Ok(ToolErrorCode::ApprovalRejected),
        "approval_mismatch" => Ok(ToolErrorCode::ApprovalMismatch),
        "approval_already_consumed" => Ok(ToolErrorCode::ApprovalAlreadyConsumed),
        "approval_unavailable" => Ok(ToolErrorCode::ApprovalUnavailable),
        other => bail!("SQLite returned unknown tool execution failure code '{other}'"),
    }
}

fn tool_ledger_status_to_db(status: ToolExecutionLedgerStatus) -> &'static str {
    match status {
        ToolExecutionLedgerStatus::Started => "started",
        ToolExecutionLedgerStatus::Completed => "completed",
        ToolExecutionLedgerStatus::Failed => "failed",
        ToolExecutionLedgerStatus::Denied => "denied",
        ToolExecutionLedgerStatus::Unknown => "unknown",
        ToolExecutionLedgerStatus::ReconciledCompleted => "reconciled_completed",
        ToolExecutionLedgerStatus::ReconciledFailed => "reconciled_failed",
        ToolExecutionLedgerStatus::ReconciledNotExecuted => "reconciled_not_executed",
    }
}

fn tool_ledger_status_from_db(value: &str) -> Result<ToolExecutionLedgerStatus> {
    match value {
        "started" => Ok(ToolExecutionLedgerStatus::Started),
        "completed" => Ok(ToolExecutionLedgerStatus::Completed),
        "failed" => Ok(ToolExecutionLedgerStatus::Failed),
        "denied" => Ok(ToolExecutionLedgerStatus::Denied),
        "unknown" => Ok(ToolExecutionLedgerStatus::Unknown),
        "reconciled_completed" => Ok(ToolExecutionLedgerStatus::ReconciledCompleted),
        "reconciled_failed" => Ok(ToolExecutionLedgerStatus::ReconciledFailed),
        "reconciled_not_executed" => Ok(ToolExecutionLedgerStatus::ReconciledNotExecuted),
        other => bail!("SQLite returned unknown tool execution ledger status '{other}'"),
    }
}

fn tool_resolution_to_db(resolution: ToolExecutionResolution) -> &'static str {
    match resolution {
        ToolExecutionResolution::ConfirmedCompleted => "confirmed_completed",
        ToolExecutionResolution::ConfirmedFailed => "confirmed_failed",
        ToolExecutionResolution::ConfirmedNotExecuted => "confirmed_not_executed",
    }
}

fn tool_resolution_from_db(value: &str) -> Result<ToolExecutionResolution> {
    match value {
        "confirmed_completed" => Ok(ToolExecutionResolution::ConfirmedCompleted),
        "confirmed_failed" => Ok(ToolExecutionResolution::ConfirmedFailed),
        "confirmed_not_executed" => Ok(ToolExecutionResolution::ConfirmedNotExecuted),
        other => bail!("SQLite returned unknown tool execution resolution '{other}'"),
    }
}

fn tool_execution_ledger_record_from_row(row: SqliteRow) -> Result<ToolExecutionLedgerRecord> {
    let record = ToolExecutionLedgerRecord {
        call_id: ToolCallId::new(row.try_get::<String, _>("call_id")?)?,
        tool_id: ToolId::new(row.try_get::<String, _>("tool_id")?)?,
        agent_id: row.try_get("agent_id")?,
        session_id: row
            .try_get::<Option<String>, _>("session_id")?
            .map(SessionId::new)
            .transpose()?,
        status: tool_ledger_status_from_db(&row.try_get::<String, _>("status")?)?,
        first_seen_at_ms: u64::try_from(row.try_get::<i64, _>("first_seen_at_ms")?)
            .context("SQLite tool ledger first_seen_at_ms is negative")?,
        updated_at_ms: u64::try_from(row.try_get::<i64, _>("updated_at_ms")?)
            .context("SQLite tool ledger updated_at_ms is negative")?,
        duration_ms: row
            .try_get::<Option<i64>, _>("duration_ms")?
            .map(|value| u64::try_from(value).context("SQLite tool ledger duration_ms is negative"))
            .transpose()?,
        failure_code: row
            .try_get::<Option<String>, _>("failure_code")?
            .map(|value| tool_error_code_from_db(&value))
            .transpose()?,
        execution_started: row.try_get::<i64, _>("execution_started")? == 1,
        resolution: row
            .try_get::<Option<String>, _>("resolution")?
            .map(|value| tool_resolution_from_db(&value))
            .transpose()?,
    };
    record.validate()?;
    Ok(record)
}

fn finish_reason_to_db(reason: astra_core::FinishReason) -> &'static str {
    match reason {
        astra_core::FinishReason::Stop => "stop",
        astra_core::FinishReason::Length => "length",
        astra_core::FinishReason::ContentFilter => "content_filter",
        astra_core::FinishReason::Other => "other",
    }
}

fn finish_reason_from_db(reason: &str) -> Result<astra_core::FinishReason> {
    match reason {
        "stop" => Ok(astra_core::FinishReason::Stop),
        "length" => Ok(astra_core::FinishReason::Length),
        "content_filter" => Ok(astra_core::FinishReason::ContentFilter),
        "other" => Ok(astra_core::FinishReason::Other),
        other => bail!("SQLite returned unknown tool checkpoint finish reason '{other}'"),
    }
}

fn tool_batch_checkpoint_from_row(row: SqliteRow) -> Result<ToolBatchCheckpoint> {
    let checkpoint = ToolBatchCheckpoint {
        turn_id: TurnId::new(row.try_get::<String, _>("turn_id")?)?,
        agent_id: row.try_get("agent_id")?,
        session_id: row
            .try_get::<Option<String>, _>("session_id")?
            .map(SessionId::new)
            .transpose()?,
        round_index: u32::try_from(row.try_get::<i64, _>("round_index")?)
            .context("SQLite tool checkpoint round index is invalid")?,
        assistant_content: row.try_get("assistant_content")?,
        finish_reason: finish_reason_from_db(&row.try_get::<String, _>("finish_reason")?)?,
        usage: row
            .try_get::<Option<String>, _>("usage_json")?
            .map(|json| serde_json::from_str(&json))
            .transpose()
            .context("SQLite tool checkpoint usage JSON is invalid")?,
        calls: serde_json::from_str::<Vec<ToolCheckpointCall>>(
            &row.try_get::<String, _>("calls_json")?,
        )
        .context("SQLite tool checkpoint calls JSON is invalid")?,
        fencing_token: row
            .try_get::<Option<i64>, _>("fencing_token")?
            .map(|value| u64::try_from(value).context("SQLite tool batch fencing token is invalid"))
            .transpose()?,
        created_at_ms: u64::try_from(row.try_get::<i64, _>("created_at_ms")?)
            .context("SQLite tool checkpoint timestamp is negative")?,
    };
    checkpoint.validate()?;
    Ok(checkpoint)
}

fn tool_result_checkpoint_from_row(row: SqliteRow) -> Result<ToolResultCheckpoint> {
    Ok(ToolResultCheckpoint {
        turn_id: TurnId::new(row.try_get::<String, _>("turn_id")?)?,
        round_index: u32::try_from(row.try_get::<i64, _>("round_index")?)
            .context("SQLite tool result round index is invalid")?,
        ordinal: u32::try_from(row.try_get::<i64, _>("ordinal")?)
            .context("SQLite tool result ordinal is invalid")?,
        execution_call_id: ToolCallId::new(row.try_get::<String, _>("execution_call_id")?)?,
        result: astra_core::ModelToolResult {
            tool_call_id: row.try_get("tool_call_id")?,
            name: row.try_get("tool_name")?,
            content: row.try_get("result_content")?,
        },
        fencing_token: row
            .try_get::<Option<i64>, _>("fencing_token")?
            .map(|value| {
                u64::try_from(value).context("SQLite tool result fencing token is invalid")
            })
            .transpose()?,
        checkpointed_at_ms: u64::try_from(row.try_get::<i64, _>("checkpointed_at_ms")?)
            .context("SQLite tool result checkpoint timestamp is negative")?,
    })
}

const TOOL_EXECUTION_LEDGER_COLUMNS: &str = "
    call_id, tool_id, agent_id, session_id, status, first_seen_at_ms, updated_at_ms,
    duration_ms, failure_code, execution_started, resolution
";

impl SqliteSessionStore {
    async fn read_tool_batch_checkpoints(
        &self,
        turn_id: &TurnId,
    ) -> Result<Vec<ToolBatchCheckpointState>> {
        let rows = sqlx::query(
            "SELECT turn_id, round_index, agent_id, session_id, assistant_content,
                    finish_reason, usage_json, calls_json, fencing_token, created_at_ms
             FROM tool_execution_batches WHERE turn_id = ?1 ORDER BY round_index ASC",
        )
        .bind(turn_id.as_str())
        .fetch_all(&self.pool)
        .await
        .context("failed to list durable tool batch checkpoints")?;

        let mut checkpoints = Vec::with_capacity(rows.len());
        for row in rows {
            let batch = tool_batch_checkpoint_from_row(row)?;
            let result_rows = sqlx::query(
                "SELECT execution_call_id, turn_id, round_index, ordinal,
                        tool_call_id, tool_name, result_content, fencing_token, checkpointed_at_ms
                 FROM tool_execution_results
                 WHERE turn_id = ?1 AND round_index = ?2
                 ORDER BY ordinal ASC",
            )
            .bind(batch.turn_id.as_str())
            .bind(i64::from(batch.round_index))
            .fetch_all(&self.pool)
            .await
            .context("failed to list durable tool result checkpoints")?;
            let results = result_rows
                .into_iter()
                .map(tool_result_checkpoint_from_row)
                .collect::<Result<Vec<_>>>()?;
            let checkpoint = ToolBatchCheckpointState { batch, results };
            checkpoint.validate()?;
            checkpoints.push(checkpoint);
        }
        Ok(checkpoints)
    }

    async fn insert_tool_result_checkpoint(
        transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        checkpoint: &ToolResultCheckpoint,
    ) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO tool_execution_results (
                execution_call_id, turn_id, round_index, ordinal, tool_call_id,
                tool_name, result_content, fencing_token, checkpointed_at_ms
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
            "#,
        )
        .bind(checkpoint.execution_call_id.as_str())
        .bind(checkpoint.turn_id.as_str())
        .bind(i64::from(checkpoint.round_index))
        .bind(i64::from(checkpoint.ordinal))
        .bind(&checkpoint.result.tool_call_id)
        .bind(&checkpoint.result.name)
        .bind(&checkpoint.result.content)
        .bind(checkpoint.fencing_token.map(i64::try_from).transpose()?)
        .bind(sqlite_integer(
            checkpoint.checkpointed_at_ms,
            "tool checkpoint timestamp",
        )?)
        .execute(&mut **transaction)
        .await
        .context("failed to insert durable tool result checkpoint")?;
        Ok(())
    }

    async fn read_tool_execution(
        &self,
        call_id: &ToolCallId,
    ) -> Result<Option<ToolExecutionLedgerRecord>> {
        let row = sqlx::query(&format!(
            "SELECT {TOOL_EXECUTION_LEDGER_COLUMNS}
             FROM tool_execution_ledger WHERE call_id = ?1"
        ))
        .bind(call_id.as_str())
        .fetch_optional(&self.pool)
        .await
        .context("failed to read tool execution ledger record")?;
        row.map(tool_execution_ledger_record_from_row).transpose()
    }

    async fn insert_tool_execution_event(
        &self,
        event: &ToolAuditEvent,
        status: ToolExecutionLedgerStatus,
    ) -> Result<()> {
        event.validate_fence()?;
        let first_seen_at_ms = sqlite_integer(event.occurred_at_ms, "tool event timestamp")?;
        let duration_ms = event
            .duration_ms
            .map(|value| sqlite_integer(value, "tool execution duration"))
            .transpose()?;
        let failure_code = event.failure_code.map(tool_error_code_to_db);
        let resolution: Option<&str> = None;

        let mut transaction = self.pool.begin().await?;
        verify_tool_event_fence_in_transaction(&mut transaction, event).await?;
        sqlx::query(
            r#"
            INSERT INTO tool_execution_ledger (
                call_id, tool_id, agent_id, session_id, status, first_seen_at_ms,
                updated_at_ms, duration_ms, failure_code, execution_started, resolution
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6, ?7, ?8, ?9, ?10)
            "#,
        )
        .bind(event.call_id.as_str())
        .bind(event.tool_id.as_str())
        .bind(&event.agent_id)
        .bind(event.session_id.as_ref().map(SessionId::as_str))
        .bind(tool_ledger_status_to_db(status))
        .bind(first_seen_at_ms)
        .bind(duration_ms)
        .bind(failure_code)
        .bind(i64::from(event.execution_started))
        .bind(resolution)
        .execute(&mut *transaction)
        .await
        .context("tool call ID is already present in the durable execution ledger")?;
        transaction
            .commit()
            .await
            .context("failed to commit durable tool execution start")?;
        Ok(())
    }

    async fn update_started_tool_execution(
        &self,
        event: &ToolAuditEvent,
        status: ToolExecutionLedgerStatus,
    ) -> Result<()> {
        event.validate_fence()?;
        let updated_at_ms = sqlite_integer(event.occurred_at_ms, "tool event timestamp")?;
        let duration_ms = event
            .duration_ms
            .map(|value| sqlite_integer(value, "tool execution duration"))
            .transpose()?;
        let failure_code = event.failure_code.map(tool_error_code_to_db);

        let mut transaction = self.pool.begin().await?;
        verify_tool_event_fence_in_transaction(&mut transaction, event).await?;
        let result = sqlx::query(
            r#"
            UPDATE tool_execution_ledger
            SET status = ?5, updated_at_ms = ?6, duration_ms = ?7, failure_code = ?8
            WHERE call_id = ?1
              AND tool_id = ?2
              AND agent_id = ?3
              AND session_id IS ?4
              AND status = 'started'
            "#,
        )
        .bind(event.call_id.as_str())
        .bind(event.tool_id.as_str())
        .bind(&event.agent_id)
        .bind(event.session_id.as_ref().map(SessionId::as_str))
        .bind(tool_ledger_status_to_db(status))
        .bind(updated_at_ms)
        .bind(duration_ms)
        .bind(failure_code)
        .execute(&mut *transaction)
        .await
        .context("failed to finalize durable tool execution")?;

        if result.rows_affected() == 1 {
            transaction
                .commit()
                .await
                .context("failed to commit durable tool execution transition")?;
            return Ok(());
        }

        // Exact retries are accepted only while the same worker fence remains current.
        let existing = sqlx::query(&format!(
            "SELECT {TOOL_EXECUTION_LEDGER_COLUMNS}
             FROM tool_execution_ledger WHERE call_id = ?1"
        ))
        .bind(event.call_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to verify existing durable tool execution")?
        .map(tool_execution_ledger_record_from_row)
        .transpose()?;
        if let Some(record) = existing {
            if record.tool_id == event.tool_id
                && record.agent_id == event.agent_id
                && record.session_id == event.session_id
                && record.status == status
                && record.updated_at_ms == event.occurred_at_ms
                && record.duration_ms == event.duration_ms
                && record.failure_code == event.failure_code
                && record.execution_started == event.execution_started
                && record.resolution.is_none()
            {
                transaction.commit().await?;
                return Ok(());
            }
        }
        bail!("tool execution has no matching Started record or has a different terminal state")
    }
}

impl SqliteSessionStore {
    async fn claim_turn_lease_impl(
        &self,
        turn_id: TurnId,
        owner_id: String,
        now_ms: i64,
        ttl_ms: i64,
    ) -> Result<ConversationTurnLease> {
        if owner_id.trim().is_empty()
            || owner_id.len() > 128
            || owner_id.chars().any(char::is_control)
        {
            bail!("conversation lease owner_id is invalid");
        }
        if now_ms < 0 || ttl_ms <= 0 || ttl_ms > 86_400_000 {
            bail!("conversation lease timestamp or TTL is invalid");
        }
        let expires_at_ms = now_ms
            .checked_add(ttl_ms)
            .context("conversation lease expiry overflow")?;
        let mut transaction = self.pool.begin().await?;
        reserve_turn_writer(&mut transaction, turn_id.as_str()).await?;
        let turn_status: Option<String> =
            sqlx::query_scalar("SELECT status FROM conversation_turns WHERE turn_id = ?1")
                .bind(turn_id.as_str())
                .fetch_optional(&mut *transaction)
                .await
                .context("failed to read turn before claiming lease")?;
        match turn_status.as_deref() {
            None => bail!("conversation turn '{turn_id}' does not exist"),
            Some("pending") => {}
            Some(_) => bail!("only pending conversation turns can be leased"),
        }

        let existing = sqlx::query(
            "SELECT turn_id, owner_id, fencing_token, acquired_at_ms, expires_at_ms
             FROM conversation_turn_leases WHERE turn_id = ?1",
        )
        .bind(turn_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to read existing conversation turn lease")?;

        let lease = if let Some(row) = existing {
            let current = turn_lease_from_row(row)?;
            if current.expires_at_ms > now_ms && current.owner_id != owner_id {
                bail!("conversation turn is leased by another active worker");
            }
            if current.expires_at_ms > now_ms {
                ConversationTurnLease {
                    turn_id: turn_id.clone(),
                    owner_id,
                    fencing_token: current.fencing_token,
                    acquired_at_ms: current.acquired_at_ms,
                    expires_at_ms,
                }
            } else {
                ConversationTurnLease {
                    turn_id: turn_id.clone(),
                    owner_id,
                    fencing_token: current
                        .fencing_token
                        .checked_add(1)
                        .context("conversation lease fencing token overflow")?,
                    acquired_at_ms: now_ms,
                    expires_at_ms,
                }
            }
        } else {
            ConversationTurnLease {
                turn_id: turn_id.clone(),
                owner_id,
                fencing_token: 1,
                acquired_at_ms: now_ms,
                expires_at_ms,
            }
        };
        lease.validate()?;

        sqlx::query(
            r#"
            INSERT INTO conversation_turn_leases (
                turn_id, owner_id, fencing_token, acquired_at_ms, expires_at_ms, updated_at_ms
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
            ON CONFLICT(turn_id) DO UPDATE SET
                owner_id = excluded.owner_id,
                fencing_token = excluded.fencing_token,
                acquired_at_ms = excluded.acquired_at_ms,
                expires_at_ms = excluded.expires_at_ms,
                updated_at_ms = excluded.updated_at_ms
            "#,
        )
        .bind(turn_id.as_str())
        .bind(&lease.owner_id)
        .bind(
            i64::try_from(lease.fencing_token)
                .context("lease fencing token exceeds SQLite integer range")?,
        )
        .bind(lease.acquired_at_ms)
        .bind(lease.expires_at_ms)
        .bind(now_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to persist conversation turn lease")?;

        transaction
            .commit()
            .await
            .context("failed to commit conversation turn lease")?;
        Ok(lease)
    }

    async fn get_turn_lease_impl(&self, turn_id: TurnId) -> Result<Option<ConversationTurnLease>> {
        let row = sqlx::query(
            "SELECT turn_id, owner_id, fencing_token, acquired_at_ms, expires_at_ms
             FROM conversation_turn_leases WHERE turn_id = ?1",
        )
        .bind(turn_id.as_str())
        .fetch_optional(&self.pool)
        .await
        .context("failed to read conversation turn lease")?;
        row.map(turn_lease_from_row).transpose()
    }

    async fn release_turn_lease_impl(
        &self,
        lease: ConversationTurnLease,
        released_at_ms: i64,
    ) -> Result<bool> {
        lease.validate()?;
        if released_at_ms < lease.acquired_at_ms {
            bail!("conversation lease release timestamp is invalid");
        }
        let release_at_ms = released_at_ms.max(
            lease
                .acquired_at_ms
                .checked_add(1)
                .context("conversation lease acquisition timestamp cannot be released")?,
        );
        let result = sqlx::query(
            r#"
            UPDATE conversation_turn_leases
            SET expires_at_ms = CASE
                    WHEN expires_at_ms > ?1 THEN ?1
                    ELSE expires_at_ms
                END,
                updated_at_ms = CASE
                    WHEN updated_at_ms < ?1 THEN ?1
                    ELSE updated_at_ms
                END
            WHERE turn_id = ?2 AND owner_id = ?3 AND fencing_token = ?4
            "#,
        )
        .bind(release_at_ms)
        .bind(lease.turn_id.as_str())
        .bind(&lease.owner_id)
        .bind(i64::try_from(lease.fencing_token)?)
        .execute(&self.pool)
        .await
        .context("failed to release conversation turn lease")?;
        Ok(result.rows_affected() == 1)
    }

    async fn list_recoverable_pending_turns_impl(
        &self,
        query: PendingTurnQuery,
        now_ms: i64,
    ) -> Result<Vec<ConversationTurn>> {
        query.validate()?;
        if now_ms < 0 {
            bail!("recovery query timestamp must not be negative");
        }
        let after_turn_id = query.after_turn_id.as_ref().map(TurnId::as_str);
        let rows = sqlx::query(&format!(
            r#"
            SELECT {TURN_COLUMNS_QUALIFIED}
            FROM conversation_turns AS turn
            LEFT JOIN conversation_turn_leases AS lease ON lease.turn_id = turn.turn_id
            WHERE turn.status = 'pending'
              AND (lease.turn_id IS NULL OR lease.expires_at_ms <= ?1)
              AND (?2 IS NULL OR turn.agent_id = ?2)
              AND (
                  ?3 IS NULL
                  OR turn.created_at_ms > ?3
                  OR (turn.created_at_ms = ?3 AND turn.turn_id > ?4)
              )
            ORDER BY turn.created_at_ms ASC, turn.turn_id ASC
            LIMIT ?5
            "#
        ))
        .bind(now_ms)
        .bind(query.agent_id.as_deref())
        .bind(query.after_created_at_ms)
        .bind(after_turn_id)
        .bind(i64::from(query.limit))
        .fetch_all(&self.pool)
        .await
        .context("failed to list recoverable pending conversation turns")?;
        rows.into_iter().map(turn_from_row).collect()
    }

    async fn complete_turn_with_lease_impl(
        &self,
        request: CompleteTurnRequest,
        lease: ConversationTurnLease,
    ) -> Result<ConversationTurn> {
        request.validate()?;
        let mut transaction = self.pool.begin().await?;
        reserve_turn_writer(&mut transaction, request.turn_id.as_str()).await?;
        verify_turn_lease_in_transaction(&mut transaction, &lease, request.completed_at_ms).await?;
        let turn_row = sqlx::query(&format!(
            "SELECT {TURN_COLUMNS} FROM conversation_turns WHERE turn_id = ?1"
        ))
        .bind(request.turn_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to read turn before completion")?;
        let turn = turn_row
            .map(turn_from_row)
            .transpose()?
            .with_context(|| format!("turn '{}' does not exist", request.turn_id))?;

        if turn.status == TurnStatus::Completed {
            if turn.assistant_message_id.as_ref() == Some(&request.assistant_message.id)
                && turn.updated_at_ms == request.completed_at_ms
            {
                let row = sqlx::query(
                    "SELECT id, session_id, sequence, role, content, created_at_ms, execution_json
                     FROM conversation_messages WHERE id = ?1",
                )
                .bind(request.assistant_message.id.as_str())
                .fetch_optional(&mut *transaction)
                .await?;
                let saved = row
                    .map(message_from_row)
                    .transpose()?
                    .context("completed turn assistant message is missing")?;
                if same_persisted_message(&saved, &request.assistant_message) {
                    transaction.commit().await?;
                    return Ok(turn);
                }
            }
            bail!(
                "turn '{}' is already completed with a different result",
                request.turn_id
            );
        }
        if turn.status != TurnStatus::Pending {
            bail!("turn '{}' is not pending", request.turn_id);
        }
        if request.assistant_message.session_id != turn.session_id {
            bail!("assistant message session_id does not match turn session_id");
        }
        if request.completed_at_ms < turn.created_at_ms
            || request.assistant_message.created_at_ms < turn.created_at_ms
            || request.assistant_message.created_at_ms > request.completed_at_ms
        {
            bail!("assistant message and completion timestamps must follow turn creation");
        }

        let session_update = sqlx::query(
            r#"
            UPDATE sessions
            SET updated_at_ms = CASE
                    WHEN updated_at_ms < ?1 THEN ?1
                    ELSE updated_at_ms
                END,
                version = version + 1
            WHERE id = ?2 AND status = 'active' AND version < ?3
            "#,
        )
        .bind(request.assistant_message.created_at_ms)
        .bind(turn.session_id.as_str())
        .bind(MAX_SQLITE_INTEGER)
        .execute(&mut *transaction)
        .await
        .context("failed to reserve session for turn completion")?;
        if session_update.rows_affected() == 0 {
            let status: Option<String> =
                sqlx::query_scalar("SELECT status FROM sessions WHERE id = ?1")
                    .bind(turn.session_id.as_str())
                    .fetch_optional(&mut *transaction)
                    .await?;
            match status.as_deref() {
                None => bail!("session '{}' does not exist", turn.session_id),
                Some("archived") => bail!("session '{}' is archived", turn.session_id),
                _ => bail!(
                    "session '{}' version cannot be incremented",
                    turn.session_id
                ),
            }
        }

        let last_sequence: Option<i64> = sqlx::query_scalar(
            "SELECT MAX(sequence) FROM conversation_messages WHERE session_id = ?1",
        )
        .bind(turn.session_id.as_str())
        .fetch_one(&mut *transaction)
        .await?;
        let sequence = match last_sequence {
            Some(previous) => previous
                .checked_add(1)
                .context("conversation message sequence overflow")?,
            None => 1,
        };

        let execution_json = request
            .assistant_message
            .execution
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .context("failed to encode assistant execution metadata")?;
        sqlx::query(
            r#"
            INSERT INTO conversation_messages (
                id, session_id, sequence, role, content, created_at_ms, execution_json
            ) VALUES (?1, ?2, ?3, 'assistant', ?4, ?5, ?6)
            "#,
        )
        .bind(request.assistant_message.id.as_str())
        .bind(turn.session_id.as_str())
        .bind(sequence)
        .bind(&request.assistant_message.content)
        .bind(request.assistant_message.created_at_ms)
        .bind(execution_json)
        .execute(&mut *transaction)
        .await
        .with_context(|| format!("failed to persist assistant message for turn '{}'", turn.id))?;

        let update = sqlx::query(
            r#"
            UPDATE conversation_turns
            SET assistant_message_id = ?1,
                status = 'completed',
                updated_at_ms = ?2,
                version = version + 1
            WHERE turn_id = ?3 AND status = 'pending' AND version < ?4
            "#,
        )
        .bind(request.assistant_message.id.as_str())
        .bind(request.completed_at_ms)
        .bind(turn.id.as_str())
        .bind(MAX_SQLITE_INTEGER)
        .execute(&mut *transaction)
        .await
        .context("failed to mark conversation turn completed")?;
        if update.rows_affected() != 1 {
            bail!("turn '{}' could not transition to completed", turn.id);
        }

        let row = sqlx::query(&format!(
            "SELECT {TURN_COLUMNS} FROM conversation_turns WHERE turn_id = ?1"
        ))
        .bind(turn.id.as_str())
        .fetch_one(&mut *transaction)
        .await?;
        let completed = turn_from_row(row)?;
        transaction
            .commit()
            .await
            .context("failed to commit completed conversation turn")?;
        Ok(completed)
    }

    async fn fail_turn_with_lease_impl(
        &self,
        request: FailTurnRequest,
        lease: ConversationTurnLease,
    ) -> Result<ConversationTurn> {
        request.validate()?;
        let mut transaction = self.pool.begin().await?;
        reserve_turn_writer(&mut transaction, request.turn_id.as_str()).await?;
        verify_turn_lease_in_transaction(&mut transaction, &lease, request.failed_at_ms).await?;
        let row = sqlx::query(&format!(
            "SELECT {TURN_COLUMNS} FROM conversation_turns WHERE turn_id = ?1"
        ))
        .bind(request.turn_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to read turn before failure transition")?;
        let turn = row
            .map(turn_from_row)
            .transpose()?
            .with_context(|| format!("turn '{}' does not exist", request.turn_id))?;

        if turn.status == TurnStatus::Failed
            && turn.failure_code.as_ref() == Some(&request.failure_code)
            && turn.updated_at_ms == request.failed_at_ms
        {
            transaction.commit().await?;
            return Ok(turn);
        }
        if turn.status != TurnStatus::Pending {
            bail!("turn '{}' is not pending", request.turn_id);
        }
        if request.failed_at_ms < turn.created_at_ms {
            bail!("failed_at_ms must not precede turn creation");
        }

        let session_update = sqlx::query(
            r#"
            UPDATE sessions
            SET updated_at_ms = CASE
                    WHEN updated_at_ms < ?1 THEN ?1
                    ELSE updated_at_ms
                END,
                version = version + 1
            WHERE id = ?2 AND status = 'active' AND version < ?3
            "#,
        )
        .bind(request.failed_at_ms)
        .bind(turn.session_id.as_str())
        .bind(MAX_SQLITE_INTEGER)
        .execute(&mut *transaction)
        .await
        .context("failed to reserve session for turn failure")?;
        if session_update.rows_affected() == 0 {
            bail!(
                "session '{}' is not writable for turn failure",
                turn.session_id
            );
        }

        let update = sqlx::query(
            r#"
            UPDATE conversation_turns
            SET status = 'failed',
                failure_code = ?1,
                updated_at_ms = ?2,
                version = version + 1
            WHERE turn_id = ?3 AND status = 'pending' AND version < ?4
            "#,
        )
        .bind(request.failure_code.as_str())
        .bind(request.failed_at_ms)
        .bind(turn.id.as_str())
        .bind(MAX_SQLITE_INTEGER)
        .execute(&mut *transaction)
        .await
        .context("failed to mark conversation turn failed")?;
        if update.rows_affected() != 1 {
            bail!("turn '{}' could not transition to failed", turn.id);
        }

        let row = sqlx::query(&format!(
            "SELECT {TURN_COLUMNS} FROM conversation_turns WHERE turn_id = ?1"
        ))
        .bind(turn.id.as_str())
        .fetch_one(&mut *transaction)
        .await?;
        let failed = turn_from_row(row)?;
        transaction
            .commit()
            .await
            .context("failed to commit failed conversation turn")?;
        Ok(failed)
    }
}

#[async_trait::async_trait]
impl ToolAuditSink for SqliteSessionStore {
    async fn lookup_execution(
        &self,
        call_id: ToolCallId,
    ) -> Result<Option<ToolExecutionLedgerRecord>> {
        self.read_tool_execution(&call_id).await
    }

    async fn save_tool_batch_checkpoint(&self, batch: ToolBatchCheckpoint) -> Result<()> {
        batch.validate()?;
        let calls_json = serde_json::to_string(&batch.calls)
            .context("failed to encode tool checkpoint calls")?;
        let usage_json = batch
            .usage
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .context("failed to encode tool checkpoint usage")?;
        let mut transaction = self.pool.begin().await?;
        reserve_turn_writer(&mut transaction, batch.turn_id.as_str()).await?;
        if let Some(fencing_token) = batch.fencing_token {
            verify_turn_fencing_token_in_transaction(
                &mut transaction,
                &batch.turn_id,
                fencing_token,
                sqlite_integer(batch.created_at_ms, "tool batch checkpoint timestamp")?,
            )
            .await?;
            verify_turn_tool_owner_in_transaction(
                &mut transaction,
                &batch.turn_id,
                &batch.agent_id,
                batch.session_id.as_ref().map(SessionId::as_str),
            )
            .await?;
        }
        sqlx::query(
            r#"
            INSERT INTO tool_execution_batches (
                turn_id, round_index, agent_id, session_id, assistant_content,
                finish_reason, usage_json, calls_json, fencing_token, created_at_ms
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
            ON CONFLICT(turn_id, round_index) DO NOTHING
            "#,
        )
        .bind(batch.turn_id.as_str())
        .bind(i64::from(batch.round_index))
        .bind(&batch.agent_id)
        .bind(batch.session_id.as_ref().map(SessionId::as_str))
        .bind(&batch.assistant_content)
        .bind(finish_reason_to_db(batch.finish_reason))
        .bind(usage_json)
        .bind(calls_json)
        .bind(batch.fencing_token.map(i64::try_from).transpose()?)
        .bind(sqlite_integer(
            batch.created_at_ms,
            "tool batch checkpoint timestamp",
        )?)
        .execute(&mut *transaction)
        .await
        .context("failed to save durable tool batch checkpoint")?;

        let existing = sqlx::query(
            "SELECT turn_id, round_index, agent_id, session_id, assistant_content,
                    finish_reason, usage_json, calls_json, fencing_token, created_at_ms
             FROM tool_execution_batches WHERE turn_id = ?1 AND round_index = ?2",
        )
        .bind(batch.turn_id.as_str())
        .bind(i64::from(batch.round_index))
        .fetch_one(&mut *transaction)
        .await
        .context("failed to verify durable tool batch checkpoint")?;
        let existing = tool_batch_checkpoint_from_row(existing)?;
        if existing != batch {
            bail!("tool checkpoint batch already exists with different content");
        }
        transaction.commit().await?;
        Ok(())
    }

    async fn list_tool_batch_checkpoints(
        &self,
        turn_id: TurnId,
    ) -> Result<Vec<ToolBatchCheckpointState>> {
        self.read_tool_batch_checkpoints(&turn_id).await
    }

    async fn record_completed_with_checkpoint(
        &self,
        event: ToolAuditEvent,
        checkpoint: ToolResultCheckpoint,
    ) -> Result<()> {
        if event.kind != ToolAuditEventKind::Completed
            || !event.execution_started
            || event.duration_ms.is_none()
            || event.failure_code.is_some()
        {
            bail!("atomic result checkpoint requires a valid Completed event");
        }
        event.validate_fence()?;
        match (
            &event.turn_id,
            event.fencing_token,
            checkpoint.fencing_token,
        ) {
            (None, None, None) => {}
            (Some(event_turn_id), Some(event_token), Some(checkpoint_token))
                if event_turn_id == &checkpoint.turn_id && event_token == checkpoint_token => {}
            _ => bail!("Completed event fence does not match its tool result checkpoint"),
        }
        let updated_at_ms = sqlite_integer(event.occurred_at_ms, "tool event timestamp")?;
        let duration_ms = sqlite_integer(
            event
                .duration_ms
                .context("Completed event is missing duration")?,
            "tool execution duration",
        )?;
        let mut transaction = self.pool.begin().await?;
        reserve_turn_writer(&mut transaction, checkpoint.turn_id.as_str()).await?;
        if event.turn_id.is_some() {
            verify_tool_event_fence_in_transaction(&mut transaction, &event).await?;
        } else if let Some(fencing_token) = checkpoint.fencing_token {
            verify_turn_fencing_token_in_transaction(
                &mut transaction,
                &checkpoint.turn_id,
                fencing_token,
                sqlite_integer(
                    checkpoint.checkpointed_at_ms,
                    "tool result checkpoint timestamp",
                )?,
            )
            .await?;
        }

        let batch_row = sqlx::query(
            "SELECT turn_id, round_index, agent_id, session_id, assistant_content,
                    finish_reason, usage_json, calls_json, fencing_token, created_at_ms
             FROM tool_execution_batches WHERE turn_id = ?1 AND round_index = ?2",
        )
        .bind(checkpoint.turn_id.as_str())
        .bind(i64::from(checkpoint.round_index))
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to locate batch for tool result checkpoint")?
        .context("tool result checkpoint batch does not exist")?;
        let batch = tool_batch_checkpoint_from_row(batch_row)?;
        checkpoint.validate_against(&batch)?;
        let call = batch
            .calls
            .iter()
            .find(|call| call.ordinal == checkpoint.ordinal)
            .context("tool result checkpoint references an unknown call")?;
        if event.call_id != checkpoint.execution_call_id
            || event.tool_id != call.tool_id
            || event.agent_id != batch.agent_id
            || event.session_id != batch.session_id
        {
            bail!("Completed event identity does not match the tool checkpoint batch");
        }

        let updated = sqlx::query(
            r#"
            UPDATE tool_execution_ledger
            SET status = 'completed', updated_at_ms = ?5, duration_ms = ?6,
                failure_code = NULL
            WHERE call_id = ?1 AND tool_id = ?2 AND agent_id = ?3
              AND session_id IS ?4 AND status = 'started'
            "#,
        )
        .bind(event.call_id.as_str())
        .bind(event.tool_id.as_str())
        .bind(&event.agent_id)
        .bind(event.session_id.as_ref().map(SessionId::as_str))
        .bind(updated_at_ms)
        .bind(duration_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to complete tool ledger with result checkpoint")?;

        if updated.rows_affected() == 0 {
            let existing = sqlx::query(
                "SELECT execution_call_id, turn_id, round_index, ordinal,
                        tool_call_id, tool_name, result_content, fencing_token, checkpointed_at_ms
                 FROM tool_execution_results WHERE execution_call_id = ?1",
            )
            .bind(checkpoint.execution_call_id.as_str())
            .fetch_optional(&mut *transaction)
            .await
            .context("failed to verify existing tool result checkpoint")?;
            if let Some(existing) = existing {
                let existing = tool_result_checkpoint_from_row(existing)?;
                let ledger = sqlx::query(
                    "SELECT status, tool_id, agent_id, session_id, updated_at_ms, duration_ms
                     FROM tool_execution_ledger WHERE call_id = ?1",
                )
                .bind(event.call_id.as_str())
                .fetch_optional(&mut *transaction)
                .await
                .context("failed to verify completed tool ledger")?
                .context("completed tool ledger record does not exist")?;
                let status: String = ledger.try_get("status")?;
                let tool_id: String = ledger.try_get("tool_id")?;
                let agent_id: String = ledger.try_get("agent_id")?;
                let session_id: Option<String> = ledger.try_get("session_id")?;
                let time: i64 = ledger.try_get("updated_at_ms")?;
                let duration: Option<i64> = ledger.try_get("duration_ms")?;
                if existing == checkpoint
                    && status == "completed"
                    && tool_id == event.tool_id.as_str()
                    && agent_id == event.agent_id
                    && session_id.as_deref() == event.session_id.as_ref().map(SessionId::as_str)
                    && time == updated_at_ms
                    && duration == Some(duration_ms)
                {
                    transaction.commit().await?;
                    return Ok(());
                }
            }
            bail!("tool execution has no matching Started record or a conflicting checkpoint");
        }

        Self::insert_tool_result_checkpoint(&mut transaction, &checkpoint).await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn record(&self, event: ToolAuditEvent) -> Result<()> {
        ToolId::new(event.tool_id.as_str())?;
        ToolCallId::new(event.call_id.as_str())?;
        if event.agent_id.trim().is_empty()
            || event.agent_id.len() > 128
            || !event.agent_id.is_ascii()
        {
            bail!("tool audit event contains an invalid agent identifier");
        }
        if let Some(session_id) = &event.session_id {
            SessionId::new(session_id.as_str())?;
        }
        event.validate_fence()?;
        sqlite_integer(event.occurred_at_ms, "tool event timestamp")?;

        match event.kind {
            ToolAuditEventKind::Started => {
                if !event.execution_started {
                    bail!("Started audit event must cross the execution boundary");
                }
                self.insert_tool_execution_event(&event, ToolExecutionLedgerStatus::Started)
                    .await
            }
            ToolAuditEventKind::Completed => {
                if !event.execution_started
                    || event.duration_ms.is_none()
                    || event.failure_code.is_some()
                {
                    bail!("Completed audit event has invalid lifecycle fields");
                }
                self.update_started_tool_execution(&event, ToolExecutionLedgerStatus::Completed)
                    .await
            }
            ToolAuditEventKind::Failed => {
                if event.failure_code.is_none() {
                    bail!("Failed audit event requires a safe failure code");
                }
                if event.execution_started {
                    self.update_started_tool_execution(&event, ToolExecutionLedgerStatus::Failed)
                        .await
                } else {
                    self.insert_tool_execution_event(&event, ToolExecutionLedgerStatus::Failed)
                        .await
                }
            }
            ToolAuditEventKind::Denied => {
                if event.execution_started || event.failure_code.is_none() {
                    bail!("Denied audit event has invalid lifecycle fields");
                }
                self.insert_tool_execution_event(&event, ToolExecutionLedgerStatus::Denied)
                    .await
            }
            ToolAuditEventKind::Interrupted => {
                if !event.execution_started || event.failure_code.is_some() {
                    bail!("Interrupted audit event has invalid lifecycle fields");
                }
                self.update_started_tool_execution(&event, ToolExecutionLedgerStatus::Unknown)
                    .await
            }
        }
    }
}

#[async_trait::async_trait]
impl ToolExecutionLedger for SqliteSessionStore {
    async fn get_execution(
        &self,
        call_id: ToolCallId,
    ) -> Result<Option<ToolExecutionLedgerRecord>> {
        self.read_tool_execution(&call_id).await
    }

    async fn list_unresolved_executions(
        &self,
        limit: u32,
    ) -> Result<Vec<ToolExecutionLedgerRecord>> {
        if !(1..=MAX_PAGE_SIZE).contains(&limit) {
            bail!("unresolved tool execution limit must be between 1 and {MAX_PAGE_SIZE}");
        }
        let rows = sqlx::query(&format!(
            r#"
            SELECT {TOOL_EXECUTION_LEDGER_COLUMNS}
            FROM tool_execution_ledger
            WHERE status IN ('started', 'unknown')
            ORDER BY first_seen_at_ms ASC, call_id ASC
            LIMIT ?1
            "#
        ))
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await
        .context("failed to list unresolved tool executions")?;
        rows.into_iter()
            .map(tool_execution_ledger_record_from_row)
            .collect()
    }

    async fn mark_interrupted(
        &self,
        call_id: ToolCallId,
        interrupted_at_ms: u64,
    ) -> Result<ToolExecutionLedgerRecord> {
        let interrupted_at_ms = sqlite_integer(interrupted_at_ms, "interrupted_at_ms")?;
        let result = sqlx::query(
            r#"
            UPDATE tool_execution_ledger
            SET status = 'unknown', updated_at_ms = ?2
            WHERE call_id = ?1 AND status = 'started' AND ?2 >= first_seen_at_ms
            "#,
        )
        .bind(call_id.as_str())
        .bind(interrupted_at_ms)
        .execute(&self.pool)
        .await
        .context("failed to mark interrupted tool execution")?;

        let record = self
            .read_tool_execution(&call_id)
            .await?
            .with_context(|| format!("tool execution '{}' does not exist", call_id))?;
        if result.rows_affected() == 0 && record.status != ToolExecutionLedgerStatus::Unknown {
            bail!("only Started tool executions can be marked interrupted");
        }
        Ok(record)
    }

    async fn mark_interrupted_with_lease(
        &self,
        call_id: ToolCallId,
        interrupted_at_ms: u64,
        lease: ConversationTurnLease,
    ) -> Result<ToolExecutionLedgerRecord> {
        lease.validate()?;
        let interrupted_at_ms = sqlite_integer(interrupted_at_ms, "interrupted_at_ms")?;
        let expected_prefix = format!("{}-tool-", lease.turn_id.as_str());
        if !call_id.as_str().starts_with(&expected_prefix) {
            bail!("tool execution call ID is not bound to the supplied conversation turn");
        }

        let mut transaction = self.pool.begin().await?;
        reserve_turn_writer(&mut transaction, lease.turn_id.as_str()).await?;
        verify_turn_lease_in_transaction(&mut transaction, &lease, interrupted_at_ms).await?;

        let updated = sqlx::query(
            r#"
            UPDATE tool_execution_ledger
            SET status = 'unknown', updated_at_ms = ?2
            WHERE call_id = ?1 AND status = 'started' AND ?2 >= first_seen_at_ms
            "#,
        )
        .bind(call_id.as_str())
        .bind(interrupted_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to mark fenced interrupted tool execution")?;

        let row = sqlx::query(&format!(
            "SELECT {TOOL_EXECUTION_LEDGER_COLUMNS}
             FROM tool_execution_ledger WHERE call_id = ?1"
        ))
        .bind(call_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to read fenced interrupted tool execution")?
        .with_context(|| format!("tool execution '{}' does not exist", call_id))?;
        let record = tool_execution_ledger_record_from_row(row)?;
        if updated.rows_affected() == 0
            && (record.status != ToolExecutionLedgerStatus::Unknown
                || record.updated_at_ms != interrupted_at_ms as u64)
        {
            bail!("only the matching Started tool execution can be marked Unknown");
        }
        transaction
            .commit()
            .await
            .context("failed to commit fenced interrupted tool execution")?;
        Ok(record)
    }

    async fn reconcile_unknown(
        &self,
        call_id: ToolCallId,
        resolution: ToolExecutionResolution,
        reconciled_at_ms: u64,
    ) -> Result<ToolExecutionLedgerRecord> {
        let reconciled_at_ms = sqlite_integer(reconciled_at_ms, "reconciled_at_ms")?;
        let status = match resolution {
            ToolExecutionResolution::ConfirmedCompleted => {
                ToolExecutionLedgerStatus::ReconciledCompleted
            }
            ToolExecutionResolution::ConfirmedFailed => ToolExecutionLedgerStatus::ReconciledFailed,
            ToolExecutionResolution::ConfirmedNotExecuted => {
                ToolExecutionLedgerStatus::ReconciledNotExecuted
            }
        };
        let result = sqlx::query(
            r#"
            UPDATE tool_execution_ledger
            SET status = ?2, resolution = ?3, updated_at_ms = ?4
            WHERE call_id = ?1 AND status = 'unknown' AND ?4 >= updated_at_ms
            "#,
        )
        .bind(call_id.as_str())
        .bind(tool_ledger_status_to_db(status))
        .bind(tool_resolution_to_db(resolution))
        .bind(reconciled_at_ms)
        .execute(&self.pool)
        .await
        .context("failed to reconcile unknown tool execution")?;

        let record = self
            .read_tool_execution(&call_id)
            .await?
            .with_context(|| format!("tool execution '{}' does not exist", call_id))?;
        if result.rows_affected() == 0
            && (record.status != status || record.resolution != Some(resolution))
        {
            bail!("only Unknown tool executions can be reconciled");
        }
        Ok(record)
    }
}

fn approval_status_to_db(status: ToolApprovalStatus) -> &'static str {
    match status {
        ToolApprovalStatus::Pending => "pending",
        ToolApprovalStatus::Approved => "approved",
        ToolApprovalStatus::Rejected => "rejected",
        ToolApprovalStatus::Expired => "expired",
        ToolApprovalStatus::Consumed => "consumed",
    }
}

fn approval_status_from_db(value: &str) -> Result<ToolApprovalStatus> {
    match value {
        "pending" => Ok(ToolApprovalStatus::Pending),
        "approved" => Ok(ToolApprovalStatus::Approved),
        "rejected" => Ok(ToolApprovalStatus::Rejected),
        "expired" => Ok(ToolApprovalStatus::Expired),
        "consumed" => Ok(ToolApprovalStatus::Consumed),
        other => bail!("SQLite returned unknown tool approval status '{other}'"),
    }
}

fn approval_decision_to_db(decision: ToolApprovalDecision) -> &'static str {
    match decision {
        ToolApprovalDecision::Approve => "approve",
        ToolApprovalDecision::Reject => "reject",
    }
}

fn approval_decision_from_db(value: &str) -> Result<ToolApprovalDecision> {
    match value {
        "approve" => Ok(ToolApprovalDecision::Approve),
        "reject" => Ok(ToolApprovalDecision::Reject),
        other => bail!("SQLite returned unknown tool approval decision '{other}'"),
    }
}

fn tool_approval_record_from_row(row: SqliteRow) -> Result<ToolApprovalRecord> {
    let record = ToolApprovalRecord {
        id: ToolApprovalId::new(row.try_get::<String, _>("approval_id")?)?,
        call_id: ToolCallId::new(row.try_get::<String, _>("call_id")?)?,
        tool_id: ToolId::new(row.try_get::<String, _>("tool_id")?)?,
        tool_name: row.try_get("tool_name")?,
        summary: row.try_get("summary")?,
        agent_id: row.try_get("agent_id")?,
        session_id: row
            .try_get::<Option<String>, _>("session_id")?
            .map(SessionId::new)
            .transpose()?,
        input_sha256: row.try_get("input_sha256")?,
        status: approval_status_from_db(&row.try_get::<String, _>("status")?)?,
        requested_at_ms: u64::try_from(row.try_get::<i64, _>("requested_at_ms")?)
            .context("SQLite tool approval requested_at_ms is negative")?,
        expires_at_ms: u64::try_from(row.try_get::<i64, _>("expires_at_ms")?)
            .context("SQLite tool approval expires_at_ms is negative")?,
        updated_at_ms: u64::try_from(row.try_get::<i64, _>("updated_at_ms")?)
            .context("SQLite tool approval updated_at_ms is negative")?,
        decision: row
            .try_get::<Option<String>, _>("decision")?
            .map(|value| approval_decision_from_db(&value))
            .transpose()?,
        approver_id: row.try_get("approver_id")?,
        decided_at_ms: row
            .try_get::<Option<i64>, _>("decided_at_ms")?
            .map(|value| {
                u64::try_from(value).context("SQLite tool approval decided_at_ms is negative")
            })
            .transpose()?,
        consumed_at_ms: row
            .try_get::<Option<i64>, _>("consumed_at_ms")?
            .map(|value| {
                u64::try_from(value).context("SQLite tool approval consumed_at_ms is negative")
            })
            .transpose()?,
    };
    record.validate()?;
    Ok(record)
}

const TOOL_APPROVAL_COLUMNS: &str = "
    approval_id, call_id, tool_id, tool_name, summary, agent_id, session_id, input_sha256,
    status, requested_at_ms, expires_at_ms, updated_at_ms, decision, approver_id,
    decided_at_ms, consumed_at_ms
";

async fn reserve_tool_approval_writer(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    approval_id: &str,
) -> Result<()> {
    sqlx::query("UPDATE tool_approvals SET version = version WHERE approval_id = ?1")
        .bind(approval_id)
        .execute(&mut **transaction)
        .await
        .context("failed to reserve SQLite tool approval writer")?;
    Ok(())
}

fn approval_store_error(code: ToolApprovalStoreErrorCode) -> ToolApprovalStoreError {
    ToolApprovalStoreError::new(code)
}

impl SqliteSessionStore {
    async fn read_tool_approval(
        &self,
        approval_id: &ToolApprovalId,
    ) -> Result<Option<ToolApprovalRecord>> {
        let row = sqlx::query(&format!(
            "SELECT {TOOL_APPROVAL_COLUMNS} FROM tool_approvals WHERE approval_id = ?1"
        ))
        .bind(approval_id.as_str())
        .fetch_optional(&self.pool)
        .await
        .context("failed to read durable tool approval")?;
        row.map(tool_approval_record_from_row).transpose()
    }
}

#[async_trait::async_trait]
impl ToolApprovalStore for SqliteSessionStore {
    async fn create_approval(&self, record: ToolApprovalRecord) -> Result<ToolApprovalRecord> {
        record.validate()?;
        if record.status != ToolApprovalStatus::Pending
            || record.decision.is_some()
            || record.approver_id.is_some()
            || record.decided_at_ms.is_some()
            || record.consumed_at_ms.is_some()
        {
            bail!("new tool approval must begin in Pending state");
        }

        let requested_at_ms = sqlite_integer(record.requested_at_ms, "requested_at_ms")?;
        let expires_at_ms = sqlite_integer(record.expires_at_ms, "expires_at_ms")?;
        let mut transaction = self.pool.begin().await?;
        sqlx::query(
            r#"
            INSERT INTO tool_approvals (
                approval_id, call_id, tool_id, tool_name, summary, agent_id, session_id,
                input_sha256, status, requested_at_ms, expires_at_ms, updated_at_ms,
                decision, approver_id, decided_at_ms, consumed_at_ms, version
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'pending', ?9, ?10, ?9,
                NULL, NULL, NULL, NULL, 1)
            "#,
        )
        .bind(record.id.as_str())
        .bind(record.call_id.as_str())
        .bind(record.tool_id.as_str())
        .bind(&record.tool_name)
        .bind(&record.summary)
        .bind(&record.agent_id)
        .bind(record.session_id.as_ref().map(SessionId::as_str))
        .bind(&record.input_sha256)
        .bind(requested_at_ms)
        .bind(expires_at_ms)
        .execute(&mut *transaction)
        .await
        .context("tool approval ID or call ID already exists")?;
        transaction.commit().await?;
        Ok(record)
    }

    async fn get_approval(
        &self,
        approval_id: ToolApprovalId,
    ) -> Result<Option<ToolApprovalRecord>> {
        self.read_tool_approval(&approval_id).await
    }

    async fn list_pending_approvals(
        &self,
        now_ms: u64,
        limit: u32,
    ) -> Result<Vec<ToolApprovalRecord>> {
        if !(1..=MAX_PAGE_SIZE).contains(&limit) {
            bail!("pending approval limit must be between 1 and {MAX_PAGE_SIZE}");
        }
        let now_ms = sqlite_integer(now_ms, "approval query timestamp")?;
        let rows = sqlx::query(&format!(
            r#"
            SELECT {TOOL_APPROVAL_COLUMNS}
            FROM tool_approvals
            WHERE status = 'pending' AND expires_at_ms > ?1
            ORDER BY requested_at_ms ASC, approval_id ASC
            LIMIT ?2
            "#
        ))
        .bind(now_ms)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await
        .context("failed to list pending tool approvals")?;
        rows.into_iter()
            .map(tool_approval_record_from_row)
            .collect()
    }

    async fn decide_approval(
        &self,
        request: ToolApprovalDecisionRequest,
    ) -> std::result::Result<ToolApprovalRecord, ToolApprovalStoreError> {
        if request.validate().is_err() {
            return Err(approval_store_error(
                ToolApprovalStoreErrorCode::InvalidTransition,
            ));
        }
        let decided_at_ms = sqlite_integer(request.decided_at_ms, "decided_at_ms")
            .map_err(|_| approval_store_error(ToolApprovalStoreErrorCode::InvalidTransition))?;
        let mut transaction =
            self.pool.begin().await.map_err(|_| {
                approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable)
            })?;
        reserve_tool_approval_writer(&mut transaction, request.approval_id.as_str())
            .await
            .map_err(|_| approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable))?;

        let row = sqlx::query(&format!(
            "SELECT {TOOL_APPROVAL_COLUMNS} FROM tool_approvals WHERE approval_id = ?1"
        ))
        .bind(request.approval_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable))?;
        let mut record = row
            .map(tool_approval_record_from_row)
            .transpose()
            .map_err(|_| approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable))?
            .ok_or_else(|| approval_store_error(ToolApprovalStoreErrorCode::NotFound))?;

        if record.status == ToolApprovalStatus::Pending {
            if request.decided_at_ms >= record.expires_at_ms {
                sqlx::query(
                    "UPDATE tool_approvals SET status = 'expired', updated_at_ms = ?2,
                     version = version + 1 WHERE approval_id = ?1 AND status = 'pending'",
                )
                .bind(request.approval_id.as_str())
                .bind(decided_at_ms)
                .execute(&mut *transaction)
                .await
                .map_err(|_| {
                    approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable)
                })?;
                transaction.commit().await.map_err(|_| {
                    approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable)
                })?;
                return Err(approval_store_error(ToolApprovalStoreErrorCode::Expired));
            }
            if request.decided_at_ms < record.requested_at_ms {
                return Err(approval_store_error(
                    ToolApprovalStoreErrorCode::InvalidTransition,
                ));
            }
            let status = match request.decision {
                ToolApprovalDecision::Approve => ToolApprovalStatus::Approved,
                ToolApprovalDecision::Reject => ToolApprovalStatus::Rejected,
            };
            sqlx::query(
                "UPDATE tool_approvals SET status = ?2, decision = ?3, approver_id = ?4,
                 decided_at_ms = ?5, updated_at_ms = ?5, version = version + 1
                 WHERE approval_id = ?1 AND status = 'pending'",
            )
            .bind(request.approval_id.as_str())
            .bind(approval_status_to_db(status))
            .bind(approval_decision_to_db(request.decision))
            .bind(&request.approver_id)
            .bind(decided_at_ms)
            .execute(&mut *transaction)
            .await
            .map_err(|_| approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable))?;
            transaction.commit().await.map_err(|_| {
                approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable)
            })?;
            record.status = status;
            record.decision = Some(request.decision);
            record.approver_id = Some(request.approver_id);
            record.decided_at_ms = Some(request.decided_at_ms);
            record.updated_at_ms = request.decided_at_ms;
            record.validate().map_err(|_| {
                approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable)
            })?;
            return Ok(record);
        }

        if record.decision == Some(request.decision)
            && record.approver_id.as_deref() == Some(request.approver_id.as_str())
            && matches!(
                record.status,
                ToolApprovalStatus::Approved
                    | ToolApprovalStatus::Rejected
                    | ToolApprovalStatus::Consumed
            )
        {
            transaction.commit().await.map_err(|_| {
                approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable)
            })?;
            return Ok(record);
        }

        let error = match record.status {
            ToolApprovalStatus::Expired => ToolApprovalStoreErrorCode::Expired,
            ToolApprovalStatus::Rejected => ToolApprovalStoreErrorCode::Rejected,
            ToolApprovalStatus::Consumed => ToolApprovalStoreErrorCode::AlreadyConsumed,
            ToolApprovalStatus::Approved => ToolApprovalStoreErrorCode::InvalidTransition,
            ToolApprovalStatus::Pending => ToolApprovalStoreErrorCode::InvalidTransition,
        };
        let _ = transaction.rollback().await;
        Err(approval_store_error(error))
    }

    async fn consume_approval(
        &self,
        request: ConsumeToolApprovalRequest,
    ) -> std::result::Result<ToolApprovalRecord, ToolApprovalStoreError> {
        if request.validate().is_err() {
            return Err(approval_store_error(
                ToolApprovalStoreErrorCode::BindingMismatch,
            ));
        }
        let consumed_at_ms = sqlite_integer(request.consumed_at_ms, "consumed_at_ms")
            .map_err(|_| approval_store_error(ToolApprovalStoreErrorCode::InvalidTransition))?;
        let mut transaction =
            self.pool.begin().await.map_err(|_| {
                approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable)
            })?;
        reserve_tool_approval_writer(&mut transaction, request.approval_id.as_str())
            .await
            .map_err(|_| approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable))?;

        let row = sqlx::query(&format!(
            "SELECT {TOOL_APPROVAL_COLUMNS} FROM tool_approvals WHERE approval_id = ?1"
        ))
        .bind(request.approval_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable))?;
        let mut record = row
            .map(tool_approval_record_from_row)
            .transpose()
            .map_err(|_| approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable))?
            .ok_or_else(|| approval_store_error(ToolApprovalStoreErrorCode::NotFound))?;

        if record.call_id != request.call_id
            || record.tool_id != request.tool_id
            || record.agent_id != request.agent_id
            || record.session_id != request.session_id
            || record.input_sha256 != request.input_sha256
        {
            return Err(approval_store_error(
                ToolApprovalStoreErrorCode::BindingMismatch,
            ));
        }

        match record.status {
            ToolApprovalStatus::Pending => {
                return Err(approval_store_error(
                    ToolApprovalStoreErrorCode::NotApproved,
                ));
            }
            ToolApprovalStatus::Rejected => {
                return Err(approval_store_error(ToolApprovalStoreErrorCode::Rejected));
            }
            ToolApprovalStatus::Expired => {
                return Err(approval_store_error(ToolApprovalStoreErrorCode::Expired));
            }
            ToolApprovalStatus::Consumed => {
                return Err(approval_store_error(
                    ToolApprovalStoreErrorCode::AlreadyConsumed,
                ));
            }
            ToolApprovalStatus::Approved => {}
        }

        if request.consumed_at_ms >= record.expires_at_ms {
            sqlx::query(
                "UPDATE tool_approvals SET status = 'expired', updated_at_ms = ?2,
                 version = version + 1 WHERE approval_id = ?1 AND status = 'approved'",
            )
            .bind(request.approval_id.as_str())
            .bind(consumed_at_ms)
            .execute(&mut *transaction)
            .await
            .map_err(|_| approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable))?;
            transaction.commit().await.map_err(|_| {
                approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable)
            })?;
            return Err(approval_store_error(ToolApprovalStoreErrorCode::Expired));
        }
        if record
            .decided_at_ms
            .map_or(true, |decided| request.consumed_at_ms < decided)
        {
            return Err(approval_store_error(
                ToolApprovalStoreErrorCode::InvalidTransition,
            ));
        }

        sqlx::query(
            "UPDATE tool_approvals SET status = 'consumed', consumed_at_ms = ?2,
             updated_at_ms = ?2, version = version + 1
             WHERE approval_id = ?1 AND status = 'approved'",
        )
        .bind(request.approval_id.as_str())
        .bind(consumed_at_ms)
        .execute(&mut *transaction)
        .await
        .map_err(|_| approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable))?;
        transaction
            .commit()
            .await
            .map_err(|_| approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable))?;

        record.status = ToolApprovalStatus::Consumed;
        record.consumed_at_ms = Some(request.consumed_at_ms);
        record.updated_at_ms = request.consumed_at_ms;
        record
            .validate()
            .map_err(|_| approval_store_error(ToolApprovalStoreErrorCode::StorageUnavailable))?;
        Ok(record)
    }
}

#[async_trait::async_trait]
impl MemoryStore for SqliteSessionStore {
    async fn create_memory(&self, input: NewMemory) -> Result<MemoryRecord> {
        let record = input.into_record()?;
        let (namespace_kind, agent_id) = memory_namespace_to_db(&record.namespace)?;
        let mut transaction = self.pool.begin().await?;

        // Serialize against review submission and prevent direct creation from
        // bypassing a pending candidate with the same memory ID.
        sqlx::query(
            "UPDATE memory_review_candidates SET version = version
             WHERE memory_id = ?1 AND status = 'pending'",
        )
        .bind(record.id.as_str())
        .execute(&mut *transaction)
        .await
        .context("failed to reserve memory ID against pending review")?;
        let pending_review: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM memory_review_candidates
                WHERE memory_id = ?1 AND status = 'pending'
            )",
        )
        .bind(record.id.as_str())
        .fetch_one(&mut *transaction)
        .await
        .context("failed to check pending memory review before direct creation")?;
        if pending_review {
            bail!(
                "memory '{}' has a pending review candidate and cannot be created directly",
                record.id
            );
        }

        sqlx::query(
            r#"
            INSERT INTO memories (
                memory_id, namespace_kind, agent_id, kind, title, content,
                provenance_origin, provenance_reference, confidence, importance,
                status, created_at_ms, updated_at_ms, expires_at_ms, version
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'active', ?11, ?11, ?12, 1)
            "#,
        )
        .bind(record.id.as_str())
        .bind(namespace_kind)
        .bind(agent_id)
        .bind(memory_kind_to_db(record.kind))
        .bind(record.title.as_deref())
        .bind(&record.content)
        .bind(memory_origin_to_db(record.provenance.origin))
        .bind(record.provenance.reference.as_deref())
        .bind(i64::from(record.confidence))
        .bind(i64::from(record.importance))
        .bind(record.created_at_ms)
        .bind(record.expires_at_ms)
        .execute(&mut *transaction)
        .await
        .context("memory ID already exists or memory fields violate SQLite constraints")?;

        insert_memory_tags(&mut transaction, record.id.as_str(), &record.tags).await?;
        transaction
            .commit()
            .await
            .context("failed to commit memory creation")?;
        Ok(record)
    }

    async fn get_memory(&self, id: MemoryId) -> Result<Option<MemoryRecord>> {
        let mut transaction = self.pool.begin().await?;
        let row = sqlx::query(&format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE memory_id = ?1"
        ))
        .bind(id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to read memory record")?;
        let Some(row) = row else {
            transaction.commit().await?;
            return Ok(None);
        };
        let tags = memory_tags_for_id_tx(&mut transaction, id.as_str()).await?;
        let memory = memory_from_row(row, tags)?;
        transaction
            .commit()
            .await
            .context("failed to finish memory read transaction")?;
        Ok(Some(memory))
    }

    async fn update_memory(&self, request: UpdateMemoryRequest) -> Result<MemoryRecord> {
        let request = request.normalized()?;
        let expected_version = i64::try_from(request.expected_version)
            .context("memory expected version exceeds SQLite integer range")?;
        if expected_version == i64::MAX {
            bail!("memory version cannot be incremented beyond SQLite integer range");
        }

        let mut transaction = self.pool.begin().await?;
        let updated = sqlx::query(
            r#"
            UPDATE memories
            SET title = ?3, content = ?4, confidence = ?5, importance = ?6,
                expires_at_ms = ?7, updated_at_ms = ?8, version = version + 1
            WHERE memory_id = ?1 AND version = ?2 AND status = 'active'
              AND updated_at_ms <= ?8
            "#,
        )
        .bind(request.id.as_str())
        .bind(expected_version)
        .bind(request.title.as_deref())
        .bind(&request.content)
        .bind(i64::from(request.confidence))
        .bind(i64::from(request.importance))
        .bind(request.expires_at_ms)
        .bind(request.updated_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to update memory record")?;

        if updated.rows_affected() != 1 {
            let existing = sqlx::query(
                "SELECT version, status, updated_at_ms FROM memories WHERE memory_id = ?1",
            )
            .bind(request.id.as_str())
            .fetch_optional(&mut *transaction)
            .await
            .context("failed to inspect memory update conflict")?;
            let Some(existing) = existing else {
                bail!("memory '{}' does not exist", request.id);
            };
            let version: i64 = existing.try_get("version")?;
            let status: String = existing.try_get("status")?;
            let updated_at_ms: i64 = existing.try_get("updated_at_ms")?;
            if status != "active" {
                bail!("archived memory '{}' cannot be updated", request.id);
            }
            if version != expected_version {
                bail!(
                    "memory '{}' version conflict: expected {}, current {}",
                    request.id,
                    expected_version,
                    version
                );
            }
            if request.updated_at_ms < updated_at_ms {
                bail!("memory.updated_at_ms must not move backwards");
            }
            bail!("memory '{}' update did not change a record", request.id);
        }

        sqlx::query("DELETE FROM memory_tags WHERE memory_id = ?1")
            .bind(request.id.as_str())
            .execute(&mut *transaction)
            .await
            .context("failed to replace memory tags")?;
        insert_memory_tags(&mut transaction, request.id.as_str(), &request.tags).await?;

        let row = sqlx::query(&format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE memory_id = ?1"
        ))
        .bind(request.id.as_str())
        .fetch_one(&mut *transaction)
        .await
        .context("updated memory record disappeared")?;
        let tags = memory_tags_for_id_tx(&mut transaction, request.id.as_str()).await?;
        let record = memory_from_row(row, tags)?;
        transaction
            .commit()
            .await
            .context("failed to commit memory update")?;
        Ok(record)
    }

    async fn archive_memory(&self, request: ArchiveMemoryRequest) -> Result<MemoryRecord> {
        request.validate()?;
        let expected_version = i64::try_from(request.expected_version)
            .context("memory expected version exceeds SQLite integer range")?;
        if expected_version == i64::MAX {
            bail!("memory version cannot be incremented beyond SQLite integer range");
        }

        let mut transaction = self.pool.begin().await?;
        let row = sqlx::query(&format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE memory_id = ?1"
        ))
        .bind(request.id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to read memory before archive")?
        .with_context(|| format!("memory '{}' does not exist", request.id))?;
        let tags = memory_tags_for_id_tx(&mut transaction, request.id.as_str()).await?;
        let existing = memory_from_row(row, tags)?;
        if existing.status == MemoryStatus::Archived {
            transaction.commit().await?;
            return Ok(existing);
        }
        if existing.version != request.expected_version {
            bail!(
                "memory '{}' version conflict: expected {}, current {}",
                request.id,
                request.expected_version,
                existing.version
            );
        }
        if request.archived_at_ms < existing.updated_at_ms {
            bail!("memory.archived_at_ms must not precede updated_at_ms");
        }

        let updated = sqlx::query(
            "UPDATE memories SET status = 'archived', updated_at_ms = ?3, version = version + 1
             WHERE memory_id = ?1 AND version = ?2 AND status = 'active'",
        )
        .bind(request.id.as_str())
        .bind(expected_version)
        .bind(request.archived_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to archive memory record")?;
        if updated.rows_affected() != 1 {
            bail!(
                "memory '{}' changed while it was being archived",
                request.id
            );
        }

        let row = sqlx::query(&format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE memory_id = ?1"
        ))
        .bind(request.id.as_str())
        .fetch_one(&mut *transaction)
        .await?;
        let tags = memory_tags_for_id_tx(&mut transaction, request.id.as_str()).await?;
        let archived = memory_from_row(row, tags)?;
        transaction
            .commit()
            .await
            .context("failed to commit memory archive")?;
        Ok(archived)
    }

    async fn search_memories(&self, query: MemorySearchQuery) -> Result<Vec<MemorySearchResult>> {
        let query = query.normalized()?;
        let mut transaction = self.pool.begin().await?;
        let mut builder = sqlx::QueryBuilder::<sqlx::Sqlite>::new(format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE status = 'active'
             AND (expires_at_ms IS NULL OR expires_at_ms > "
        ));
        builder.push_bind(query.as_of_ms);
        builder.push(")");

        match &query.scope {
            MemorySearchScope::Shared => {
                builder.push(" AND namespace_kind = 'shared'");
            }
            MemorySearchScope::Agent {
                agent_id,
                include_shared: false,
            } => {
                builder
                    .push(" AND namespace_kind = 'agent' AND agent_id = ")
                    .push_bind(agent_id);
            }
            MemorySearchScope::Agent {
                agent_id,
                include_shared: true,
            } => {
                builder
                    .push(
                        " AND (namespace_kind = 'shared' OR
                        (namespace_kind = 'agent' AND agent_id = ",
                    )
                    .push_bind(agent_id)
                    .push("))");
            }
        }

        if !query.kinds.is_empty() {
            builder.push(" AND kind IN (");
            let mut separated = builder.separated(", ");
            for kind in &query.kinds {
                separated.push_bind(memory_kind_to_db(*kind));
            }
            separated.push_unseparated(")");
        }

        if !query.tags.is_empty() {
            builder.push(
                " AND EXISTS (
                    SELECT 1 FROM memory_tags AS filter_tag
                    WHERE filter_tag.memory_id = memories.memory_id AND filter_tag.tag IN (",
            );
            let mut separated = builder.separated(", ");
            for tag in &query.tags {
                separated.push_bind(tag);
            }
            separated.push_unseparated("))");
        }

        if let Some(min_importance) = query.min_importance {
            builder
                .push(" AND importance >= ")
                .push_bind(i64::from(min_importance));
        }

        let search_terms = query
            .text
            .as_deref()
            .map(memory_query_terms)
            .unwrap_or_default();
        // SQLite's built-in lower() is ASCII-only without ICU. Avoid false
        // negatives for Unicode case folding and let the core scorer decide.
        let can_prefilter_text_in_sql = query.text.as_deref().map_or(true, str::is_ascii);
        if can_prefilter_text_in_sql {
            for term in &search_terms {
                builder.push(
                    " AND (
                        instr(lower(coalesce(title, '')), ",
                );
                builder
                    .push_bind(term)
                    .push(") > 0 OR instr(lower(content), ")
                    .push_bind(term)
                    .push(
                        ") > 0 OR EXISTS (
                        SELECT 1 FROM memory_tags AS query_tag
                        WHERE query_tag.memory_id = memories.memory_id
                          AND instr(query_tag.tag, ",
                    )
                    .push_bind(term)
                    .push(") > 0))");
            }
        }

        builder.push(" ORDER BY importance DESC, updated_at_ms DESC, memory_id ASC");
        let rows = builder
            .build()
            .fetch_all(&mut *transaction)
            .await
            .context("failed to search SQLite memories")?;
        if rows.is_empty() {
            transaction.commit().await?;
            return Ok(Vec::new());
        }

        let memory_ids = rows
            .iter()
            .map(|row| row.try_get::<String, _>("memory_id"))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let mut tag_builder = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            "SELECT memory_id, tag FROM memory_tags WHERE memory_id IN (",
        );
        let mut separated = tag_builder.separated(", ");
        for memory_id in &memory_ids {
            separated.push_bind(memory_id);
        }
        separated.push_unseparated(") ORDER BY memory_id, tag");
        let tag_rows = tag_builder
            .build()
            .fetch_all(&mut *transaction)
            .await
            .context("failed to load search result memory tags")?;
        let mut tags_by_memory = std::collections::BTreeMap::<String, Vec<String>>::new();
        for row in tag_rows {
            let memory_id: String = row.try_get("memory_id")?;
            let tag: String = row.try_get("tag")?;
            tags_by_memory.entry(memory_id).or_default().push(tag);
        }

        let mut results = Vec::with_capacity(rows.len());
        for row in rows {
            let memory_id: String = row.try_get("memory_id")?;
            let tags = tags_by_memory.remove(&memory_id).unwrap_or_default();
            let memory = memory_from_row(row, tags)?;
            let score = match &query.text {
                Some(text) => match memory_relevance_score(&memory, text) {
                    Some(score) => score,
                    None => continue,
                },
                None => 0,
            };
            results.push(MemorySearchResult { memory, score });
        }
        sort_memory_search_results(&mut results);
        results.truncate(query.limit as usize);
        transaction
            .commit()
            .await
            .context("failed to finish memory search transaction")?;
        Ok(results)
    }
}

#[async_trait::async_trait]
impl MemoryScanStore for SqliteSessionStore {
    async fn scan_active_memories(&self, query: MemoryScanQuery) -> Result<Vec<MemoryRecord>> {
        query.validate()?;
        let mut transaction = self.pool.begin().await?;
        let rows = sqlx::query(&format!(
            "SELECT {MEMORY_COLUMNS} FROM memories
             WHERE status = 'active'
               AND (expires_at_ms IS NULL OR expires_at_ms > ?1)
               AND (?2 IS NULL OR memory_id > ?2)
             ORDER BY memory_id ASC LIMIT ?3"
        ))
        .bind(query.as_of_ms)
        .bind(query.after_id.as_ref().map(MemoryId::as_str))
        .bind(i64::from(query.limit))
        .fetch_all(&mut *transaction)
        .await
        .context("failed to scan active SQLite memories")?;
        let mut records = Vec::with_capacity(rows.len());
        for row in rows {
            let id: String = row.try_get("memory_id")?;
            let tags = memory_tags_for_id_tx(&mut transaction, &id).await?;
            records.push(memory_from_row(row, tags)?);
        }
        transaction
            .commit()
            .await
            .context("failed to finish memory scan")?;
        Ok(records)
    }
}

#[async_trait::async_trait]
impl MemoryRelationStore for SqliteSessionStore {
    async fn create_memory_relation(&self, input: NewMemoryRelation) -> Result<MemoryRelation> {
        let input = input.normalized()?;
        if input.kind == MemoryRelationKind::Supersedes {
            bail!("use supersede_memory for atomic supersession");
        }
        let mut transaction = self.pool.begin().await?;
        reserve_memory_relation_writer(&mut transaction, &input.source_id, &input.target_id)
            .await?;

        let relation = MemoryRelation {
            id: input.id,
            source_id: input.source_id,
            target_id: input.target_id,
            kind: input.kind,
            created_at_ms: input.created_at_ms,
        };
        let existing = sqlx::query(
            "SELECT relation_id, source_memory_id, target_memory_id, relation_kind, created_at_ms
             FROM memory_relations WHERE relation_id = ?1",
        )
        .bind(relation.id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to check existing memory relation ID")?;
        if let Some(row) = existing {
            let saved = memory_relation_from_row(row)?;
            if saved != relation {
                bail!(
                    "memory relation ID '{}' is already bound to different relationship data",
                    relation.id
                );
            }
            transaction.commit().await?;
            return Ok(saved);
        }

        // Exact retries remain idempotent even if an endpoint was archived
        // after the relationship was first inserted.
        validate_relation_endpoints(&mut transaction, &relation.source_id, &relation.target_id)
            .await?;

        sqlx::query(
            "INSERT INTO memory_relations (
                relation_id, source_memory_id, target_memory_id, relation_kind, created_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(relation.id.as_str())
        .bind(relation.source_id.as_str())
        .bind(relation.target_id.as_str())
        .bind(relation.kind.as_db_str())
        .bind(relation.created_at_ms)
        .execute(&mut *transaction)
        .await
        .context("memory relationship already exists or violates SQLite constraints")?;

        transaction
            .commit()
            .await
            .context("failed to commit memory relationship")?;
        Ok(relation)
    }

    async fn list_memory_relations(&self, memory_id: MemoryId) -> Result<Vec<MemoryRelation>> {
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM memories WHERE memory_id = ?1)")
                .bind(memory_id.as_str())
                .fetch_one(&self.pool)
                .await
                .context("failed to check memory before listing relationships")?;
        if !exists {
            bail!("memory '{}' does not exist", memory_id);
        }

        let rows = sqlx::query(
            "SELECT relation_id, source_memory_id, target_memory_id, relation_kind, created_at_ms
             FROM memory_relations
             WHERE source_memory_id = ?1 OR target_memory_id = ?1
             ORDER BY created_at_ms ASC, relation_id ASC",
        )
        .bind(memory_id.as_str())
        .fetch_all(&self.pool)
        .await
        .context("failed to list memory relationships")?;
        rows.into_iter().map(memory_relation_from_row).collect()
    }

    async fn supersede_memory(
        &self,
        request: SupersedeMemoryRequest,
    ) -> Result<MemorySupersession> {
        request.validate()?;
        let expected_version = i64::try_from(request.expected_target_version)
            .context("memory expected target version exceeds SQLite integer range")?;
        if expected_version == i64::MAX {
            bail!("memory version cannot be incremented beyond SQLite integer range");
        }

        let mut transaction = self.pool.begin().await?;
        reserve_memory_relation_writer(&mut transaction, &request.source_id, &request.target_id)
            .await?;

        let existing = sqlx::query(
            "SELECT relation_id, source_memory_id, target_memory_id, relation_kind, created_at_ms
             FROM memory_relations WHERE relation_id = ?1",
        )
        .bind(request.relation_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to check existing supersession relation")?;
        if let Some(row) = existing {
            let relation = memory_relation_from_row(row)?;
            if relation.source_id != request.source_id
                || relation.target_id != request.target_id
                || relation.kind != MemoryRelationKind::Supersedes
                || relation.created_at_ms != request.superseded_at_ms
            {
                bail!(
                    "memory relation ID '{}' is already bound to different relationship data",
                    request.relation_id
                );
            }

            let row = sqlx::query(&format!(
                "SELECT {MEMORY_COLUMNS} FROM memories WHERE memory_id = ?1"
            ))
            .bind(request.target_id.as_str())
            .fetch_optional(&mut *transaction)
            .await
            .context("failed to read archived memory for supersession retry")?
            .with_context(|| {
                format!("superseded memory '{}' no longer exists", request.target_id)
            })?;
            let tags = memory_tags_for_id_tx(&mut transaction, request.target_id.as_str()).await?;
            let archived_memory = memory_from_row(row, tags)?;
            if archived_memory.status != MemoryStatus::Archived {
                bail!("supersession relation exists but its target is not archived");
            }
            transaction.commit().await?;
            return Ok(MemorySupersession {
                relation,
                archived_memory,
            });
        }

        validate_relation_endpoints(&mut transaction, &request.source_id, &request.target_id)
            .await?;

        let target_row =
            sqlx::query("SELECT version, updated_at_ms FROM memories WHERE memory_id = ?1")
                .bind(request.target_id.as_str())
                .fetch_one(&mut *transaction)
                .await
                .context("failed to load supersession target state")?;
        let target_version: i64 = target_row.try_get("version")?;
        let target_updated_at_ms: i64 = target_row.try_get("updated_at_ms")?;
        if target_version != expected_version {
            bail!(
                "memory '{}' version conflict: expected {}, current {}",
                request.target_id,
                expected_version,
                target_version
            );
        }
        if request.superseded_at_ms < target_updated_at_ms {
            bail!("memory.superseded_at_ms must not move target update time backwards");
        }

        let relation = MemoryRelation {
            id: request.relation_id,
            source_id: request.source_id,
            target_id: request.target_id,
            kind: MemoryRelationKind::Supersedes,
            created_at_ms: request.superseded_at_ms,
        };
        relation.validate()?;
        sqlx::query(
            "INSERT INTO memory_relations (
                relation_id, source_memory_id, target_memory_id, relation_kind, created_at_ms
             ) VALUES (?1, ?2, ?3, 'supersedes', ?4)",
        )
        .bind(relation.id.as_str())
        .bind(relation.source_id.as_str())
        .bind(relation.target_id.as_str())
        .bind(relation.created_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to insert supersession relationship")?;

        let archived = sqlx::query(
            "UPDATE memories SET status = 'archived', updated_at_ms = ?3, version = version + 1
             WHERE memory_id = ?1 AND version = ?2 AND status = 'active' AND updated_at_ms <= ?3",
        )
        .bind(relation.target_id.as_str())
        .bind(expected_version)
        .bind(request.superseded_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to archive superseded memory")?;
        if archived.rows_affected() != 1 {
            bail!("supersession target changed while being archived");
        }

        let row = sqlx::query(&format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE memory_id = ?1"
        ))
        .bind(relation.target_id.as_str())
        .fetch_one(&mut *transaction)
        .await
        .context("superseded memory disappeared before commit")?;
        let tags = memory_tags_for_id_tx(&mut transaction, relation.target_id.as_str()).await?;
        let archived_memory = memory_from_row(row, tags)?;

        transaction
            .commit()
            .await
            .context("failed to commit memory supersession")?;
        Ok(MemorySupersession {
            relation,
            archived_memory,
        })
    }
}

#[async_trait::async_trait]
impl MemoryMaintenanceStore for SqliteSessionStore {
    async fn create_schedule(
        &self,
        schedule: MemoryMaintenanceSchedule,
    ) -> Result<MemoryMaintenanceSchedule> {
        schedule.validate()?;
        let mut transaction = self.pool.begin().await?;
        let existing = sqlx::query(&format!(
            "SELECT {MAINTENANCE_SCHEDULE_COLUMNS}
             FROM memory_maintenance_schedules WHERE schedule_id = ?1"
        ))
        .bind(schedule.id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to check memory maintenance schedule")?;
        if let Some(row) = existing {
            let saved = maintenance_schedule_from_row(row)?;
            let same_definition = saved.id == schedule.id
                && saved.enabled == schedule.enabled
                && saved.interval_ms == schedule.interval_ms
                && saved.batch_size == schedule.batch_size
                && saved.max_candidates_per_memory == schedule.max_candidates_per_memory
                && saved.max_sources_per_plan == schedule.max_sources_per_plan
                && saved.lease_ttl_ms == schedule.lease_ttl_ms
                && saved.max_attempts == schedule.max_attempts
                && saved.created_at_ms == schedule.created_at_ms;
            if !same_definition {
                bail!("memory maintenance schedule ID is already bound to different settings");
            }
            transaction.commit().await?;
            return Ok(saved);
        }

        sqlx::query(
            "INSERT INTO memory_maintenance_schedules (
                schedule_id, enabled, interval_ms, batch_size,
                max_candidates_per_memory, max_sources_per_plan, lease_ttl_ms,
                max_attempts, next_run_at_ms, created_at_ms, version
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        )
        .bind(schedule.id.as_str())
        .bind(i64::from(schedule.enabled))
        .bind(schedule.interval_ms)
        .bind(i64::from(schedule.batch_size))
        .bind(i64::from(schedule.max_candidates_per_memory))
        .bind(i64::from(schedule.max_sources_per_plan))
        .bind(schedule.lease_ttl_ms)
        .bind(i64::from(schedule.max_attempts))
        .bind(schedule.next_run_at_ms)
        .bind(schedule.created_at_ms)
        .bind(i64::try_from(schedule.version)?)
        .execute(&mut *transaction)
        .await
        .context("failed to create memory maintenance schedule")?;
        transaction
            .commit()
            .await
            .context("failed to commit memory maintenance schedule")?;
        Ok(schedule)
    }

    async fn get_schedule(
        &self,
        id: MemoryMaintenanceScheduleId,
    ) -> Result<Option<MemoryMaintenanceSchedule>> {
        let row = sqlx::query(&format!(
            "SELECT {MAINTENANCE_SCHEDULE_COLUMNS}
             FROM memory_maintenance_schedules WHERE schedule_id = ?1"
        ))
        .bind(id.as_str())
        .fetch_optional(&self.pool)
        .await
        .context("failed to retrieve memory maintenance schedule")?;
        row.map(maintenance_schedule_from_row).transpose()
    }

    async fn claim_due_run(
        &self,
        schedule_id: MemoryMaintenanceScheduleId,
        owner_id: String,
        now_ms: i64,
    ) -> Result<Option<MemoryMaintenanceCheckpoint>> {
        if now_ms < 0
            || owner_id.trim().is_empty()
            || owner_id != owner_id.trim()
            || owner_id.len() > 128
            || owner_id.chars().any(char::is_control)
        {
            bail!("memory maintenance worker identity or timestamp is invalid");
        }
        let mut transaction = self.pool.begin().await?;
        sqlx::query(
            "UPDATE memory_maintenance_schedules SET version = version WHERE schedule_id = ?1",
        )
        .bind(schedule_id.as_str())
        .execute(&mut *transaction)
        .await
        .context("failed to reserve maintenance schedule writer")?;
        let schedule_row = sqlx::query(&format!(
            "SELECT {MAINTENANCE_SCHEDULE_COLUMNS}
             FROM memory_maintenance_schedules WHERE schedule_id = ?1"
        ))
        .bind(schedule_id.as_str())
        .fetch_optional(&mut *transaction)
        .await?
        .with_context(|| {
            format!(
                "memory maintenance schedule '{}' does not exist",
                schedule_id.as_str()
            )
        })?;
        let schedule = maintenance_schedule_from_row(schedule_row)?;
        if !schedule.enabled || schedule.next_run_at_ms > now_ms {
            transaction.commit().await?;
            return Ok(None);
        }

        let scheduled_for_ms = schedule.next_run_at_ms;
        let run_id = format!(
            "maintenance-{}",
            memory_content_sha256(&format!("{}|{}", schedule_id.as_str(), scheduled_for_ms))
        );
        let existing = sqlx::query(&format!(
            "SELECT {MAINTENANCE_RUN_COLUMNS} FROM memory_maintenance_runs WHERE run_id = ?1"
        ))
        .bind(&run_id)
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to read memory maintenance run")?;
        if existing.is_none() {
            sqlx::query(
                "INSERT INTO memory_maintenance_runs (
                    run_id, schedule_id, scheduled_for_ms, started_at_ms,
                    status, attempt_count, fencing_token
                 ) VALUES (?1, ?2, ?3, ?4, 'pending', 0, 0)",
            )
            .bind(&run_id)
            .bind(schedule_id.as_str())
            .bind(scheduled_for_ms)
            .bind(now_ms)
            .execute(&mut *transaction)
            .await
            .context("failed to create maintenance checkpoint")?;
        }
        let row = sqlx::query(&format!(
            "SELECT {MAINTENANCE_RUN_COLUMNS} FROM memory_maintenance_runs WHERE run_id = ?1"
        ))
        .bind(&run_id)
        .fetch_one(&mut *transaction)
        .await?;
        let status: String = row.try_get("status")?;
        let attempts = u32::try_from(row.try_get::<i64, _>("attempt_count")?)?;
        let old_fence = u64::try_from(row.try_get::<i64, _>("fencing_token")?)?;
        let old_expiry: Option<i64> = row.try_get("lease_expires_at_ms")?;
        let retry_at: Option<i64> = row.try_get("next_attempt_at_ms")?;

        if status == "completed"
            || status == "failed"
            || (status == "running" && old_expiry.is_some_and(|expiry| expiry > now_ms))
            || (status == "retry_wait" && retry_at.is_some_and(|retry| retry > now_ms))
        {
            transaction.commit().await?;
            return Ok(None);
        }
        if attempts >= schedule.max_attempts {
            sqlx::query(
                "UPDATE memory_maintenance_runs SET status = 'failed',
                 last_error_code = 'max_attempts_exceeded', next_attempt_at_ms = NULL
                 WHERE run_id = ?1",
            )
            .bind(&run_id)
            .execute(&mut *transaction)
            .await?;
            let next_run = scheduled_for_ms.saturating_add(schedule.interval_ms);
            sqlx::query(
                "UPDATE memory_maintenance_schedules
                 SET next_run_at_ms = ?2, version = version + 1
                 WHERE schedule_id = ?1 AND next_run_at_ms = ?3",
            )
            .bind(schedule_id.as_str())
            .bind(next_run)
            .bind(scheduled_for_ms)
            .execute(&mut *transaction)
            .await?;
            transaction.commit().await?;
            return Ok(None);
        }

        let fencing_token = old_fence
            .checked_add(1)
            .filter(|token| *token <= i64::MAX as u64)
            .context("memory maintenance fencing token overflow")?;
        let attempt_count = attempts
            .checked_add(1)
            .context("memory maintenance attempt count overflow")?;
        let lease_expiry = now_ms
            .checked_add(schedule.lease_ttl_ms)
            .context("memory maintenance lease expiry overflow")?;
        sqlx::query(
            "UPDATE memory_maintenance_runs
             SET status = 'running', attempt_count = ?2, fencing_token = ?3,
                 lease_owner_id = ?4, lease_acquired_at_ms = ?5,
                 lease_expires_at_ms = ?6, next_attempt_at_ms = NULL, last_error_code = NULL
             WHERE run_id = ?1",
        )
        .bind(&run_id)
        .bind(i64::from(attempt_count))
        .bind(i64::try_from(fencing_token)?)
        .bind(&owner_id)
        .bind(now_ms)
        .bind(lease_expiry)
        .execute(&mut *transaction)
        .await
        .context("failed to claim maintenance run")?;
        let row = sqlx::query(&format!(
            "SELECT {MAINTENANCE_RUN_COLUMNS} FROM memory_maintenance_runs WHERE run_id = ?1"
        ))
        .bind(&run_id)
        .fetch_one(&mut *transaction)
        .await?;
        let checkpoint = maintenance_checkpoint_from_row(row)?;
        transaction
            .commit()
            .await
            .context("failed to commit maintenance lease claim")?;
        Ok(Some(checkpoint))
    }

    async fn renew_lease(
        &self,
        lease: MemoryMaintenanceLease,
        now_ms: i64,
    ) -> Result<MemoryMaintenanceLease> {
        lease.validate()?;
        if !lease.is_active_at(now_ms) {
            bail!("memory maintenance lease expired before renewal");
        }
        let mut transaction = self.pool.begin().await?;
        sqlx::query(
            "UPDATE memory_maintenance_runs SET fencing_token = fencing_token WHERE run_id = ?1",
        )
        .bind(&lease.run_id)
        .execute(&mut *transaction)
        .await
        .context("failed to reserve maintenance lease renewal writer")?;

        let row = sqlx::query(
            "SELECT runs.status, runs.fencing_token, runs.lease_owner_id,
                    runs.lease_expires_at_ms, schedules.lease_ttl_ms
             FROM memory_maintenance_runs AS runs
             JOIN memory_maintenance_schedules AS schedules
               ON schedules.schedule_id = runs.schedule_id
             WHERE runs.run_id = ?1 AND runs.schedule_id = ?2",
        )
        .bind(&lease.run_id)
        .bind(lease.schedule_id.as_str())
        .fetch_optional(&mut *transaction)
        .await?
        .context("memory maintenance run does not exist")?;

        let status: String = row.try_get("status")?;
        let fencing_token: i64 = row.try_get("fencing_token")?;
        let owner: Option<String> = row.try_get("lease_owner_id")?;
        let current_expiry: Option<i64> = row.try_get("lease_expires_at_ms")?;
        let lease_ttl_ms: i64 = row.try_get("lease_ttl_ms")?;
        if status != "running"
            || fencing_token != i64::try_from(lease.fencing_token)?
            || owner.as_deref() != Some(lease.owner_id.as_str())
            || match current_expiry {
                Some(expires_at_ms) => expires_at_ms <= now_ms,
                None => true,
            }
        {
            bail!("memory maintenance worker lost its lease before renewal");
        }
        let expires_at_ms = now_ms
            .checked_add(lease_ttl_ms)
            .context("memory maintenance lease expiry overflow")?;
        let updated = sqlx::query(
            "UPDATE memory_maintenance_runs
             SET lease_expires_at_ms = ?2
             WHERE run_id = ?1 AND status = 'running'
               AND fencing_token = ?3 AND lease_owner_id = ?4
               AND lease_expires_at_ms > ?5",
        )
        .bind(&lease.run_id)
        .bind(expires_at_ms)
        .bind(i64::try_from(lease.fencing_token)?)
        .bind(&lease.owner_id)
        .bind(now_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to renew memory maintenance lease")?;
        if updated.rows_affected() != 1 {
            bail!("memory maintenance lease was lost during renewal");
        }
        transaction
            .commit()
            .await
            .context("failed to commit memory maintenance lease renewal")?;

        let mut renewed = lease;
        renewed.expires_at_ms = expires_at_ms;
        renewed.validate()?;
        Ok(renewed)
    }

    async fn advance_checkpoint(
        &self,
        checkpoint: MemoryMaintenanceCheckpoint,
        now_ms: i64,
    ) -> Result<MemoryMaintenanceCheckpoint> {
        checkpoint.validate()?;
        if !checkpoint.lease.is_active_at(now_ms) {
            bail!("memory maintenance lease is not active at checkpoint time");
        }
        let mut transaction = self.pool.begin().await?;
        sqlx::query(
            "UPDATE memory_maintenance_runs SET fencing_token = fencing_token WHERE run_id = ?1",
        )
        .bind(&checkpoint.lease.run_id)
        .execute(&mut *transaction)
        .await
        .context("failed to reserve maintenance checkpoint writer")?;
        let row = sqlx::query(&format!(
            "SELECT {MAINTENANCE_RUN_COLUMNS} FROM memory_maintenance_runs WHERE run_id = ?1"
        ))
        .bind(&checkpoint.lease.run_id)
        .fetch_optional(&mut *transaction)
        .await?
        .context("memory maintenance checkpoint does not exist")?;
        let status: String = row.try_get("status")?;
        let saved = maintenance_checkpoint_from_row(row)?;
        if status != "running"
            || !saved.lease.matches_fence(&checkpoint.lease)
            || !saved.lease.is_active_at(now_ms)
        {
            bail!("memory maintenance worker lost its lease fencing token");
        }
        if checkpoint.scheduled_for_ms != saved.scheduled_for_ms
            || checkpoint.started_at_ms != saved.started_at_ms
            || checkpoint.attempt_count != saved.attempt_count
            || checkpoint.processed_count < saved.processed_count
            || checkpoint.proposals_persisted < saved.proposals_persisted
            || checkpoint.skipped_without_duplicates < saved.skipped_without_duplicates
            || checkpoint.skipped_with_insufficient_sources
                < saved.skipped_with_insufficient_sources
            || checkpoint
                .cursor_after
                .as_ref()
                .zip(saved.cursor_after.as_ref())
                .is_some_and(|(next, previous)| next <= previous)
        {
            bail!("memory maintenance checkpoint cannot regress or change run identity");
        }
        let updated = sqlx::query(
            "UPDATE memory_maintenance_runs
             SET cursor_after_memory_id = ?2, processed_count = ?3,
                 proposals_persisted = ?4, skipped_without_duplicates = ?5,
                 skipped_with_insufficient_sources = ?6
             WHERE run_id = ?1 AND status = 'running' AND fencing_token = ?7
               AND lease_owner_id = ?8 AND lease_expires_at_ms > ?9",
        )
        .bind(&checkpoint.lease.run_id)
        .bind(checkpoint.cursor_after.as_ref().map(MemoryId::as_str))
        .bind(i64::try_from(checkpoint.processed_count)?)
        .bind(i64::try_from(checkpoint.proposals_persisted)?)
        .bind(i64::try_from(checkpoint.skipped_without_duplicates)?)
        .bind(i64::try_from(checkpoint.skipped_with_insufficient_sources)?)
        .bind(i64::try_from(checkpoint.lease.fencing_token)?)
        .bind(&checkpoint.lease.owner_id)
        .bind(now_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to save maintenance checkpoint")?;
        if updated.rows_affected() != 1 {
            bail!("memory maintenance lease was lost while saving checkpoint");
        }
        transaction
            .commit()
            .await
            .context("failed to commit maintenance checkpoint")?;
        Ok(checkpoint)
    }

    async fn complete_run(
        &self,
        lease: MemoryMaintenanceLease,
        completed_at_ms: i64,
    ) -> Result<()> {
        lease.validate()?;
        if !lease.is_active_at(completed_at_ms) {
            bail!("memory maintenance lease expired before run completion");
        }
        let mut transaction = self.pool.begin().await?;
        let row = sqlx::query(
            "SELECT scheduled_for_ms, status, fencing_token, lease_owner_id
             FROM memory_maintenance_runs WHERE run_id = ?1",
        )
        .bind(&lease.run_id)
        .fetch_optional(&mut *transaction)
        .await?
        .context("memory maintenance run does not exist")?;
        let status: String = row.try_get("status")?;
        let fence: i64 = row.try_get("fencing_token")?;
        let owner: Option<String> = row.try_get("lease_owner_id")?;
        if status != "running"
            || fence != i64::try_from(lease.fencing_token)?
            || owner.as_deref() != Some(lease.owner_id.as_str())
        {
            bail!("memory maintenance worker lost its lease before completion");
        }
        let scheduled_for: i64 = row.try_get("scheduled_for_ms")?;
        let updated = sqlx::query(
            "UPDATE memory_maintenance_runs
             SET status = 'completed', completed_at_ms = ?2,
                 lease_owner_id = NULL, lease_acquired_at_ms = NULL,
                 lease_expires_at_ms = NULL
             WHERE run_id = ?1 AND status = 'running' AND fencing_token = ?3",
        )
        .bind(&lease.run_id)
        .bind(completed_at_ms)
        .bind(i64::try_from(lease.fencing_token)?)
        .execute(&mut *transaction)
        .await?;
        if updated.rows_affected() != 1 {
            bail!("memory maintenance run changed before completion");
        }
        let interval: i64 = sqlx::query_scalar(
            "SELECT interval_ms FROM memory_maintenance_schedules WHERE schedule_id = ?1",
        )
        .bind(lease.schedule_id.as_str())
        .fetch_one(&mut *transaction)
        .await?;
        let next_run = completed_at_ms
            .checked_add(interval)
            .context("next maintenance run timestamp overflow")?;
        sqlx::query(
            "UPDATE memory_maintenance_schedules
             SET next_run_at_ms = ?2, version = version + 1
             WHERE schedule_id = ?1 AND next_run_at_ms = ?3",
        )
        .bind(lease.schedule_id.as_str())
        .bind(next_run)
        .bind(scheduled_for)
        .execute(&mut *transaction)
        .await?;
        transaction
            .commit()
            .await
            .context("failed to commit maintenance completion")?;
        Ok(())
    }

    async fn fail_run(
        &self,
        lease: MemoryMaintenanceLease,
        failed_at_ms: i64,
        failure_code: MemoryMaintenanceFailureCode,
    ) -> Result<()> {
        lease.validate()?;
        if !lease.is_active_at(failed_at_ms) {
            bail!("memory maintenance lease expired before failure could be recorded");
        }
        let mut transaction = self.pool.begin().await?;
        let row = sqlx::query(
            "SELECT runs.scheduled_for_ms, runs.attempt_count, runs.status,
                    runs.fencing_token, runs.lease_owner_id, schedules.max_attempts,
                    schedules.interval_ms
             FROM memory_maintenance_runs AS runs
             JOIN memory_maintenance_schedules AS schedules
               ON schedules.schedule_id = runs.schedule_id
             WHERE runs.run_id = ?1",
        )
        .bind(&lease.run_id)
        .fetch_optional(&mut *transaction)
        .await?
        .context("memory maintenance run does not exist")?;
        let status: String = row.try_get("status")?;
        let fence: i64 = row.try_get("fencing_token")?;
        let owner: Option<String> = row.try_get("lease_owner_id")?;
        if status != "running"
            || fence != i64::try_from(lease.fencing_token)?
            || owner.as_deref() != Some(lease.owner_id.as_str())
        {
            bail!("memory maintenance worker lost its lease before failure recording");
        }
        let attempts: u32 = u32::try_from(row.try_get::<i64, _>("attempt_count")?)?;
        let max_attempts: u32 = u32::try_from(row.try_get::<i64, _>("max_attempts")?)?;
        let interval: i64 = row.try_get("interval_ms")?;
        let scheduled_for: i64 = row.try_get("scheduled_for_ms")?;
        let (next_status, retry_at) = if attempts >= max_attempts {
            ("failed", None)
        } else {
            let exponent = attempts.saturating_sub(1).min(12);
            let delay = (1_000_i64.saturating_mul(1_i64 << exponent)).min(3_600_000);
            ("retry_wait", Some(failed_at_ms.saturating_add(delay)))
        };
        let updated = sqlx::query(
            "UPDATE memory_maintenance_runs
             SET status = ?2, next_attempt_at_ms = ?3, last_error_code = ?4,
                 lease_owner_id = NULL, lease_acquired_at_ms = NULL,
                 lease_expires_at_ms = NULL
             WHERE run_id = ?1 AND status = 'running' AND fencing_token = ?5",
        )
        .bind(&lease.run_id)
        .bind(next_status)
        .bind(retry_at)
        .bind(failure_code.as_str())
        .bind(i64::try_from(lease.fencing_token)?)
        .execute(&mut *transaction)
        .await?;
        if updated.rows_affected() != 1 {
            bail!("memory maintenance run changed before failure recording");
        }
        if next_status == "failed" {
            let next_run = failed_at_ms
                .checked_add(interval)
                .context("next maintenance run timestamp overflow")?;
            sqlx::query(
                "UPDATE memory_maintenance_schedules
                 SET next_run_at_ms = ?2, version = version + 1
                 WHERE schedule_id = ?1 AND next_run_at_ms = ?3",
            )
            .bind(lease.schedule_id.as_str())
            .bind(next_run)
            .bind(scheduled_for)
            .execute(&mut *transaction)
            .await?;
        }
        transaction
            .commit()
            .await
            .context("failed to commit maintenance failure")?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl MemoryReviewStore for SqliteSessionStore {
    async fn submit_memory_review(
        &self,
        request: SubmitMemoryReviewRequest,
    ) -> Result<MemoryReviewCandidate> {
        let request = request.normalized()?;
        let candidate = MemoryReviewCandidate {
            id: request.id,
            memory: request.memory,
            consolidation_sources: request.consolidation_sources,
            status: MemoryReviewStatus::Pending,
            submitted_at_ms: request.submitted_at_ms,
            reviewed_at_ms: None,
            reviewer_id: None,
            rejection_reason: None,
            version: 1,
        };
        candidate.validate()?;
        let (namespace_kind, agent_id) = memory_namespace_to_db(&candidate.memory.namespace)?;
        let tags_json = serde_json::to_string(&candidate.memory.tags)
            .context("failed to serialize memory review tags")?;
        let consolidation_sources_json = serde_json::to_string(&candidate.consolidation_sources)
            .context("failed to serialize consolidation source snapshots")?;

        let mut transaction = self.pool.begin().await?;
        // Serialize submission against other submissions and direct memory writes.
        sqlx::query("UPDATE memories SET version = version WHERE memory_id = ?1")
            .bind(candidate.memory.id.as_str())
            .execute(&mut *transaction)
            .await
            .context("failed to reserve memory ID for review submission")?;

        let existing = sqlx::query(&format!(
            "SELECT {MEMORY_REVIEW_COLUMNS} FROM memory_review_candidates WHERE candidate_id = ?1"
        ))
        .bind(candidate.id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to check existing memory review candidate")?;
        if let Some(row) = existing {
            let saved = memory_review_candidate_from_row(row)?;
            if saved.memory != candidate.memory
                || saved.consolidation_sources != candidate.consolidation_sources
                || saved.submitted_at_ms != candidate.submitted_at_ms
            {
                bail!(
                    "memory review ID '{}' is already bound to different candidate data",
                    candidate.id
                );
            }
            transaction.commit().await?;
            return Ok(saved);
        }

        let existing_memory: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM memories WHERE memory_id = ?1)")
                .bind(candidate.memory.id.as_str())
                .fetch_one(&mut *transaction)
                .await
                .context("failed to check existing memory before review submission")?;
        if existing_memory {
            bail!(
                "memory '{}' already exists; submit a distinct memory ID for review",
                candidate.memory.id
            );
        }

        sqlx::query(
            r#"
            INSERT INTO memory_review_candidates (
                candidate_id, memory_id, namespace_kind, agent_id, kind, title, content,
                tags_json, provenance_origin, provenance_reference, confidence, importance,
                created_at_ms, expires_at_ms, status, submitted_at_ms, reviewed_at_ms,
                reviewer_id, rejection_reason, version, consolidation_sources_json
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12,
                ?13, ?14, 'pending', ?15, NULL, NULL, NULL, 1, ?16
            )
            "#,
        )
        .bind(candidate.id.as_str())
        .bind(candidate.memory.id.as_str())
        .bind(namespace_kind)
        .bind(agent_id)
        .bind(memory_kind_to_db(candidate.memory.kind))
        .bind(candidate.memory.title.as_deref())
        .bind(&candidate.memory.content)
        .bind(tags_json)
        .bind(memory_origin_to_db(candidate.memory.provenance.origin))
        .bind(candidate.memory.provenance.reference.as_deref())
        .bind(i64::from(candidate.memory.confidence))
        .bind(i64::from(candidate.memory.importance))
        .bind(candidate.memory.created_at_ms)
        .bind(candidate.memory.expires_at_ms)
        .bind(candidate.submitted_at_ms)
        .bind(consolidation_sources_json)
        .execute(&mut *transaction)
        .await
        .context("memory review candidate already exists or violates SQLite constraints")?;

        transaction
            .commit()
            .await
            .context("failed to commit memory review submission")?;
        Ok(candidate)
    }

    async fn get_memory_review(&self, id: MemoryReviewId) -> Result<Option<MemoryReviewCandidate>> {
        let row = sqlx::query(&format!(
            "SELECT {MEMORY_REVIEW_COLUMNS} FROM memory_review_candidates WHERE candidate_id = ?1"
        ))
        .bind(id.as_str())
        .fetch_optional(&self.pool)
        .await
        .context("failed to read memory review candidate")?;
        row.map(memory_review_candidate_from_row).transpose()
    }

    async fn list_memory_reviews(
        &self,
        query: MemoryReviewListQuery,
    ) -> Result<Vec<MemoryReviewCandidate>> {
        query.validate()?;
        let status = query.status.unwrap_or(MemoryReviewStatus::Pending);
        let rows = sqlx::query(&format!(
            "SELECT {MEMORY_REVIEW_COLUMNS} FROM memory_review_candidates
             WHERE status = ?1
             ORDER BY submitted_at_ms ASC, candidate_id ASC
             LIMIT ?2"
        ))
        .bind(status.as_db_str())
        .bind(i64::from(query.limit))
        .fetch_all(&self.pool)
        .await
        .context("failed to list memory review candidates")?;
        rows.into_iter()
            .map(memory_review_candidate_from_row)
            .collect()
    }

    async fn approve_memory_review(
        &self,
        request: ApproveMemoryReviewRequest,
    ) -> Result<MemoryReviewDecision> {
        request.validate()?;
        let expected_version = i64::try_from(request.expected_version)
            .context("memory review expected version exceeds SQLite integer range")?;
        if expected_version == i64::MAX {
            bail!("memory review version cannot be incremented beyond SQLite integer range");
        }

        let mut transaction = self.pool.begin().await?;
        reserve_memory_review_writer(&mut transaction, &request.id).await?;
        let row = sqlx::query(&format!(
            "SELECT {MEMORY_REVIEW_COLUMNS} FROM memory_review_candidates WHERE candidate_id = ?1"
        ))
        .bind(request.id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to read memory review candidate before approval")?
        .with_context(|| format!("memory review '{}' does not exist", request.id))?;
        let candidate = memory_review_candidate_from_row(row)?;

        if candidate.status == MemoryReviewStatus::Approved {
            if candidate.reviewer_id.as_deref() != Some(request.reviewer_id.as_str())
                || candidate.reviewed_at_ms != Some(request.reviewed_at_ms)
            {
                bail!(
                    "memory review '{}' was already approved with different decision metadata",
                    request.id
                );
            }
            let memory_row = sqlx::query(&format!(
                "SELECT {MEMORY_COLUMNS} FROM memories WHERE memory_id = ?1"
            ))
            .bind(candidate.memory.id.as_str())
            .fetch_optional(&mut *transaction)
            .await
            .context("failed to read approved memory on review retry")?
            .with_context(|| "approved memory is missing")?;
            let tags =
                memory_tags_for_id_tx(&mut transaction, candidate.memory.id.as_str()).await?;
            let approved_memory = memory_from_row(memory_row, tags)?;
            let decision = MemoryReviewDecision {
                candidate,
                approved_memory: Some(approved_memory),
            };
            decision.validate()?;
            transaction.commit().await?;
            return Ok(decision);
        }
        if candidate.status != MemoryReviewStatus::Pending {
            bail!("rejected memory review cannot be approved");
        }
        if candidate.version != request.expected_version {
            bail!(
                "memory review '{}' version conflict: expected {}, current {}",
                request.id,
                request.expected_version,
                candidate.version
            );
        }
        if request.reviewed_at_ms < candidate.submitted_at_ms {
            bail!("memory review decision timestamp precedes candidate submission");
        }
        validate_consolidation_sources_tx(&mut transaction, &candidate, request.reviewed_at_ms)
            .await?;

        let (namespace_kind, agent_id) = memory_namespace_to_db(&candidate.memory.namespace)?;
        sqlx::query(
            r#"
            INSERT INTO memories (
                memory_id, namespace_kind, agent_id, kind, title, content,
                provenance_origin, provenance_reference, confidence, importance,
                status, created_at_ms, updated_at_ms, expires_at_ms, version
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'active', ?11, ?11, ?12, 1)
            "#,
        )
        .bind(candidate.memory.id.as_str())
        .bind(namespace_kind)
        .bind(agent_id)
        .bind(memory_kind_to_db(candidate.memory.kind))
        .bind(candidate.memory.title.as_deref())
        .bind(&candidate.memory.content)
        .bind(memory_origin_to_db(candidate.memory.provenance.origin))
        .bind(candidate.memory.provenance.reference.as_deref())
        .bind(i64::from(candidate.memory.confidence))
        .bind(i64::from(candidate.memory.importance))
        .bind(candidate.memory.created_at_ms)
        .bind(candidate.memory.expires_at_ms)
        .execute(&mut *transaction)
        .await
        .context("approved memory ID already exists or memory fields violate SQLite constraints")?;
        insert_memory_tags(
            &mut transaction,
            candidate.memory.id.as_str(),
            &candidate.memory.tags,
        )
        .await?;
        apply_consolidation_sources_tx(&mut transaction, &candidate, request.reviewed_at_ms)
            .await?;

        let updated = sqlx::query(
            "UPDATE memory_review_candidates
             SET status = 'approved', reviewed_at_ms = ?3, reviewer_id = ?4, version = 2
             WHERE candidate_id = ?1 AND version = ?2 AND status = 'pending'",
        )
        .bind(candidate.id.as_str())
        .bind(expected_version)
        .bind(request.reviewed_at_ms)
        .bind(&request.reviewer_id)
        .execute(&mut *transaction)
        .await
        .context("failed to mark memory review as approved")?;
        if updated.rows_affected() != 1 {
            bail!("memory review changed while approval was being committed");
        }

        let candidate_row = sqlx::query(&format!(
            "SELECT {MEMORY_REVIEW_COLUMNS} FROM memory_review_candidates WHERE candidate_id = ?1"
        ))
        .bind(candidate.id.as_str())
        .fetch_one(&mut *transaction)
        .await
        .context("approved memory review disappeared before commit")?;
        let approved_candidate = memory_review_candidate_from_row(candidate_row)?;

        let memory_row = sqlx::query(&format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE memory_id = ?1"
        ))
        .bind(candidate.memory.id.as_str())
        .fetch_one(&mut *transaction)
        .await
        .context("approved memory disappeared before commit")?;
        let tags = memory_tags_for_id_tx(&mut transaction, candidate.memory.id.as_str()).await?;
        let approved_memory = memory_from_row(memory_row, tags)?;

        let decision = MemoryReviewDecision {
            candidate: approved_candidate,
            approved_memory: Some(approved_memory),
        };
        decision.validate()?;
        transaction
            .commit()
            .await
            .context("failed to commit memory approval")?;
        Ok(decision)
    }

    async fn reject_memory_review(
        &self,
        request: RejectMemoryReviewRequest,
    ) -> Result<MemoryReviewDecision> {
        request.validate()?;
        let expected_version = i64::try_from(request.expected_version)
            .context("memory review expected version exceeds SQLite integer range")?;
        if expected_version == i64::MAX {
            bail!("memory review version cannot be incremented beyond SQLite integer range");
        }

        let mut transaction = self.pool.begin().await?;
        reserve_memory_review_writer(&mut transaction, &request.id).await?;
        let row = sqlx::query(&format!(
            "SELECT {MEMORY_REVIEW_COLUMNS} FROM memory_review_candidates WHERE candidate_id = ?1"
        ))
        .bind(request.id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to read memory review candidate before rejection")?
        .with_context(|| format!("memory review '{}' does not exist", request.id))?;
        let candidate = memory_review_candidate_from_row(row)?;

        if candidate.status == MemoryReviewStatus::Rejected {
            if candidate.reviewer_id.as_deref() != Some(request.reviewer_id.as_str())
                || candidate.reviewed_at_ms != Some(request.reviewed_at_ms)
                || candidate.rejection_reason.as_deref() != Some(request.reason.as_str())
            {
                bail!(
                    "memory review '{}' was already rejected with different decision metadata",
                    request.id
                );
            }
            let decision = MemoryReviewDecision {
                candidate,
                approved_memory: None,
            };
            decision.validate()?;
            transaction.commit().await?;
            return Ok(decision);
        }
        if candidate.status != MemoryReviewStatus::Pending {
            bail!("approved memory review cannot be rejected");
        }
        if candidate.version != request.expected_version {
            bail!(
                "memory review '{}' version conflict: expected {}, current {}",
                request.id,
                request.expected_version,
                candidate.version
            );
        }
        if request.reviewed_at_ms < candidate.submitted_at_ms {
            bail!("memory review decision timestamp precedes candidate submission");
        }

        let updated = sqlx::query(
            "UPDATE memory_review_candidates
             SET status = 'rejected', reviewed_at_ms = ?3, reviewer_id = ?4,
                 rejection_reason = ?5, version = 2
             WHERE candidate_id = ?1 AND version = ?2 AND status = 'pending'",
        )
        .bind(candidate.id.as_str())
        .bind(expected_version)
        .bind(request.reviewed_at_ms)
        .bind(&request.reviewer_id)
        .bind(&request.reason)
        .execute(&mut *transaction)
        .await
        .context("failed to mark memory review as rejected")?;
        if updated.rows_affected() != 1 {
            bail!("memory review changed while rejection was being committed");
        }

        let candidate_row = sqlx::query(&format!(
            "SELECT {MEMORY_REVIEW_COLUMNS} FROM memory_review_candidates WHERE candidate_id = ?1"
        ))
        .bind(candidate.id.as_str())
        .fetch_one(&mut *transaction)
        .await
        .context("rejected memory review disappeared before commit")?;
        let rejected_candidate = memory_review_candidate_from_row(candidate_row)?;
        let decision = MemoryReviewDecision {
            candidate: rejected_candidate,
            approved_memory: None,
        };
        decision.validate()?;
        transaction
            .commit()
            .await
            .context("failed to commit memory rejection")?;
        Ok(decision)
    }
}

#[async_trait::async_trait]
impl MemoryVectorStore for SqliteSessionStore {
    async fn upsert_memory_embedding(&self, embedding: MemoryEmbedding) -> Result<MemoryEmbedding> {
        embedding.validate()?;
        let vector_blob = encode_embedding_vector(&embedding.vector);
        let mut transaction = self.pool.begin().await?;

        let memory = sqlx::query("SELECT content, status FROM memories WHERE memory_id = ?1")
            .bind(embedding.memory_id.as_str())
            .fetch_optional(&mut *transaction)
            .await
            .context("failed to verify memory before embedding upsert")?
            .with_context(|| format!("memory '{}' does not exist", embedding.memory_id))?;
        let content: String = memory.try_get("content")?;
        let status: String = memory.try_get("status")?;
        if status != "active" {
            bail!("archived memories cannot receive embeddings");
        }
        if memory_content_sha256(&content) != embedding.source_content_sha256 {
            bail!("memory content changed after embedding generation; refusing stale vector");
        }

        let result = sqlx::query(
            r#"
            INSERT INTO memory_embeddings (
                memory_id, provider_id, model_id, space_id, dimensions,
                vector_blob, source_content_sha256, indexed_at_ms
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
            ON CONFLICT(memory_id, provider_id, model_id, space_id)
            DO UPDATE SET
                vector_blob = excluded.vector_blob,
                source_content_sha256 = excluded.source_content_sha256,
                indexed_at_ms = excluded.indexed_at_ms
            WHERE memory_embeddings.dimensions = excluded.dimensions
            "#,
        )
        .bind(embedding.memory_id.as_str())
        .bind(&embedding.model.provider_id)
        .bind(&embedding.model.model_id)
        .bind(&embedding.model.space_id)
        .bind(i64::try_from(embedding.model.dimensions)?)
        .bind(vector_blob)
        .bind(&embedding.source_content_sha256)
        .bind(embedding.indexed_at_ms)
        .execute(&mut *transaction)
        .await
        .context("failed to persist memory embedding")?;

        if result.rows_affected() != 1 {
            bail!("embedding dimensions changed within an existing vector space");
        }
        transaction
            .commit()
            .await
            .context("failed to commit memory embedding")?;
        Ok(embedding)
    }

    async fn get_memory_embedding(
        &self,
        memory_id: MemoryId,
        model: EmbeddingModel,
    ) -> Result<Option<MemoryEmbedding>> {
        model.validate()?;
        let row = sqlx::query(
            r#"
            SELECT
                e.memory_id, e.provider_id, e.model_id, e.space_id, e.dimensions,
                e.vector_blob, e.source_content_sha256, e.indexed_at_ms,
                m.content AS memory_content, m.status AS memory_status
            FROM memory_embeddings AS e
            INNER JOIN memories AS m ON m.memory_id = e.memory_id
            WHERE e.memory_id = ?1
              AND e.provider_id = ?2
              AND e.model_id = ?3
              AND e.space_id = ?4
              AND e.dimensions = ?5
            "#,
        )
        .bind(memory_id.as_str())
        .bind(&model.provider_id)
        .bind(&model.model_id)
        .bind(&model.space_id)
        .bind(i64::try_from(model.dimensions)?)
        .fetch_optional(&self.pool)
        .await
        .context("failed to read memory embedding")?;
        let Some(row) = row else {
            return Ok(None);
        };

        let status: String = row.try_get("memory_status")?;
        let content: String = row.try_get("memory_content")?;
        let digest: String = row.try_get("source_content_sha256")?;
        if status != "active" || digest != memory_content_sha256(&content) {
            return Ok(None);
        }

        Ok(Some(memory_embedding_from_row(row)?))
    }

    async fn search_memory_embeddings(
        &self,
        query: MemoryVectorSearchQuery,
    ) -> Result<Vec<MemoryVectorSearchResult>> {
        query.validate()?;
        let mut transaction = self.pool.begin().await?;
        let mut builder = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            r#"
            SELECT
                m.memory_id AS memory_id,
                m.namespace_kind AS namespace_kind,
                m.agent_id AS agent_id,
                m.kind AS kind,
                m.title AS title,
                m.content AS content,
                m.provenance_origin AS provenance_origin,
                m.provenance_reference AS provenance_reference,
                m.confidence AS confidence,
                m.importance AS importance,
                m.status AS status,
                m.created_at_ms AS created_at_ms,
                m.updated_at_ms AS updated_at_ms,
                m.expires_at_ms AS expires_at_ms,
                m.version AS version,
                e.dimensions AS embedding_dimensions,
                e.vector_blob AS embedding_vector_blob,
                e.source_content_sha256 AS embedding_source_content_sha256
            FROM memories AS m
            INNER JOIN memory_embeddings AS e ON e.memory_id = m.memory_id
            WHERE m.status = 'active'
              AND (m.expires_at_ms IS NULL OR m.expires_at_ms > 
            "#,
        );
        builder.push_bind(query.as_of_ms);
        builder.push(
            " )
              AND e.provider_id = ",
        );
        builder
            .push_bind(&query.model.provider_id)
            .push(" AND e.model_id = ")
            .push_bind(&query.model.model_id)
            .push(" AND e.space_id = ")
            .push_bind(&query.model.space_id)
            .push(" AND e.dimensions = ")
            .push_bind(i64::try_from(query.model.dimensions)?);

        match &query.scope {
            MemorySearchScope::Shared => {
                builder.push(" AND m.namespace_kind = 'shared'");
            }
            MemorySearchScope::Agent {
                agent_id,
                include_shared: false,
            } => {
                builder
                    .push(" AND m.namespace_kind = 'agent' AND m.agent_id = ")
                    .push_bind(agent_id);
            }
            MemorySearchScope::Agent {
                agent_id,
                include_shared: true,
            } => {
                builder
                    .push(
                        " AND (m.namespace_kind = 'shared' OR
                        (m.namespace_kind = 'agent' AND m.agent_id = ",
                    )
                    .push_bind(agent_id)
                    .push("))");
            }
        }

        if let Some(min_importance) = query.min_importance {
            builder
                .push(" AND m.importance >= ")
                .push_bind(i64::from(min_importance));
        }

        let rows = builder
            .build()
            .fetch_all(&mut *transaction)
            .await
            .context("failed to search memory embeddings")?;
        if rows.is_empty() {
            transaction.commit().await?;
            return Ok(Vec::new());
        }

        let memory_ids = rows
            .iter()
            .map(|row| row.try_get::<String, _>("memory_id"))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let mut tags_by_memory = memory_tags_for_ids_tx(&mut transaction, &memory_ids).await?;

        let mut results = Vec::with_capacity(rows.len());
        for row in rows {
            let memory_id: String = row.try_get("memory_id")?;
            let dimensions: i64 = row.try_get("embedding_dimensions")?;
            let vector_blob: Vec<u8> = row.try_get("embedding_vector_blob")?;
            let source_digest: String = row.try_get("embedding_source_content_sha256")?;
            let tags = tags_by_memory.remove(&memory_id).unwrap_or_default();
            let memory = memory_from_row(row, tags)?;

            // A memory update invalidates the previous embedding until it is
            // explicitly regenerated and upserted for the current content.
            if source_digest != memory_content_sha256(&memory.content) {
                continue;
            }

            let vector = decode_embedding_vector(&vector_blob, dimensions, &query.model)?;
            let similarity = cosine_similarity(&query.model, &query.query_vector, &vector)?;
            let result = MemoryVectorSearchResult { memory, similarity };
            result.validate()?;
            results.push(result);
        }

        sort_memory_vector_search_results(&mut results);
        results.truncate(query.limit as usize);
        transaction
            .commit()
            .await
            .context("failed to finish memory vector search transaction")?;
        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_core::{
        FinishReason, MemoryConsolidationPlan, MemoryDeduplicationEngine,
        MemoryDeduplicationPolicy, MemoryDeduplicationRequest, ModelToolCall, ModelToolResult,
        TokenUsage, MAX_PAGE_SIZE,
    };
    use std::sync::Arc;
    use tempfile::TempDir;

    async fn open_store(directory: &TempDir) -> SqliteSessionStore {
        SqliteSessionStore::open(SqliteStoreOptions::new(
            directory.path().join("sessions.sqlite"),
        ))
        .await
        .unwrap()
    }

    fn memory_maintenance_schedule(
        id: &str,
        next_run_at_ms: i64,
        max_attempts: u32,
    ) -> MemoryMaintenanceSchedule {
        MemoryMaintenanceSchedule {
            id: MemoryMaintenanceScheduleId::new(id).unwrap(),
            enabled: true,
            interval_ms: 86_400_000,
            batch_size: 2,
            max_candidates_per_memory: 20,
            max_sources_per_plan: 5,
            lease_ttl_ms: 10_000,
            max_attempts,
            next_run_at_ms,
            created_at_ms: 1_000,
            version: 1,
        }
    }

    fn approval_record(
        approval_id: &str,
        call_id: &str,
        input: serde_json::Value,
        requested_at_ms: u64,
        expires_at_ms: u64,
    ) -> ToolApprovalRecord {
        ToolApprovalRecord {
            id: ToolApprovalId::new(approval_id).unwrap(),
            call_id: ToolCallId::new(call_id).unwrap(),
            tool_id: ToolId::new("payments.capture").unwrap(),
            tool_name: "Payment capture".into(),
            summary: "Capture invoice INV-42 for 2500 cents".into(),
            agent_id: "assistant".into(),
            session_id: None,
            input_sha256: astra_core::tool_input_sha256(&input).unwrap(),
            status: ToolApprovalStatus::Pending,
            requested_at_ms,
            expires_at_ms,
            updated_at_ms: requested_at_ms,
            decision: None,
            approver_id: None,
            decided_at_ms: None,
            consumed_at_ms: None,
        }
    }

    fn consume_approval_request(
        approval_id: &str,
        call_id: &str,
        input: serde_json::Value,
        consumed_at_ms: u64,
    ) -> ConsumeToolApprovalRequest {
        ConsumeToolApprovalRequest {
            approval_id: ToolApprovalId::new(approval_id).unwrap(),
            call_id: ToolCallId::new(call_id).unwrap(),
            tool_id: ToolId::new("payments.capture").unwrap(),
            agent_id: "assistant".into(),
            session_id: None,
            input_sha256: astra_core::tool_input_sha256(&input).unwrap(),
            consumed_at_ms,
        }
    }

    struct MemoryFixture<'a> {
        id: &'a str,
        namespace: MemoryNamespace,
        kind: MemoryKind,
        title: &'a str,
        content: &'a str,
        tags: &'a [&'a str],
        created_at_ms: i64,
        expires_at_ms: Option<i64>,
    }

    fn new_memory(input: MemoryFixture<'_>) -> NewMemory {
        NewMemory {
            id: MemoryId::new(input.id).unwrap(),
            namespace: input.namespace,
            kind: input.kind,
            title: Some(input.title.into()),
            content: input.content.into(),
            tags: input.tags.iter().map(|tag| (*tag).to_owned()).collect(),
            provenance: MemoryProvenance {
                origin: MemoryOrigin::Imported,
                reference: Some(format!("import:{}", input.id)),
            },
            confidence: 90,
            importance: 4,
            created_at_ms: input.created_at_ms,
            expires_at_ms: input.expires_at_ms,
        }
    }

    fn submit_memory_review(
        candidate_id: &str,
        memory_id: &str,
        content: &str,
    ) -> SubmitMemoryReviewRequest {
        SubmitMemoryReviewRequest {
            id: MemoryReviewId::new(candidate_id).unwrap(),
            memory: new_memory(MemoryFixture {
                id: memory_id,
                namespace: MemoryNamespace::Shared,
                kind: MemoryKind::Fact,
                title: "Review candidate",
                content,
                tags: &["candidate", "review"],
                created_at_ms: 1_000,
                expires_at_ms: None,
            }),
            consolidation_sources: Vec::new(),
            submitted_at_ms: 1_500,
        }
    }

    fn consolidation_plan(
        proposed_memory: NewMemory,
        sources: Vec<MemoryRecord>,
        generated_at_ms: i64,
    ) -> MemoryConsolidationPlan {
        let source_ids = sources
            .iter()
            .map(|memory| memory.id.clone())
            .collect::<Vec<_>>();
        let report = MemoryDeduplicationEngine::analyze(MemoryDeduplicationRequest {
            proposed_memory,
            candidates: sources,
            semantic_matches: Vec::new(),
            as_of_ms: generated_at_ms,
            policy: MemoryDeduplicationPolicy::default(),
        })
        .unwrap();
        report
            .build_consolidation_plan(&source_ids, generated_at_ms)
            .unwrap()
    }

    fn embedding_model() -> EmbeddingModel {
        EmbeddingModel {
            provider_id: "local-test".into(),
            model_id: "tiny-embedding-v1".into(),
            space_id: "local-test/tiny-embedding-v1".into(),
            dimensions: 3,
        }
    }

    fn memory_embedding(
        memory: &MemoryRecord,
        values: Vec<f32>,
        indexed_at_ms: i64,
    ) -> MemoryEmbedding {
        MemoryEmbedding::new(
            memory,
            embedding_model(),
            EmbeddingVector::new(values).unwrap(),
            indexed_at_ms,
        )
        .unwrap()
    }

    fn memory_relation(
        id: &str,
        source_id: &str,
        target_id: &str,
        kind: MemoryRelationKind,
        created_at_ms: i64,
    ) -> NewMemoryRelation {
        NewMemoryRelation {
            id: MemoryRelationId::new(id).unwrap(),
            source_id: MemoryId::new(source_id).unwrap(),
            target_id: MemoryId::new(target_id).unwrap(),
            kind,
            created_at_ms,
        }
    }

    fn memory_vector_query(
        scope: MemorySearchScope,
        query_values: Vec<f32>,
        as_of_ms: i64,
    ) -> MemoryVectorSearchQuery {
        MemoryVectorSearchQuery {
            scope,
            model: embedding_model(),
            query_vector: EmbeddingVector::new(query_values).unwrap(),
            as_of_ms,
            min_importance: None,
            limit: 50,
        }
    }

    fn memory_query(scope: MemorySearchScope, text: Option<&str>) -> MemorySearchQuery {
        MemorySearchQuery {
            scope,
            text: text.map(str::to_owned),
            kinds: Vec::new(),
            tags: Vec::new(),
            min_importance: None,
            as_of_ms: 2_000,
            limit: 50,
        }
    }

    fn new_session(id: &str) -> NewSession {
        NewSession {
            id: SessionId::new(id).unwrap(),
            agent_id: "assistant".into(),
            title: Some("Persistent test".into()),
            created_at_ms: 1_000,
        }
    }

    fn user_message(id: &str, session_id: &str, content: &str) -> NewConversationMessage {
        NewConversationMessage {
            id: MessageId::new(id).unwrap(),
            session_id: SessionId::new(session_id).unwrap(),
            role: ConversationRole::User,
            content: content.into(),
            created_at_ms: 1_100,
            execution: None,
        }
    }

    fn begin_turn_request(
        turn_id: &str,
        session_id: &str,
        message_id: &str,
        content: &str,
    ) -> BeginTurnRequest {
        BeginTurnRequest {
            id: TurnId::new(turn_id).unwrap(),
            session_id: SessionId::new(session_id).unwrap(),
            agent_id: "assistant".into(),
            user_message: user_message(message_id, session_id, content),
        }
    }

    fn assistant_message(id: &str, session_id: &str, content: &str) -> NewConversationMessage {
        NewConversationMessage {
            id: MessageId::new(id).unwrap(),
            session_id: SessionId::new(session_id).unwrap(),
            role: ConversationRole::Assistant,
            content: content.into(),
            created_at_ms: 1_200,
            execution: Some(AssistantExecutionMetadata {
                provider_id: "mock".into(),
                model_id: "mock-model".into(),
                finish_reason: FinishReason::Stop,
                usage: Some(TokenUsage {
                    input_tokens: 10,
                    output_tokens: 4,
                }),
            }),
        }
    }

    async fn create_v1_database(
        path: &std::path::Path,
        conflicting_turn_table: bool,
    ) -> SqlitePool {
        let connect_options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(connect_options)
            .await
            .unwrap();

        sqlx::query(
            r#"
            CREATE TABLE sessions (
                id TEXT PRIMARY KEY NOT NULL,
                agent_id TEXT NOT NULL CHECK(length(trim(agent_id)) > 0),
                title TEXT CHECK(title IS NULL OR length(title) <= 200),
                status TEXT NOT NULL CHECK(status IN ('active', 'archived')),
                created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0),
                updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms >= created_at_ms),
                version INTEGER NOT NULL CHECK(version > 0)
            )
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "CREATE INDEX idx_sessions_agent_status_created
             ON sessions(agent_id, status, created_at_ms, id)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            r#"
            CREATE TABLE conversation_messages (
                id TEXT PRIMARY KEY NOT NULL,
                session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
                sequence INTEGER NOT NULL CHECK(sequence > 0),
                role TEXT NOT NULL CHECK(role IN ('user', 'assistant')),
                content TEXT NOT NULL CHECK(length(trim(content)) > 0),
                created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0),
                execution_json TEXT,
                UNIQUE(session_id, sequence),
                CHECK(role = 'assistant' OR execution_json IS NULL)
            )
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "CREATE INDEX idx_messages_session_sequence
             ON conversation_messages(session_id, sequence)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO sessions
             (id, agent_id, title, status, created_at_ms, updated_at_ms, version)
             VALUES ('legacy-session', 'assistant', 'Legacy', 'active', 1000, 1100, 2)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO conversation_messages
             (id, session_id, sequence, role, content, created_at_ms, execution_json)
             VALUES (
                 'legacy-message', 'legacy-session', 1, 'user',
                 'kept across migration', 1100, NULL
             )",
        )
        .execute(&pool)
        .await
        .unwrap();
        if conflicting_turn_table {
            sqlx::query("CREATE TABLE conversation_turns (conflict_marker TEXT)")
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::query("PRAGMA user_version = 1")
            .execute(&pool)
            .await
            .unwrap();

        pool
    }

    #[tokio::test]
    async fn memory_search_matches_unicode_case_insensitively() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        MemoryStore::create_memory(
            &store,
            new_memory(MemoryFixture {
                id: "memory-unicode",
                namespace: MemoryNamespace::Shared,
                kind: MemoryKind::Fact,
                title: "Économie française",
                content: "Une note sur l’architecture.",
                tags: &["français"],
                created_at_ms: 1_000,
                expires_at_ms: None,
            }),
        )
        .await
        .unwrap();

        let results = MemoryStore::search_memories(
            &store,
            memory_query(MemorySearchScope::Shared, Some("économie")),
        )
        .await
        .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].memory.id.as_str(), "memory-unicode");
        store.close().await;
    }

    #[tokio::test]
    async fn memory_search_uses_stable_id_tiebreak_before_applying_limit() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        for id in ["tie-c", "tie-b", "tie-a"] {
            MemoryStore::create_memory(
                &store,
                new_memory(MemoryFixture {
                    id,
                    namespace: MemoryNamespace::Shared,
                    kind: MemoryKind::Fact,
                    title: "Common title",
                    content: "Common search content.",
                    tags: &["common"],
                    created_at_ms: 1_000,
                    expires_at_ms: None,
                }),
            )
            .await
            .unwrap();
        }

        let mut search = memory_query(MemorySearchScope::Shared, Some("common"));
        search.limit = 2;
        let results = MemoryStore::search_memories(&store, search).await.unwrap();
        assert_eq!(
            results
                .iter()
                .map(|item| item.memory.id.as_str())
                .collect::<Vec<_>>(),
            vec!["tie-a", "tie-b"]
        );
        store.close().await;
    }

    #[tokio::test]
    async fn pending_review_is_hidden_until_atomic_approval_and_retry_is_idempotent() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let candidate = MemoryReviewStore::submit_memory_review(
            &store,
            submit_memory_review(
                "review-approved",
                "review-memory-approved",
                "This candidate is reviewable and should stay hidden.",
            ),
        )
        .await
        .unwrap();
        assert_eq!(candidate.status, MemoryReviewStatus::Pending);
        assert_eq!(candidate.version, 1);

        let before_approval =
            MemoryStore::get_memory(&store, MemoryId::new("review-memory-approved").unwrap())
                .await
                .unwrap();
        assert!(before_approval.is_none());
        let lexical_before = MemoryStore::search_memories(
            &store,
            memory_query(MemorySearchScope::Shared, Some("reviewable")),
        )
        .await
        .unwrap();
        assert!(lexical_before.is_empty());
        let pending = MemoryReviewStore::list_memory_reviews(
            &store,
            MemoryReviewListQuery {
                status: None,
                limit: 20,
            },
        )
        .await
        .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id.as_str(), "review-approved");

        store.close().await;
        let store = open_store(&directory).await;
        let reopened_candidate = MemoryReviewStore::get_memory_review(
            &store,
            MemoryReviewId::new("review-approved").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(reopened_candidate, candidate);
        let before_approval_memory =
            MemoryStore::get_memory(&store, MemoryId::new("review-memory-approved").unwrap())
                .await
                .unwrap();
        assert!(before_approval_memory.is_none());

        let request = ApproveMemoryReviewRequest {
            id: MemoryReviewId::new("review-approved").unwrap(),
            expected_version: 1,
            reviewer_id: "human-reviewer-1".into(),
            reviewed_at_ms: 2_000,
        };
        let approved = MemoryReviewStore::approve_memory_review(&store, request.clone())
            .await
            .unwrap();
        approved.validate().unwrap();
        assert_eq!(approved.candidate.status, MemoryReviewStatus::Approved);
        assert_eq!(approved.candidate.version, 2);
        let active = approved.approved_memory.clone().unwrap();
        assert_eq!(active.status, MemoryStatus::Active);
        assert_eq!(active.id.as_str(), "review-memory-approved");

        let saved = MemoryStore::get_memory(&store, active.id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved, active);
        let pending_after = MemoryReviewStore::list_memory_reviews(
            &store,
            MemoryReviewListQuery {
                status: None,
                limit: 20,
            },
        )
        .await
        .unwrap();
        assert!(pending_after.is_empty());
        let approved_list = MemoryReviewStore::list_memory_reviews(
            &store,
            MemoryReviewListQuery {
                status: Some(MemoryReviewStatus::Approved),
                limit: 20,
            },
        )
        .await
        .unwrap();
        assert_eq!(approved_list.len(), 1);
        assert_eq!(approved_list[0], approved.candidate);

        let retry = MemoryReviewStore::approve_memory_review(&store, request.clone())
            .await
            .unwrap();
        assert_eq!(retry, approved);

        let archived = MemoryStore::archive_memory(
            &store,
            ArchiveMemoryRequest {
                id: active.id.clone(),
                expected_version: active.version,
                archived_at_ms: 2_500,
            },
        )
        .await
        .unwrap();
        assert_eq!(archived.status, MemoryStatus::Archived);
        let retry_after_archive = MemoryReviewStore::approve_memory_review(&store, request)
            .await
            .unwrap();
        assert_eq!(
            retry_after_archive.candidate.status,
            MemoryReviewStatus::Approved
        );
        assert_eq!(
            retry_after_archive.approved_memory.unwrap().status,
            MemoryStatus::Archived
        );
        store.close().await;
    }

    #[tokio::test]
    async fn rejected_review_never_creates_active_memory_and_preserves_reason() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        MemoryReviewStore::submit_memory_review(
            &store,
            submit_memory_review(
                "review-rejected",
                "review-memory-rejected",
                "This candidate should be rejected.",
            ),
        )
        .await
        .unwrap();

        let request = RejectMemoryReviewRequest {
            id: MemoryReviewId::new("review-rejected").unwrap(),
            expected_version: 1,
            reviewer_id: "human-reviewer-2".into(),
            reviewed_at_ms: 2_100,
            reason: "Source is insufficiently reliable.".into(),
        };
        let rejected = MemoryReviewStore::reject_memory_review(&store, request.clone())
            .await
            .unwrap();
        rejected.validate().unwrap();
        assert_eq!(rejected.candidate.status, MemoryReviewStatus::Rejected);
        assert_eq!(
            rejected.candidate.rejection_reason.as_deref(),
            Some("Source is insufficiently reliable.")
        );
        assert!(rejected.approved_memory.is_none());
        let rejected_memory =
            MemoryStore::get_memory(&store, MemoryId::new("review-memory-rejected").unwrap())
                .await
                .unwrap();
        assert!(rejected_memory.is_none());
        let retry = MemoryReviewStore::reject_memory_review(&store, request)
            .await
            .unwrap();
        assert_eq!(retry, rejected);
        store.close().await;
    }

    #[tokio::test]
    async fn review_version_conflict_keeps_candidate_pending_and_direct_create_cannot_bypass_queue()
    {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        MemoryReviewStore::submit_memory_review(
            &store,
            submit_memory_review(
                "review-conflict",
                "review-memory-conflict",
                "Candidate with an optimistic review version.",
            ),
        )
        .await
        .unwrap();

        let stale_approval = ApproveMemoryReviewRequest {
            id: MemoryReviewId::new("review-conflict").unwrap(),
            expected_version: 2,
            reviewer_id: "human-reviewer-3".into(),
            reviewed_at_ms: 2_000,
        };
        assert!(
            MemoryReviewStore::approve_memory_review(&store, stale_approval)
                .await
                .is_err()
        );

        let direct_create = MemoryStore::create_memory(
            &store,
            new_memory(MemoryFixture {
                id: "review-memory-conflict",
                namespace: MemoryNamespace::Shared,
                kind: MemoryKind::Fact,
                title: "Bypass attempt",
                content: "This direct write must not bypass review.",
                tags: &["candidate"],
                created_at_ms: 1_000,
                expires_at_ms: None,
            }),
        )
        .await;
        assert!(direct_create.is_err());

        let saved = MemoryReviewStore::get_memory_review(
            &store,
            MemoryReviewId::new("review-conflict").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(saved.status, MemoryReviewStatus::Pending);
        assert_eq!(saved.version, 1);
        let conflicted_memory =
            MemoryStore::get_memory(&store, MemoryId::new("review-memory-conflict").unwrap())
                .await
                .unwrap();
        assert!(conflicted_memory.is_none());
        store.close().await;
    }

    #[tokio::test]
    async fn review_submission_is_idempotent_and_only_one_pending_candidate_per_memory() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let request = submit_memory_review(
            "review-unique-1",
            "review-memory-unique",
            "One pending candidate for one memory ID.",
        );
        let first = MemoryReviewStore::submit_memory_review(&store, request.clone())
            .await
            .unwrap();
        let retry = MemoryReviewStore::submit_memory_review(&store, request)
            .await
            .unwrap();
        assert_eq!(retry, first);

        let duplicate = MemoryReviewStore::submit_memory_review(
            &store,
            submit_memory_review(
                "review-unique-2",
                "review-memory-unique",
                "A second review ID cannot create a duplicate pending candidate.",
            ),
        )
        .await;
        assert!(duplicate.is_err());
        store.close().await;
    }

    #[tokio::test]
    async fn consolidation_approval_archives_sources_and_creates_lineage_atomically() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let source_content = "Astra preserves important user preferences and conversation facts.";
        let mut sources = Vec::new();
        for id in ["consolidation-source-a", "consolidation-source-b"] {
            sources.push(
                MemoryStore::create_memory(
                    &store,
                    new_memory(MemoryFixture {
                        id,
                        namespace: MemoryNamespace::Shared,
                        kind: MemoryKind::Fact,
                        title: "User preferences",
                        content: source_content,
                        tags: &["preference", "conversation"],
                        created_at_ms: 1_000,
                        expires_at_ms: None,
                    }),
                )
                .await
                .unwrap(),
            );
        }

        let plan = consolidation_plan(
            new_memory(MemoryFixture {
                id: "consolidated-memory",
                namespace: MemoryNamespace::Shared,
                kind: MemoryKind::Fact,
                title: "Consolidated user preferences",
                content: source_content,
                tags: &["preference", "conversation"],
                created_at_ms: 1_100,
                expires_at_ms: None,
            }),
            sources.clone(),
            2_000,
        );
        let candidate = MemoryReviewStore::submit_memory_review(
            &store,
            SubmitMemoryReviewRequest {
                id: MemoryReviewId::new("review-consolidation-approve").unwrap(),
                memory: plan.proposed_memory,
                consolidation_sources: plan.sources,
                submitted_at_ms: 2_100,
            },
        )
        .await
        .unwrap();

        for source in &sources {
            let unchanged = MemoryStore::get_memory(&store, source.id.clone())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(unchanged.status, MemoryStatus::Active);
            assert_eq!(unchanged.version, source.version);
        }
        assert!(
            MemoryStore::get_memory(&store, MemoryId::new("consolidated-memory").unwrap())
                .await
                .unwrap()
                .is_none()
        );

        let approval = ApproveMemoryReviewRequest {
            id: candidate.id.clone(),
            expected_version: 1,
            reviewer_id: "reviewer-consolidation".into(),
            reviewed_at_ms: 2_500,
        };
        let decision = MemoryReviewStore::approve_memory_review(&store, approval.clone())
            .await
            .unwrap();
        let consolidated = decision.approved_memory.clone().unwrap();
        assert_eq!(decision.candidate.status, MemoryReviewStatus::Approved);
        assert_eq!(consolidated.status, MemoryStatus::Active);

        for source in &sources {
            let archived = MemoryStore::get_memory(&store, source.id.clone())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(archived.status, MemoryStatus::Archived);
            assert_eq!(archived.version, source.version + 1);
            assert_eq!(archived.provenance, source.provenance);
        }

        let lineage = MemoryRelationStore::list_memory_relations(&store, consolidated.id.clone())
            .await
            .unwrap();
        assert_eq!(lineage.len(), 4);
        assert_eq!(
            lineage
                .iter()
                .filter(|relation| relation.kind == MemoryRelationKind::DerivedFrom)
                .count(),
            2
        );
        assert_eq!(
            lineage
                .iter()
                .filter(|relation| relation.kind == MemoryRelationKind::Supersedes)
                .count(),
            2
        );

        let retry = MemoryReviewStore::approve_memory_review(&store, approval)
            .await
            .unwrap();
        assert_eq!(retry.approved_memory, Some(consolidated));
        store.close().await;
    }

    #[tokio::test]
    async fn consolidation_source_version_conflict_rolls_back_every_approval_write() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let source_content = "Both records contain the same consolidation source facts.";
        let mut sources = Vec::new();
        for id in ["consolidation-stable", "consolidation-changed"] {
            sources.push(
                MemoryStore::create_memory(
                    &store,
                    new_memory(MemoryFixture {
                        id,
                        namespace: MemoryNamespace::Shared,
                        kind: MemoryKind::Fact,
                        title: "Consolidation source",
                        content: source_content,
                        tags: &["consolidation"],
                        created_at_ms: 1_000,
                        expires_at_ms: None,
                    }),
                )
                .await
                .unwrap(),
            );
        }
        let plan = consolidation_plan(
            new_memory(MemoryFixture {
                id: "consolidation-rollback",
                namespace: MemoryNamespace::Shared,
                kind: MemoryKind::Fact,
                title: "Replacement",
                content: source_content,
                tags: &["consolidation"],
                created_at_ms: 1_100,
                expires_at_ms: None,
            }),
            sources.clone(),
            2_000,
        );
        let candidate = MemoryReviewStore::submit_memory_review(
            &store,
            SubmitMemoryReviewRequest {
                id: MemoryReviewId::new("review-consolidation-rollback").unwrap(),
                memory: plan.proposed_memory,
                consolidation_sources: plan.sources,
                submitted_at_ms: 2_100,
            },
        )
        .await
        .unwrap();

        MemoryStore::update_memory(
            &store,
            UpdateMemoryRequest {
                id: sources[1].id.clone(),
                expected_version: sources[1].version,
                title: Some("Changed after proposal".into()),
                content: "This source changed after proposal generation.".into(),
                tags: vec!["consolidation".into()],
                confidence: 90,
                importance: 4,
                expires_at_ms: None,
                updated_at_ms: 2_200,
            },
        )
        .await
        .unwrap();

        let result = MemoryReviewStore::approve_memory_review(
            &store,
            ApproveMemoryReviewRequest {
                id: candidate.id.clone(),
                expected_version: 1,
                reviewer_id: "reviewer-consolidation".into(),
                reviewed_at_ms: 2_500,
            },
        )
        .await;
        assert!(result.is_err());

        let saved_candidate = MemoryReviewStore::get_memory_review(&store, candidate.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved_candidate.status, MemoryReviewStatus::Pending);
        assert!(
            MemoryStore::get_memory(&store, MemoryId::new("consolidation-rollback").unwrap())
                .await
                .unwrap()
                .is_none()
        );
        let stable = MemoryStore::get_memory(&store, sources[0].id.clone())
            .await
            .unwrap()
            .unwrap();
        let changed = MemoryStore::get_memory(&store, sources[1].id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stable.status, MemoryStatus::Active);
        assert_eq!(changed.status, MemoryStatus::Active);
        assert_eq!(stable.version, sources[0].version);
        assert_eq!(changed.version, sources[1].version + 1);
        let relations = MemoryRelationStore::list_memory_relations(&store, sources[0].id.clone())
            .await
            .unwrap();
        assert!(relations.is_empty());
        store.close().await;
    }

    #[tokio::test]
    async fn rejecting_consolidation_keeps_all_source_memories_active() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let source_content = "Two source records are being considered for consolidation.";
        let mut sources = Vec::new();
        for id in ["consolidation-reject-a", "consolidation-reject-b"] {
            sources.push(
                MemoryStore::create_memory(
                    &store,
                    new_memory(MemoryFixture {
                        id,
                        namespace: MemoryNamespace::Shared,
                        kind: MemoryKind::Fact,
                        title: "Candidate source",
                        content: source_content,
                        tags: &["review"],
                        created_at_ms: 1_000,
                        expires_at_ms: None,
                    }),
                )
                .await
                .unwrap(),
            );
        }
        let plan = consolidation_plan(
            new_memory(MemoryFixture {
                id: "consolidation-rejected-memory",
                namespace: MemoryNamespace::Shared,
                kind: MemoryKind::Fact,
                title: "Proposed merged memory",
                content: source_content,
                tags: &["review"],
                created_at_ms: 1_100,
                expires_at_ms: None,
            }),
            sources.clone(),
            2_000,
        );
        let candidate = MemoryReviewStore::submit_memory_review(
            &store,
            SubmitMemoryReviewRequest {
                id: MemoryReviewId::new("review-consolidation-rejected").unwrap(),
                memory: plan.proposed_memory,
                consolidation_sources: plan.sources,
                submitted_at_ms: 2_100,
            },
        )
        .await
        .unwrap();

        MemoryReviewStore::reject_memory_review(
            &store,
            RejectMemoryReviewRequest {
                id: candidate.id,
                expected_version: 1,
                reviewer_id: "reviewer-consolidation".into(),
                reviewed_at_ms: 2_500,
                reason: "The proposed merge loses important distinctions.".into(),
            },
        )
        .await
        .unwrap();

        assert!(MemoryStore::get_memory(
            &store,
            MemoryId::new("consolidation-rejected-memory").unwrap(),
        )
        .await
        .unwrap()
        .is_none());
        for source in sources {
            let saved = MemoryStore::get_memory(&store, source.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(saved.status, MemoryStatus::Active);
            assert_eq!(saved.version, 1);
        }
        store.close().await;
    }

    #[tokio::test]
    async fn memory_relations_are_namespace_local_canonical_and_listable_from_both_ends() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        for (id, namespace) in [
            ("relation-a", MemoryNamespace::Shared),
            ("relation-b", MemoryNamespace::Shared),
            ("relation-agent", MemoryNamespace::agent("agent-a").unwrap()),
        ] {
            MemoryStore::create_memory(
                &store,
                new_memory(MemoryFixture {
                    id,
                    namespace,
                    kind: MemoryKind::Fact,
                    title: id,
                    content: "Memory relationship fixture content",
                    tags: &["relation"],
                    created_at_ms: 1_000,
                    expires_at_ms: None,
                }),
            )
            .await
            .unwrap();
        }

        let relation_input = memory_relation(
            "relation-shared",
            "relation-b",
            "relation-a",
            MemoryRelationKind::RelatedTo,
            1_500,
        );
        let created = MemoryRelationStore::create_memory_relation(&store, relation_input.clone())
            .await
            .unwrap();
        assert_eq!(created.source_id.as_str(), "relation-a");
        assert_eq!(created.target_id.as_str(), "relation-b");

        let listed_from_source = MemoryRelationStore::list_memory_relations(
            &store,
            MemoryId::new("relation-a").unwrap(),
        )
        .await
        .unwrap();
        let listed_from_target = MemoryRelationStore::list_memory_relations(
            &store,
            MemoryId::new("relation-b").unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(listed_from_source, vec![created.clone()]);
        assert_eq!(listed_from_target, vec![created.clone()]);

        MemoryStore::archive_memory(
            &store,
            ArchiveMemoryRequest {
                id: MemoryId::new("relation-b").unwrap(),
                expected_version: 1,
                archived_at_ms: 1_800,
            },
        )
        .await
        .unwrap();
        let retried = MemoryRelationStore::create_memory_relation(&store, relation_input)
            .await
            .unwrap();
        assert_eq!(retried, created);

        assert!(MemoryRelationStore::create_memory_relation(
            &store,
            memory_relation(
                "cross-namespace",
                "relation-a",
                "relation-agent",
                MemoryRelationKind::DerivedFrom,
                1_600,
            ),
        )
        .await
        .is_err());

        // Reverse symmetric duplicate is canonicalized to the existing tuple
        // and rejected by the database unique constraint.
        assert!(MemoryRelationStore::create_memory_relation(
            &store,
            memory_relation(
                "relation-reverse",
                "relation-b",
                "relation-a",
                MemoryRelationKind::RelatedTo,
                1_700,
            ),
        )
        .await
        .is_err());
        store.close().await;
    }

    #[tokio::test]
    async fn memory_supersession_archives_target_atomically_and_is_idempotent() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        for id in ["memory-new", "memory-old"] {
            MemoryStore::create_memory(
                &store,
                new_memory(MemoryFixture {
                    id,
                    namespace: MemoryNamespace::Shared,
                    kind: MemoryKind::Fact,
                    title: id,
                    content: "Supersession fixture content",
                    tags: &["history"],
                    created_at_ms: 1_000,
                    expires_at_ms: None,
                }),
            )
            .await
            .unwrap();
        }

        let request = SupersedeMemoryRequest {
            relation_id: MemoryRelationId::new("supersession-1").unwrap(),
            source_id: MemoryId::new("memory-new").unwrap(),
            target_id: MemoryId::new("memory-old").unwrap(),
            expected_target_version: 1,
            superseded_at_ms: 2_000,
        };
        let first = MemoryRelationStore::supersede_memory(&store, request.clone())
            .await
            .unwrap();
        assert_eq!(first.relation.kind, MemoryRelationKind::Supersedes);
        assert_eq!(first.archived_memory.status, MemoryStatus::Archived);
        assert_eq!(first.archived_memory.version, 2);

        let retry = MemoryRelationStore::supersede_memory(&store, request)
            .await
            .unwrap();
        assert_eq!(retry, first);
        let saved_target = MemoryStore::get_memory(&store, MemoryId::new("memory-old").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved_target.status, MemoryStatus::Archived);
        assert_eq!(saved_target.version, 2);
        let source_relations = MemoryRelationStore::list_memory_relations(
            &store,
            MemoryId::new("memory-new").unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(source_relations.len(), 1);
        store.close().await;
    }

    #[tokio::test]
    async fn supersession_version_conflict_rolls_back_relation_and_archive() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        for id in ["new", "old"] {
            MemoryStore::create_memory(
                &store,
                new_memory(MemoryFixture {
                    id,
                    namespace: MemoryNamespace::agent("agent-a").unwrap(),
                    kind: MemoryKind::Fact,
                    title: id,
                    content: "Supersession conflict fixture content",
                    tags: &["supersede"],
                    created_at_ms: 1_000,
                    expires_at_ms: None,
                }),
            )
            .await
            .unwrap();
        }

        let attempt = MemoryRelationStore::supersede_memory(
            &store,
            SupersedeMemoryRequest {
                relation_id: MemoryRelationId::new("conflicted-supersession").unwrap(),
                source_id: MemoryId::new("new").unwrap(),
                target_id: MemoryId::new("old").unwrap(),
                expected_target_version: 7,
                superseded_at_ms: 2_000,
            },
        )
        .await;
        assert!(attempt.is_err());

        let target = MemoryStore::get_memory(&store, MemoryId::new("old").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(target.status, MemoryStatus::Active);
        assert_eq!(target.version, 1);
        let relations =
            MemoryRelationStore::list_memory_relations(&store, MemoryId::new("old").unwrap())
                .await
                .unwrap();
        assert!(relations.is_empty());
        store.close().await;
    }

    #[tokio::test]
    async fn memory_embeddings_survive_reopen_with_exact_model_and_vector_values() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("memory-embeddings.sqlite");
        let options = SqliteStoreOptions::new(path);
        let store = SqliteSessionStore::open(options.clone()).await.unwrap();
        let memory = MemoryStore::create_memory(
            &store,
            new_memory(MemoryFixture {
                id: "vector-memory",
                namespace: MemoryNamespace::Shared,
                kind: MemoryKind::Fact,
                title: "Vector persistence",
                content: "Astra stores memory vectors durably.",
                tags: &["memory", "vector"],
                created_at_ms: 1_000,
                expires_at_ms: None,
            }),
        )
        .await
        .unwrap();
        let embedding = memory_embedding(&memory, vec![0.25, -0.5, 0.75], 1_500);
        let stored = MemoryVectorStore::upsert_memory_embedding(&store, embedding.clone())
            .await
            .unwrap();
        assert_eq!(stored, embedding);

        store.close().await;
        let reopened = SqliteSessionStore::open(options).await.unwrap();
        let loaded = MemoryVectorStore::get_memory_embedding(
            &reopened,
            MemoryId::new("vector-memory").unwrap(),
            embedding_model(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(loaded, embedding);
        assert_eq!(loaded.vector.values(), &[0.25, -0.5, 0.75]);

        let incompatible_model = EmbeddingModel {
            dimensions: 2,
            ..embedding_model()
        };
        let incompatible = MemoryVectorStore::get_memory_embedding(
            &reopened,
            MemoryId::new("vector-memory").unwrap(),
            incompatible_model,
        )
        .await
        .unwrap();
        assert!(incompatible.is_none());
        reopened.close().await;
    }

    #[tokio::test]
    async fn semantic_search_enforces_namespaces_expiry_archive_and_stale_content() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let mut memories = Vec::new();
        for (id, namespace, content, expires_at_ms) in [
            (
                "semantic-shared",
                MemoryNamespace::Shared,
                "Shared semantic memory.",
                None,
            ),
            (
                "semantic-agent-a",
                MemoryNamespace::agent("agent-a").unwrap(),
                "Private semantic memory for agent a.",
                None,
            ),
            (
                "semantic-agent-b",
                MemoryNamespace::agent("agent-b").unwrap(),
                "Private semantic memory for agent b.",
                None,
            ),
            (
                "semantic-expired",
                MemoryNamespace::agent("agent-a").unwrap(),
                "Expired semantic memory.",
                Some(1_500),
            ),
        ] {
            let memory = MemoryStore::create_memory(
                &store,
                new_memory(MemoryFixture {
                    id,
                    namespace,
                    kind: MemoryKind::Fact,
                    title: id,
                    content,
                    tags: &["semantic"],
                    created_at_ms: 1_000,
                    expires_at_ms,
                }),
            )
            .await
            .unwrap();
            memories.push(memory);
        }

        for (index, memory) in memories.iter().enumerate() {
            let vector = match index {
                0 => vec![0.8, 0.6, 0.0],
                1 => vec![1.0, 0.0, 0.0],
                2 => vec![0.0, 1.0, 0.0],
                _ => vec![0.9, 0.1, 0.0],
            };
            MemoryVectorStore::upsert_memory_embedding(
                &store,
                memory_embedding(memory, vector, 1_500),
            )
            .await
            .unwrap();
        }

        let private = MemoryVectorStore::search_memory_embeddings(
            &store,
            memory_vector_query(
                MemorySearchScope::agent("agent-a", false).unwrap(),
                vec![1.0, 0.0, 0.0],
                2_000,
            ),
        )
        .await
        .unwrap();
        assert_eq!(private.len(), 1);
        assert_eq!(private[0].memory.id.as_str(), "semantic-agent-a");

        let with_shared = MemoryVectorStore::search_memory_embeddings(
            &store,
            memory_vector_query(
                MemorySearchScope::agent("agent-a", true).unwrap(),
                vec![1.0, 0.0, 0.0],
                2_000,
            ),
        )
        .await
        .unwrap();
        assert_eq!(with_shared.len(), 2);
        assert_eq!(with_shared[0].memory.id.as_str(), "semantic-agent-a");
        assert_eq!(with_shared[1].memory.id.as_str(), "semantic-shared");
        assert!(with_shared
            .iter()
            .all(|item| item.memory.id.as_str() != "semantic-agent-b"
                && item.memory.id.as_str() != "semantic-expired"));

        // A content update does not delete history silently, but the prior
        // vector is now stale and must not be returned by direct get or search.
        MemoryStore::update_memory(
            &store,
            UpdateMemoryRequest {
                id: MemoryId::new("semantic-agent-a").unwrap(),
                expected_version: 1,
                title: Some("Updated semantic memory".into()),
                content: "The underlying content changed.".into(),
                tags: vec!["semantic".into()],
                confidence: 90,
                importance: 4,
                expires_at_ms: None,
                updated_at_ms: 2_100,
            },
        )
        .await
        .unwrap();
        let stale = MemoryVectorStore::get_memory_embedding(
            &store,
            MemoryId::new("semantic-agent-a").unwrap(),
            embedding_model(),
        )
        .await
        .unwrap();
        assert!(stale.is_none());

        let after_update = MemoryVectorStore::search_memory_embeddings(
            &store,
            memory_vector_query(
                MemorySearchScope::agent("agent-a", true).unwrap(),
                vec![1.0, 0.0, 0.0],
                2_200,
            ),
        )
        .await
        .unwrap();
        assert_eq!(after_update.len(), 1);
        assert_eq!(after_update[0].memory.id.as_str(), "semantic-shared");
        store.close().await;
    }

    #[tokio::test]
    async fn embedding_upsert_rejects_stale_content_and_archived_memories() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let memory = MemoryStore::create_memory(
            &store,
            new_memory(MemoryFixture {
                id: "stale-vector",
                namespace: MemoryNamespace::Shared,
                kind: MemoryKind::Fact,
                title: "Stale vector",
                content: "Original content.",
                tags: &["memory"],
                created_at_ms: 1_000,
                expires_at_ms: None,
            }),
        )
        .await
        .unwrap();
        let embedding = memory_embedding(&memory, vec![1.0, 0.0, 0.0], 1_500);

        MemoryStore::update_memory(
            &store,
            UpdateMemoryRequest {
                id: memory.id.clone(),
                expected_version: 1,
                title: Some("Changed".into()),
                content: "Different content.".into(),
                tags: vec!["memory".into()],
                confidence: 90,
                importance: 4,
                expires_at_ms: None,
                updated_at_ms: 2_000,
            },
        )
        .await
        .unwrap();
        assert!(
            MemoryVectorStore::upsert_memory_embedding(&store, embedding.clone())
                .await
                .is_err()
        );

        let current = MemoryStore::get_memory(&store, memory.id.clone())
            .await
            .unwrap()
            .unwrap();
        MemoryStore::archive_memory(
            &store,
            ArchiveMemoryRequest {
                id: current.id.clone(),
                expected_version: current.version,
                archived_at_ms: 2_500,
            },
        )
        .await
        .unwrap();
        let archived_embedding = memory_embedding(&current, vec![0.0, 1.0, 0.0], 2_600);
        assert!(
            MemoryVectorStore::upsert_memory_embedding(&store, archived_embedding)
                .await
                .is_err()
        );
        store.close().await;
    }

    #[tokio::test]
    async fn memory_records_tags_and_provenance_survive_database_reopen() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("memories.sqlite");
        let options = SqliteStoreOptions::new(path);
        let store = SqliteSessionStore::open(options.clone()).await.unwrap();

        let created = MemoryStore::create_memory(
            &store,
            new_memory(MemoryFixture {
                id: "memory-shared-1",
                namespace: MemoryNamespace::Shared,
                kind: MemoryKind::Fact,
                title: "Astra Runtime",
                content: "Astra owns its own provider-neutral memory engine.",
                tags: &["Project", "Astra"],
                created_at_ms: 1_000,
                expires_at_ms: None,
            }),
        )
        .await
        .unwrap();
        assert_eq!(created.version, 1);
        assert_eq!(created.tags, vec!["astra", "project"]);
        assert_eq!(created.provenance.origin, MemoryOrigin::Imported);
        assert_eq!(
            created.provenance.reference.as_deref(),
            Some("import:memory-shared-1")
        );

        store.close().await;
        let reopened = SqliteSessionStore::open(options).await.unwrap();
        let saved = MemoryStore::get_memory(&reopened, MemoryId::new("memory-shared-1").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved, created);
        reopened.close().await;
    }

    #[tokio::test]
    async fn memory_search_enforces_agent_scope_and_explicit_shared_opt_in() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;

        for (id, namespace, content) in [
            (
                "memory-shared",
                MemoryNamespace::Shared,
                "Astra shared runtime architecture.",
            ),
            (
                "memory-agent-a",
                MemoryNamespace::agent("agent-a").unwrap(),
                "Astra private runtime preference.",
            ),
            (
                "memory-agent-b",
                MemoryNamespace::agent("agent-b").unwrap(),
                "Astra private runtime procedure.",
            ),
        ] {
            MemoryStore::create_memory(
                &store,
                new_memory(MemoryFixture {
                    id,
                    namespace,
                    kind: MemoryKind::Fact,
                    title: "Astra Runtime",
                    content,
                    tags: &["astra", "runtime"],
                    created_at_ms: 1_000,
                    expires_at_ms: None,
                }),
            )
            .await
            .unwrap();
        }

        let private_only = MemoryStore::search_memories(
            &store,
            memory_query(
                MemorySearchScope::agent("agent-a", false).unwrap(),
                Some("runtime"),
            ),
        )
        .await
        .unwrap();
        assert_eq!(private_only.len(), 1);
        assert_eq!(private_only[0].memory.id.as_str(), "memory-agent-a");

        let with_shared = MemoryStore::search_memories(
            &store,
            memory_query(
                MemorySearchScope::agent("agent-a", true).unwrap(),
                Some("runtime"),
            ),
        )
        .await
        .unwrap();
        assert_eq!(with_shared.len(), 2);
        assert!(with_shared
            .iter()
            .any(|item| item.memory.id.as_str() == "memory-shared"));
        assert!(with_shared
            .iter()
            .all(|item| item.memory.id.as_str() != "memory-agent-b"));

        let shared_only = MemoryStore::search_memories(
            &store,
            memory_query(MemorySearchScope::Shared, Some("runtime")),
        )
        .await
        .unwrap();
        assert_eq!(shared_only.len(), 1);
        assert_eq!(shared_only[0].memory.id.as_str(), "memory-shared");
        store.close().await;
    }

    #[tokio::test]
    async fn memory_updates_are_optimistic_and_only_one_concurrent_writer_wins() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        MemoryStore::create_memory(
            &store,
            new_memory(MemoryFixture {
                id: "memory-versioned",
                namespace: MemoryNamespace::Shared,
                kind: MemoryKind::Preference,
                title: "Initial preference",
                content: "Initial memory content.",
                tags: &["initial"],
                created_at_ms: 1_000,
                expires_at_ms: None,
            }),
        )
        .await
        .unwrap();

        let first = MemoryStore::update_memory(
            &store,
            UpdateMemoryRequest {
                id: MemoryId::new("memory-versioned").unwrap(),
                expected_version: 1,
                title: Some("Writer one".into()),
                content: "Writer one content.".into(),
                tags: vec!["writer-one".into()],
                confidence: 95,
                importance: 5,
                expires_at_ms: None,
                updated_at_ms: 2_000,
            },
        );
        let second = MemoryStore::update_memory(
            &store,
            UpdateMemoryRequest {
                id: MemoryId::new("memory-versioned").unwrap(),
                expected_version: 1,
                title: Some("Writer two".into()),
                content: "Writer two content.".into(),
                tags: vec!["writer-two".into()],
                confidence: 85,
                importance: 3,
                expires_at_ms: None,
                updated_at_ms: 2_000,
            },
        );
        let (first, second) = tokio::join!(first, second);
        assert_ne!(first.is_ok(), second.is_ok());

        let saved = MemoryStore::get_memory(&store, MemoryId::new("memory-versioned").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved.version, 2);
        assert!(saved.tags == vec!["writer-one"] || saved.tags == vec!["writer-two"]);
        assert!(saved.content.starts_with("Writer "));
        store.close().await;
    }

    #[tokio::test]
    async fn memory_archive_is_idempotent_and_expired_records_are_not_searchable() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        MemoryStore::create_memory(
            &store,
            new_memory(MemoryFixture {
                id: "memory-temporary",
                namespace: MemoryNamespace::Shared,
                kind: MemoryKind::Note,
                title: "Temporary deployment",
                content: "A temporary deployment note.",
                tags: &["deployment"],
                created_at_ms: 1_000,
                expires_at_ms: Some(1_500),
            }),
        )
        .await
        .unwrap();
        MemoryStore::create_memory(
            &store,
            new_memory(MemoryFixture {
                id: "memory-archive",
                namespace: MemoryNamespace::Shared,
                kind: MemoryKind::Note,
                title: "Archived deployment",
                content: "An archived deployment note.",
                tags: &["deployment"],
                created_at_ms: 1_000,
                expires_at_ms: None,
            }),
        )
        .await
        .unwrap();

        let archive_request = ArchiveMemoryRequest {
            id: MemoryId::new("memory-archive").unwrap(),
            expected_version: 1,
            archived_at_ms: 1_800,
        };
        let archived = MemoryStore::archive_memory(&store, archive_request.clone())
            .await
            .unwrap();
        let repeated = MemoryStore::archive_memory(&store, archive_request)
            .await
            .unwrap();
        assert_eq!(archived, repeated);
        assert_eq!(archived.status, MemoryStatus::Archived);
        assert_eq!(archived.version, 2);

        let results = MemoryStore::search_memories(
            &store,
            memory_query(MemorySearchScope::Shared, Some("deployment")),
        )
        .await
        .unwrap();
        assert!(results.is_empty());
        store.close().await;
    }

    #[tokio::test]
    async fn migrates_v10_database_to_v18_and_preserves_existing_review_candidates() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("v10-to-v11.sqlite");
        let legacy = create_v1_database(&path, false).await;
        let mut transaction = legacy.begin().await.unwrap();
        create_schema_v2(&mut transaction).await.unwrap();
        create_schema_v3(&mut transaction).await.unwrap();
        create_schema_v4(&mut transaction).await.unwrap();
        create_schema_v5(&mut transaction).await.unwrap();
        create_schema_v6(&mut transaction).await.unwrap();
        create_schema_v7(&mut transaction).await.unwrap();
        create_schema_v8(&mut transaction).await.unwrap();
        create_schema_v9(&mut transaction).await.unwrap();
        create_schema_v10(&mut transaction).await.unwrap();
        transaction.commit().await.unwrap();

        sqlx::query(
            r#"
            INSERT INTO memory_review_candidates (
                candidate_id, memory_id, namespace_kind, agent_id, kind, title, content,
                tags_json, provenance_origin, provenance_reference, confidence, importance,
                created_at_ms, expires_at_ms, status, submitted_at_ms, reviewed_at_ms,
                reviewer_id, rejection_reason, version
            ) VALUES (
                'legacy-review-v10', 'legacy-review-memory', 'shared', NULL, 'fact',
                'Legacy review', 'Review proposal from schema v10.', '[]', 'imported',
                NULL, 80, 3, 1000, NULL, 'pending', 1500, NULL, NULL, NULL, 1
            )
            "#,
        )
        .execute(&legacy)
        .await
        .unwrap();
        let legacy_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&legacy)
            .await
            .unwrap();
        assert_eq!(legacy_version, 10);
        legacy.close().await;

        let store = SqliteSessionStore::open(SqliteStoreOptions::new(&path))
            .await
            .unwrap();
        let migrated_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(migrated_version, 18);
        let candidate = MemoryReviewStore::get_memory_review(
            &store,
            MemoryReviewId::new("legacy-review-v10").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(candidate.status, MemoryReviewStatus::Pending);
        assert!(candidate.consolidation_sources.is_empty());
        store.close().await;
    }

    #[tokio::test]
    async fn migrates_v11_database_to_v18_and_creates_maintenance_tables() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("v11-to-v12.sqlite");
        let legacy = create_v1_database(&path, false).await;
        let mut transaction = legacy.begin().await.unwrap();
        create_schema_v2(&mut transaction).await.unwrap();
        create_schema_v3(&mut transaction).await.unwrap();
        create_schema_v4(&mut transaction).await.unwrap();
        create_schema_v5(&mut transaction).await.unwrap();
        create_schema_v6(&mut transaction).await.unwrap();
        create_schema_v7(&mut transaction).await.unwrap();
        create_schema_v8(&mut transaction).await.unwrap();
        create_schema_v9(&mut transaction).await.unwrap();
        create_schema_v10(&mut transaction).await.unwrap();
        create_schema_v11(&mut transaction).await.unwrap();
        transaction.commit().await.unwrap();

        let legacy_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&legacy)
            .await
            .unwrap();
        assert_eq!(legacy_version, 11);
        legacy.close().await;

        let store = SqliteSessionStore::open(SqliteStoreOptions::new(&path))
            .await
            .unwrap();
        let migrated_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(migrated_version, 18);

        let schedules_exist: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table'
             AND name = 'memory_maintenance_schedules')",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        let runs_exist: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table'
             AND name = 'memory_maintenance_runs')",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert!(schedules_exist);
        assert!(runs_exist);
        store.close().await;
    }

    #[tokio::test]
    async fn migrates_v9_database_to_v18_and_preserves_memory_relations() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("v9-to-v11.sqlite");
        let legacy = create_v1_database(&path, false).await;
        let mut transaction = legacy.begin().await.unwrap();
        create_schema_v2(&mut transaction).await.unwrap();
        create_schema_v3(&mut transaction).await.unwrap();
        create_schema_v4(&mut transaction).await.unwrap();
        create_schema_v5(&mut transaction).await.unwrap();
        create_schema_v6(&mut transaction).await.unwrap();
        create_schema_v7(&mut transaction).await.unwrap();
        create_schema_v8(&mut transaction).await.unwrap();
        create_schema_v9(&mut transaction).await.unwrap();
        transaction.commit().await.unwrap();

        for id in ["review-migration-a", "review-migration-b"] {
            sqlx::query(
                r#"
                INSERT INTO memories (
                    memory_id, namespace_kind, agent_id, kind, title, content,
                    provenance_origin, provenance_reference, confidence, importance,
                    status, created_at_ms, updated_at_ms, expires_at_ms, version
                ) VALUES (?1, 'shared', NULL, 'fact', ?1, 'Preserve this legacy relation.',
                    'imported', 'migration:v9', 90, 4, 'active', 1000, 1000, NULL, 1)
                "#,
            )
            .bind(id)
            .execute(&legacy)
            .await
            .unwrap();
        }
        sqlx::query(
            "INSERT INTO memory_relations (
                relation_id, source_memory_id, target_memory_id, relation_kind, created_at_ms
             ) VALUES ('legacy-relation', 'review-migration-a', 'review-migration-b',
                'related_to', 1500)",
        )
        .execute(&legacy)
        .await
        .unwrap();
        let legacy_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&legacy)
            .await
            .unwrap();
        assert_eq!(legacy_version, 9);
        legacy.close().await;

        let store = SqliteSessionStore::open(SqliteStoreOptions::new(&path))
            .await
            .unwrap();
        let migrated_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(migrated_version, 18);
        let relations = MemoryRelationStore::list_memory_relations(
            &store,
            MemoryId::new("review-migration-a").unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(relations.len(), 1);
        assert_eq!(relations[0].id.as_str(), "legacy-relation");

        let review_table_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM sqlite_master
                WHERE type = 'table' AND name = 'memory_review_candidates'
            )",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert!(review_table_exists);
        store.close().await;
    }

    #[tokio::test]
    async fn migrates_v8_database_to_v18_and_preserves_existing_memory_vectors() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("v8-to-v9.sqlite");
        let legacy = create_v1_database(&path, false).await;
        let mut transaction = legacy.begin().await.unwrap();
        create_schema_v2(&mut transaction).await.unwrap();
        create_schema_v3(&mut transaction).await.unwrap();
        create_schema_v4(&mut transaction).await.unwrap();
        create_schema_v5(&mut transaction).await.unwrap();
        create_schema_v6(&mut transaction).await.unwrap();
        create_schema_v7(&mut transaction).await.unwrap();
        create_schema_v8(&mut transaction).await.unwrap();
        transaction.commit().await.unwrap();

        sqlx::query(
            r#"
            INSERT INTO memories (
                memory_id, namespace_kind, agent_id, kind, title, content,
                provenance_origin, provenance_reference, confidence, importance,
                status, created_at_ms, updated_at_ms, expires_at_ms, version
            ) VALUES (
                'preserved-memory', 'shared', NULL, 'fact', 'Before v9',
                'Keep both record and vector through relation migration.',
                'imported', 'migration:v8', 90, 4, 'active', 1_000, 1_000, NULL, 1
            )
            "#,
        )
        .execute(&legacy)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO memory_tags(memory_id, tag) VALUES ('preserved-memory', 'migration')",
        )
        .execute(&legacy)
        .await
        .unwrap();

        let model = embedding_model();
        let content = "Keep both record and vector through relation migration.";
        let vector = EmbeddingVector::new(vec![0.25, 0.5, 0.75]).unwrap();
        sqlx::query(
            r#"
            INSERT INTO memory_embeddings (
                memory_id, provider_id, model_id, space_id, dimensions,
                vector_blob, source_content_sha256, indexed_at_ms
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
            "#,
        )
        .bind("preserved-memory")
        .bind(&model.provider_id)
        .bind(&model.model_id)
        .bind(&model.space_id)
        .bind(i64::try_from(model.dimensions).unwrap())
        .bind(encode_embedding_vector(&vector))
        .bind(memory_content_sha256(content))
        .bind(1_500_i64)
        .execute(&legacy)
        .await
        .unwrap();
        let legacy_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&legacy)
            .await
            .unwrap();
        assert_eq!(legacy_version, 8);
        legacy.close().await;

        let store = SqliteSessionStore::open(SqliteStoreOptions::new(&path))
            .await
            .unwrap();
        let migrated_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(migrated_version, 18);
        let memory = MemoryStore::get_memory(&store, MemoryId::new("preserved-memory").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(memory.tags, vec!["migration"]);
        let saved_vector = MemoryVectorStore::get_memory_embedding(
            &store,
            MemoryId::new("preserved-memory").unwrap(),
            model,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(saved_vector.vector, vector);

        let relation_table_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM sqlite_master
                WHERE type = 'table' AND name = 'memory_relations'
            )",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert!(relation_table_exists);
        store.close().await;
    }

    #[tokio::test]
    async fn migrates_v7_database_to_v18_and_preserves_existing_memories() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("v7-to-v8.sqlite");
        let legacy = create_v1_database(&path, false).await;
        let mut transaction = legacy.begin().await.unwrap();
        create_schema_v2(&mut transaction).await.unwrap();
        create_schema_v3(&mut transaction).await.unwrap();
        create_schema_v4(&mut transaction).await.unwrap();
        create_schema_v5(&mut transaction).await.unwrap();
        create_schema_v6(&mut transaction).await.unwrap();
        create_schema_v7(&mut transaction).await.unwrap();
        transaction.commit().await.unwrap();

        sqlx::query(
            r#"
            INSERT INTO memories (
                memory_id, namespace_kind, agent_id, kind, title, content,
                provenance_origin, provenance_reference, confidence, importance,
                status, created_at_ms, updated_at_ms, expires_at_ms, version
            ) VALUES (
                'preexisting-memory', 'shared', NULL, 'fact', 'Legacy memory',
                'A memory stored before the vector migration.',
                'imported', 'legacy:memory', 88, 4, 'active', 1_000, 1_000, NULL, 1
            )
            "#,
        )
        .execute(&legacy)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO memory_tags(memory_id, tag) VALUES ('preexisting-memory', 'legacy')",
        )
        .execute(&legacy)
        .await
        .unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&legacy)
            .await
            .unwrap();
        assert_eq!(version, 7);
        legacy.close().await;

        let store = SqliteSessionStore::open(SqliteStoreOptions::new(&path))
            .await
            .unwrap();
        let migrated_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(migrated_version, 18);
        let memory = MemoryStore::get_memory(&store, MemoryId::new("preexisting-memory").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            memory.content,
            "A memory stored before the vector migration."
        );
        assert_eq!(memory.tags, vec!["legacy"]);

        let vector_table_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM sqlite_master
                WHERE type = 'table' AND name = 'memory_embeddings'
            )",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert!(vector_table_exists);
        store.close().await;
    }

    #[tokio::test]
    async fn migrates_v6_database_to_v18_without_losing_existing_records() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("v6-to-v7.sqlite");
        let legacy = create_v1_database(&path, false).await;
        let mut transaction = legacy.begin().await.unwrap();
        create_schema_v2(&mut transaction).await.unwrap();
        create_schema_v3(&mut transaction).await.unwrap();
        create_schema_v4(&mut transaction).await.unwrap();
        create_schema_v5(&mut transaction).await.unwrap();
        create_schema_v6(&mut transaction).await.unwrap();
        transaction.commit().await.unwrap();

        let legacy_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&legacy)
            .await
            .unwrap();
        assert_eq!(legacy_version, 6);
        legacy.close().await;

        let store = SqliteSessionStore::open(SqliteStoreOptions::new(&path))
            .await
            .unwrap();
        let migrated_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(migrated_version, 18);

        let session = store
            .get_session(SessionId::new("legacy-session").unwrap())
            .await
            .unwrap()
            .unwrap();
        let messages = store
            .list_messages(MessageListQuery {
                session_id: session.id.clone(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].content, "kept across migration");

        let memories_table_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'memories'
            )",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        let tags_table_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'memory_tags'
            )",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert!(memories_table_exists);
        assert!(tags_table_exists);
        store.close().await;
    }

    #[tokio::test]
    async fn persists_sessions_and_messages_after_reopen() {
        let directory = TempDir::new().unwrap();
        let options = SqliteStoreOptions::new(directory.path().join("sessions.sqlite"));
        let store = SqliteSessionStore::open(options.clone()).await.unwrap();

        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        store
            .append_message(user_message("message-1", "session-1", "Hello from disk"))
            .await
            .unwrap();
        store.close().await;

        let reopened = SqliteSessionStore::open(options).await.unwrap();
        let session = reopened
            .get_session(SessionId::new("session-1").unwrap())
            .await
            .unwrap()
            .unwrap();
        let messages = reopened
            .list_messages(MessageListQuery {
                session_id: session.id.clone(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();

        assert_eq!(session.status, SessionStatus::Active);
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].content, "Hello from disk");
        assert_eq!(messages[0].sequence, 1);
    }

    #[tokio::test]
    async fn creates_nested_database_directories_and_applies_schema() {
        let directory = TempDir::new().unwrap();
        let path = directory
            .path()
            .join("nested")
            .join("deep")
            .join("sessions.sqlite");
        let store = SqliteSessionStore::open(SqliteStoreOptions::new(path.clone()))
            .await
            .unwrap();

        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        let foreign_keys: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
            .fetch_one(&store.pool)
            .await
            .unwrap();

        assert_eq!(version, SCHEMA_VERSION);
        assert_eq!(foreign_keys, 1);
        assert!(path.exists());

        let orphan_insert = sqlx::query(
            r#"
            INSERT INTO conversation_messages (
                id, session_id, sequence, role, content, created_at_ms, execution_json
            ) VALUES ('orphan', 'missing-session', 1, 'user', 'orphan', 1, NULL)
            "#,
        )
        .execute(&store.pool)
        .await;
        assert!(
            orphan_insert.is_err(),
            "foreign keys must reject orphan messages"
        );
    }

    #[tokio::test]
    async fn rejects_duplicate_session_and_message_ids() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        assert!(store
            .create_session(new_session("session-1"))
            .await
            .is_err());

        store
            .append_message(user_message("message-1", "session-1", "First"))
            .await
            .unwrap();
        assert!(store
            .append_message(user_message("message-1", "session-1", "Duplicate"))
            .await
            .is_err());

        let session = store
            .get_session(SessionId::new("session-1").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            session.version, 2,
            "failed append must roll back the version update"
        );
    }

    #[tokio::test]
    async fn lists_sessions_with_filters_and_stable_order() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-b"))
            .await
            .unwrap();
        store
            .create_session(new_session("session-a"))
            .await
            .unwrap();

        let page = store
            .list_sessions(SessionListQuery {
                agent_id: Some("assistant".into()),
                status: Some(SessionStatus::Active),
                offset: 0,
                limit: 1,
            })
            .await
            .unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].id.as_str(), "session-a");
    }

    #[tokio::test]
    async fn archives_idempotently_and_blocks_appends() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        let id = SessionId::new("session-1").unwrap();

        let first = store.archive_session(id.clone(), 2_000).await.unwrap();
        let second = store.archive_session(id, 3_000).await.unwrap();
        assert_eq!(first.status, SessionStatus::Archived);
        assert_eq!(first.version, 2);
        assert_eq!(second.version, 2);
        assert!(store
            .append_message(user_message("message-1", "session-1", "Blocked"))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn appends_messages_with_assistant_metadata() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();

        let message = NewConversationMessage {
            id: MessageId::new("assistant-1").unwrap(),
            session_id: SessionId::new("session-1").unwrap(),
            role: ConversationRole::Assistant,
            content: "Hello back".into(),
            created_at_ms: 1_200,
            execution: Some(AssistantExecutionMetadata {
                provider_id: "openai-compatible".into(),
                model_id: "test-model".into(),
                finish_reason: FinishReason::Stop,
                usage: Some(TokenUsage {
                    input_tokens: 12,
                    output_tokens: 4,
                }),
            }),
        };
        let appended = store.append_message(message).await.unwrap();
        let read_back = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: Some(0),
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();

        assert_eq!(appended.execution.unwrap().provider_id, "openai-compatible");
        assert_eq!(read_back.len(), 1);
        assert_eq!(
            read_back[0]
                .execution
                .as_ref()
                .unwrap()
                .usage
                .unwrap()
                .output_tokens,
            4
        );
    }

    #[tokio::test]
    async fn message_pagination_is_exclusive_and_ordered() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        for index in 1..=5 {
            store
                .append_message(user_message(
                    &format!("message-{index}"),
                    "session-1",
                    "Message",
                ))
                .await
                .unwrap();
        }

        let page = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: Some(2),
                limit: 2,
            })
            .await
            .unwrap();

        assert_eq!(
            page.iter()
                .map(|message| message.sequence)
                .collect::<Vec<_>>(),
            vec![3, 4]
        );
    }

    #[tokio::test]
    async fn concurrent_appends_allocate_unique_sequences() {
        let directory = TempDir::new().unwrap();
        let store = Arc::new(
            SqliteSessionStore::open(
                SqliteStoreOptions::new(directory.path().join("concurrent.sqlite"))
                    .with_max_connections(8)
                    .with_busy_timeout(Duration::from_secs(15)),
            )
            .await
            .unwrap(),
        );
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();

        let tasks = (0..32).map(|index| {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                store
                    .append_message(user_message(
                        &format!("message-{index}"),
                        "session-1",
                        "Concurrent append",
                    ))
                    .await
                    .unwrap()
            })
        });

        for task in tasks {
            task.await.unwrap();
        }

        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 32);
        assert_eq!(
            messages
                .iter()
                .map(|message| message.sequence)
                .collect::<Vec<_>>(),
            (1..=32).collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn migrates_v1_database_without_losing_sessions_or_messages() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("legacy.sqlite");
        let legacy = create_v1_database(&path, false).await;
        let old_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&legacy)
            .await
            .unwrap();
        assert_eq!(old_version, 1);
        legacy.close().await;

        let store = SqliteSessionStore::open(SqliteStoreOptions::new(&path))
            .await
            .unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        let session = store
            .get_session(SessionId::new("legacy-session").unwrap())
            .await
            .unwrap()
            .unwrap();
        let messages = store
            .list_messages(MessageListQuery {
                session_id: session.id.clone(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();

        assert_eq!(version, 18);
        assert_eq!(session.title.as_deref(), Some("Legacy"));
        assert_eq!(session.version, 2);
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].id.as_str(), "legacy-message");
        assert_eq!(messages[0].content, "kept across migration");
    }

    #[tokio::test]
    async fn failed_v1_migration_rolls_back_schema_changes_and_version() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("migration-rollback.sqlite");
        let legacy = create_v1_database(&path, true).await;
        legacy.close().await;

        assert!(SqliteSessionStore::open(SqliteStoreOptions::new(&path))
            .await
            .is_err());

        let inspect_options = SqliteConnectOptions::new()
            .filename(&path)
            .foreign_keys(true);
        let inspect_pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(inspect_options)
            .await
            .unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&inspect_pool)
            .await
            .unwrap();
        let composite_index_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM sqlite_master
                WHERE type = 'index' AND name = 'idx_messages_id_session'
            )",
        )
        .fetch_one(&inspect_pool)
        .await
        .unwrap();

        assert_eq!(version, 1);
        assert!(!composite_index_exists);
        inspect_pool.close().await;
    }

    #[tokio::test]
    async fn persists_turn_and_user_message_after_reopen() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("turn-reopen.sqlite");
        let options = SqliteStoreOptions::new(&path);
        let store = SqliteSessionStore::open(options.clone()).await.unwrap();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        let created = store
            .begin_turn(begin_turn_request(
                "turn-1",
                "session-1",
                "user-1",
                "Persist me",
            ))
            .await
            .unwrap();
        store.close().await;

        let reopened = SqliteSessionStore::open(options).await.unwrap();
        let turn = reopened
            .get_turn(TurnId::new("turn-1").unwrap())
            .await
            .unwrap()
            .unwrap();
        let messages = reopened
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();

        assert_eq!(created, turn);
        assert_eq!(turn.status, TurnStatus::Pending);
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].content, "Persist me");
        assert_eq!(messages[0].id, turn.user_message_id);
    }

    #[tokio::test]
    async fn begins_turn_idempotently_and_blocks_other_writes_while_pending() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        let request = begin_turn_request("turn-1", "session-1", "user-1", "Hello");

        let first = store.begin_turn(request.clone()).await.unwrap();
        let retry = store.begin_turn(request).await.unwrap();
        assert_eq!(first, retry);

        assert!(store
            .begin_turn(begin_turn_request(
                "turn-2",
                "session-1",
                "user-2",
                "Another"
            ))
            .await
            .is_err());
        assert!(store
            .append_message(user_message("free-message", "session-1", "Not allowed"))
            .await
            .is_err());
        assert!(store
            .archive_session(SessionId::new("session-1").unwrap(), 1_500)
            .await
            .is_err());

        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].id, first.user_message_id);
    }

    #[tokio::test]
    async fn completes_turn_atomically_and_is_idempotent_for_same_result() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        store
            .begin_turn(begin_turn_request(
                "turn-1",
                "session-1",
                "user-1",
                "Question",
            ))
            .await
            .unwrap();

        let request = CompleteTurnRequest {
            turn_id: TurnId::new("turn-1").unwrap(),
            assistant_message: assistant_message("assistant-1", "session-1", "Answer"),
            completed_at_ms: 1_300,
        };
        let completed = store.complete_turn(request.clone()).await.unwrap();
        let retry = store.complete_turn(request).await.unwrap();
        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();

        assert_eq!(completed, retry);
        assert_eq!(completed.status, TurnStatus::Completed);
        assert_eq!(completed.version, 2);
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[1].role, ConversationRole::Assistant);
        assert_eq!(messages[1].content, "Answer");
        assert_eq!(
            messages[1]
                .execution
                .as_ref()
                .unwrap()
                .usage
                .unwrap()
                .output_tokens,
            4
        );
        assert!(store
            .fail_turn(FailTurnRequest {
                turn_id: TurnId::new("turn-1").unwrap(),
                failed_at_ms: 1_400,
                failure_code: TurnFailureCode::new("late_failure").unwrap(),
            })
            .await
            .is_err());
    }

    #[tokio::test]
    async fn failed_turn_persists_safe_code_and_allows_next_turn() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        store
            .begin_turn(begin_turn_request(
                "turn-1",
                "session-1",
                "user-1",
                "Question",
            ))
            .await
            .unwrap();

        let failure = FailTurnRequest {
            turn_id: TurnId::new("turn-1").unwrap(),
            failed_at_ms: 1_250,
            failure_code: TurnFailureCode::new("provider_timeout").unwrap(),
        };
        let failed = store.fail_turn(failure.clone()).await.unwrap();
        let retry = store.fail_turn(failure).await.unwrap();
        assert_eq!(failed, retry);
        assert_eq!(failed.status, TurnStatus::Failed);
        assert_eq!(
            failed.failure_code.as_ref().unwrap().as_str(),
            "provider_timeout"
        );

        let pending = store
            .list_pending_turns(PendingTurnQuery::default())
            .await
            .unwrap();
        assert!(pending.is_empty());

        let next = store
            .begin_turn(begin_turn_request("turn-2", "session-1", "user-2", "Retry"))
            .await
            .unwrap();
        assert_eq!(next.status, TurnStatus::Pending);
        assert_eq!(next.version, 1);
    }

    #[tokio::test]
    async fn pending_turn_recovery_uses_stable_cursor_order() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        store
            .create_session(new_session("session-2"))
            .await
            .unwrap();
        store
            .begin_turn(begin_turn_request("turn-b", "session-2", "user-b", "B"))
            .await
            .unwrap();
        store
            .begin_turn(begin_turn_request("turn-a", "session-1", "user-a", "A"))
            .await
            .unwrap();
        store
            .create_session(NewSession {
                id: SessionId::new("session-foreign").unwrap(),
                agent_id: "another-agent".into(),
                title: Some("Foreign agent session".into()),
                created_at_ms: 1_000,
            })
            .await
            .unwrap();
        let mut foreign_turn = begin_turn_request(
            "aaa-foreign-turn",
            "session-foreign",
            "foreign-user",
            "Foreign",
        );
        foreign_turn.agent_id = "another-agent".into();
        store.begin_turn(foreign_turn).await.unwrap();

        let first_page = store
            .list_pending_turns(PendingTurnQuery {
                agent_id: Some("assistant".into()),
                after_created_at_ms: None,
                after_turn_id: None,
                limit: 1,
            })
            .await
            .unwrap();
        assert_eq!(first_page.len(), 1);
        assert_eq!(first_page[0].id.as_str(), "turn-a");

        let next_page = store
            .list_pending_turns(PendingTurnQuery {
                agent_id: Some("assistant".into()),
                after_created_at_ms: Some(first_page[0].created_at_ms),
                after_turn_id: Some(first_page[0].id.clone()),
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(next_page.len(), 1);
        assert_eq!(next_page[0].id.as_str(), "turn-b");

        let recoverable = store
            .list_recoverable_pending_turns(
                PendingTurnQuery {
                    agent_id: Some("assistant".into()),
                    after_created_at_ms: None,
                    after_turn_id: None,
                    limit: 1,
                },
                5_000,
            )
            .await
            .unwrap();
        assert_eq!(recoverable.len(), 1);
        assert_eq!(recoverable[0].id.as_str(), "turn-a");
    }

    #[tokio::test]
    async fn database_unique_index_rejects_second_pending_turn_directly() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        store
            .begin_turn(begin_turn_request("turn-1", "session-1", "user-1", "First"))
            .await
            .unwrap();

        let mut transaction = store.pool.begin().await.unwrap();
        sqlx::query(
            r#"
            INSERT INTO conversation_messages (
                id, session_id, sequence, role, content, created_at_ms, execution_json
            ) VALUES ('user-2', 'session-1', 2, 'user', 'Second', 1200, NULL)
            "#,
        )
        .execute(&mut *transaction)
        .await
        .unwrap();

        let duplicate_pending = sqlx::query(
            r#"
            INSERT INTO conversation_turns (
                turn_id, session_id, agent_id, user_message_id, assistant_message_id,
                status, created_at_ms, updated_at_ms, failure_code, version
            ) VALUES (
                'turn-2', 'session-1', 'assistant', 'user-2', NULL,
                'pending', 1200, 1200, NULL, 1
            )
            "#,
        )
        .execute(&mut *transaction)
        .await;
        assert!(duplicate_pending.is_err());
        transaction.rollback().await.unwrap();

        let pending = store
            .list_pending_turns(PendingTurnQuery::default())
            .await
            .unwrap();
        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id.as_str(), "turn-1");
        assert_eq!(messages.len(), 1);
    }

    #[tokio::test]
    async fn concurrent_begin_turns_across_pool_connections_allow_one_pending_turn() {
        let directory = TempDir::new().unwrap();
        let store = Arc::new(
            SqliteSessionStore::open(
                SqliteStoreOptions::new(directory.path().join("concurrent-turns.sqlite"))
                    .with_max_connections(8)
                    .with_busy_timeout(Duration::from_secs(20)),
            )
            .await
            .unwrap(),
        );
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();

        let tasks = (0..12).map(|index| {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                store
                    .begin_turn(begin_turn_request(
                        &format!("turn-{index}"),
                        "session-1",
                        &format!("user-{index}"),
                        "Concurrent begin",
                    ))
                    .await
            })
        });
        let mut successful = 0;
        for task in tasks {
            if task.await.unwrap().is_ok() {
                successful += 1;
            }
        }

        assert_eq!(successful, 1);
        let pending = store
            .list_pending_turns(PendingTurnQuery::default())
            .await
            .unwrap();
        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(messages.len(), 1);
    }

    #[tokio::test]
    async fn completed_turn_history_is_bounded_and_excludes_pending_or_failed_turns() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();

        for index in 1..=2 {
            let turn_id = format!("turn-{index}");
            let user_id = format!("user-{index}");
            let assistant_id = format!("assistant-{index}");
            store
                .begin_turn(begin_turn_request(
                    &turn_id,
                    "session-1",
                    &user_id,
                    &format!("Question {index}"),
                ))
                .await
                .unwrap();
            let mut reply =
                assistant_message(&assistant_id, "session-1", &format!("Answer {index}"));
            reply.created_at_ms = 1_200 + index;
            store
                .complete_turn(CompleteTurnRequest {
                    turn_id: TurnId::new(turn_id).unwrap(),
                    assistant_message: reply,
                    completed_at_ms: 1_300 + index,
                })
                .await
                .unwrap();
        }

        store
            .begin_turn(begin_turn_request(
                "turn-pending",
                "session-1",
                "user-pending",
                "Still running",
            ))
            .await
            .unwrap();
        store
            .fail_turn(FailTurnRequest {
                turn_id: TurnId::new("turn-pending").unwrap(),
                failed_at_ms: 1_500,
                failure_code: TurnFailureCode::new("provider_timeout").unwrap(),
            })
            .await
            .unwrap();

        let latest = store
            .list_completed_turn_messages(SessionId::new("session-1").unwrap(), 1)
            .await
            .unwrap();
        assert_eq!(latest.len(), 2);
        assert_eq!(latest[0].id.as_str(), "user-2");
        assert_eq!(latest[0].content, "Question 2");
        assert_eq!(latest[1].id.as_str(), "assistant-2");
        assert_eq!(latest[1].content, "Answer 2");

        let all_completed = store
            .list_completed_turn_messages(SessionId::new("session-1").unwrap(), 10)
            .await
            .unwrap();
        assert_eq!(all_completed.len(), 4);
        assert!(all_completed
            .iter()
            .all(|message| !message.id.as_str().contains("pending")));
    }

    #[tokio::test]
    async fn failed_assistant_insert_does_not_complete_turn_or_increment_session() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        // Create a pre-existing message ID before the turn begins.
        store
            .append_message(NewConversationMessage {
                created_at_ms: 1_050,
                ..user_message("assistant-collision", "session-1", "Existing")
            })
            .await
            .unwrap();
        store
            .begin_turn(begin_turn_request(
                "turn-1",
                "session-1",
                "user-1",
                "Question",
            ))
            .await
            .unwrap();
        let before = store
            .get_session(SessionId::new("session-1").unwrap())
            .await
            .unwrap()
            .unwrap();

        let result = store
            .complete_turn(CompleteTurnRequest {
                turn_id: TurnId::new("turn-1").unwrap(),
                assistant_message: assistant_message(
                    "assistant-collision",
                    "session-1",
                    "Would collide",
                ),
                completed_at_ms: 1_300,
            })
            .await;
        assert!(result.is_err());

        let after = store
            .get_session(SessionId::new("session-1").unwrap())
            .await
            .unwrap()
            .unwrap();
        let turn = store
            .get_turn(TurnId::new("turn-1").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.version, before.version);
        assert_eq!(turn.status, TurnStatus::Pending);
        assert!(turn.assistant_message_id.is_none());
    }

    #[tokio::test]
    async fn reports_missing_sessions_and_rejects_invalid_options() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        assert!(store
            .append_message(user_message("message-1", "missing", "Hello"))
            .await
            .is_err());

        let invalid = SqliteStoreOptions::new(directory.path().join("invalid.sqlite"))
            .with_max_connections(0);
        assert!(SqliteSessionStore::open(invalid).await.is_err());

        let invalid = SqliteStoreOptions::new(directory.path().join("invalid-timeout.sqlite"))
            .with_busy_timeout(Duration::ZERO);
        assert!(SqliteSessionStore::open(invalid).await.is_err());
    }

    fn tool_audit_event(
        call_id: &str,
        kind: ToolAuditEventKind,
        occurred_at_ms: u64,
        duration_ms: Option<u64>,
        failure_code: Option<ToolErrorCode>,
        execution_started: bool,
    ) -> ToolAuditEvent {
        ToolAuditEvent {
            call_id: ToolCallId::new(call_id).unwrap(),
            tool_id: ToolId::new("payments.capture").unwrap(),
            agent_id: "assistant".into(),
            session_id: Some(SessionId::new("session-1").unwrap()),
            turn_id: None,
            fencing_token: None,
            kind,
            occurred_at_ms,
            duration_ms,
            failure_code,
            execution_started,
        }
    }

    #[tokio::test]
    async fn migrates_v2_database_to_v18_without_losing_turns() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("v2-to-v3.sqlite");
        let legacy = create_v1_database(&path, false).await;
        let mut transaction = legacy.begin().await.unwrap();
        create_schema_v2(&mut transaction).await.unwrap();
        transaction.commit().await.unwrap();
        let legacy_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&legacy)
            .await
            .unwrap();
        assert_eq!(legacy_version, 2);
        legacy.close().await;

        let store = SqliteSessionStore::open(SqliteStoreOptions::new(&path))
            .await
            .unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        let ledger_table_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM sqlite_master
                WHERE type = 'table' AND name = 'tool_execution_ledger'
            )",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();

        assert_eq!(version, 18);
        assert!(ledger_table_exists);
        let batch_table_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM sqlite_master
                WHERE type = 'table' AND name = 'tool_execution_batches'
            )",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        let result_table_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM sqlite_master
                WHERE type = 'table' AND name = 'tool_execution_results'
            )",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert!(batch_table_exists);
        assert!(result_table_exists);
        let lease_table_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM sqlite_master
                WHERE type = 'table' AND name = 'conversation_turn_leases'
            )",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert!(lease_table_exists);
        let legacy_session = store
            .get_session(SessionId::new("legacy-session").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(legacy_session.title.as_deref(), Some("Legacy"));
    }

    #[tokio::test]
    async fn migrates_v5_database_to_v18_without_losing_execution_ledger() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("v5-to-v6.sqlite");
        let legacy = create_v1_database(&path, false).await;
        let mut transaction = legacy.begin().await.unwrap();
        create_schema_v2(&mut transaction).await.unwrap();
        create_schema_v3(&mut transaction).await.unwrap();
        create_schema_v4(&mut transaction).await.unwrap();
        create_schema_v5(&mut transaction).await.unwrap();
        transaction.commit().await.unwrap();

        sqlx::query(
            r#"
            INSERT INTO tool_execution_ledger (
                call_id, tool_id, agent_id, session_id, status, first_seen_at_ms,
                updated_at_ms, duration_ms, failure_code, execution_started, resolution
            ) VALUES ('v5-started-call', 'legacy-tool', 'assistant', NULL, 'started',
                1200, 1200, NULL, NULL, 1, NULL)
            "#,
        )
        .execute(&legacy)
        .await
        .unwrap();
        let legacy_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&legacy)
            .await
            .unwrap();
        assert_eq!(legacy_version, 5);
        legacy.close().await;

        let store = SqliteSessionStore::open(SqliteStoreOptions::new(&path))
            .await
            .unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(version, 18);

        let batch_columns: Vec<String> = sqlx::query("PRAGMA table_info(tool_execution_batches)")
            .fetch_all(&store.pool)
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.try_get("name").unwrap())
            .collect();
        let result_columns: Vec<String> = sqlx::query("PRAGMA table_info(tool_execution_results)")
            .fetch_all(&store.pool)
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.try_get("name").unwrap())
            .collect();
        assert!(batch_columns.iter().any(|name| name == "fencing_token"));
        assert!(result_columns.iter().any(|name| name == "fencing_token"));

        let lease_table_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM sqlite_master
                WHERE type = 'table' AND name = 'conversation_turn_leases'
            )",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert!(lease_table_exists);

        let legacy_execution = store
            .get_execution(ToolCallId::new("v5-started-call").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(legacy_execution.status, ToolExecutionLedgerStatus::Started);
        assert!(store
            .get_session(SessionId::new("legacy-session").unwrap())
            .await
            .unwrap()
            .is_some());
        store.close().await;
    }

    #[tokio::test]
    async fn stale_worker_cannot_write_started_or_interrupt_after_lease_takeover() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        store
            .begin_turn(begin_turn_request(
                "turn-start-fence",
                "session-1",
                "user-start-fence",
                "Fence tool admission",
            ))
            .await
            .unwrap();

        let turn_id = TurnId::new("turn-start-fence").unwrap();
        let old_lease = store
            .claim_turn_lease(turn_id.clone(), "worker-old".into(), 2_000, 100)
            .await
            .unwrap();
        let current_lease = store
            .claim_turn_lease(turn_id.clone(), "worker-current".into(), 2_100, 1_000)
            .await
            .unwrap();
        assert_eq!(old_lease.fencing_token, 1);
        assert_eq!(current_lease.fencing_token, 2);

        let call_id = ToolCallId::new("turn-start-fence-tool-1").unwrap();
        let mut stale_started = tool_audit_event(
            call_id.as_str(),
            ToolAuditEventKind::Started,
            2_200,
            None,
            None,
            true,
        );
        stale_started.turn_id = Some(turn_id.clone());
        stale_started.fencing_token = Some(old_lease.fencing_token);
        assert!(ToolAuditSink::record(&store, stale_started).await.is_err());
        assert!(ToolExecutionLedger::get_execution(&store, call_id.clone())
            .await
            .unwrap()
            .is_none());

        let mut unbound_call = tool_audit_event(
            "unrelated-call",
            ToolAuditEventKind::Started,
            2_200,
            None,
            None,
            true,
        );
        unbound_call.turn_id = Some(turn_id.clone());
        unbound_call.fencing_token = Some(current_lease.fencing_token);
        assert!(ToolAuditSink::record(&store, unbound_call).await.is_err());

        let mut wrong_owner = tool_audit_event(
            call_id.as_str(),
            ToolAuditEventKind::Started,
            2_200,
            None,
            None,
            true,
        );
        wrong_owner.turn_id = Some(turn_id.clone());
        wrong_owner.fencing_token = Some(current_lease.fencing_token);
        wrong_owner.agent_id = "different-agent".into();
        assert!(ToolAuditSink::record(&store, wrong_owner).await.is_err());

        let mut current_started = tool_audit_event(
            call_id.as_str(),
            ToolAuditEventKind::Started,
            2_200,
            None,
            None,
            true,
        );
        current_started.turn_id = Some(turn_id);
        current_started.fencing_token = Some(current_lease.fencing_token);
        ToolAuditSink::record(&store, current_started)
            .await
            .unwrap();

        let mut stale_completed = tool_audit_event(
            call_id.as_str(),
            ToolAuditEventKind::Completed,
            2_250,
            Some(50),
            None,
            true,
        );
        stale_completed.turn_id = Some(old_lease.turn_id.clone());
        stale_completed.fencing_token = Some(old_lease.fencing_token);
        assert!(ToolAuditSink::record(&store, stale_completed)
            .await
            .is_err());

        assert!(ToolExecutionLedger::mark_interrupted_with_lease(
            &store,
            call_id.clone(),
            2_250,
            old_lease,
        )
        .await
        .is_err());
        let still_started = ToolExecutionLedger::get_execution(&store, call_id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(still_started.status, ToolExecutionLedgerStatus::Started);

        let interrupted = ToolExecutionLedger::mark_interrupted_with_lease(
            &store,
            call_id.clone(),
            2_250,
            current_lease,
        )
        .await
        .unwrap();
        assert_eq!(interrupted.status, ToolExecutionLedgerStatus::Unknown);
        store.close().await;
    }

    #[tokio::test]
    async fn conversation_recovery_fences_expired_worker_and_marks_started_execution_unknown() {
        let directory = TempDir::new().unwrap();
        let store = Arc::new(open_store(&directory).await);
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        store
            .begin_turn(begin_turn_request(
                "turn-recovery",
                "session-1",
                "user-recovery",
                "Recover me",
            ))
            .await
            .unwrap();

        let turn_id = TurnId::new("turn-recovery").unwrap();
        let old_lease = store
            .claim_turn_lease(turn_id.clone(), "worker-old".into(), 2_000, 1_000)
            .await
            .unwrap();
        assert_eq!(old_lease.fencing_token, 1);

        ToolAuditSink::record(
            store.as_ref(),
            tool_audit_event(
                "turn-recovery-tool-1",
                ToolAuditEventKind::Started,
                2_100,
                None,
                None,
                true,
            ),
        )
        .await
        .unwrap();

        let store_port: Arc<dyn ConversationTurnStore> = store.clone();
        let ledger_port: Arc<dyn ToolExecutionLedger> = store.clone();
        let coordinator = astra_core::ConversationRecoveryCoordinator::new(store_port, ledger_port);

        let candidates = coordinator
            .list_recoverable(
                PendingTurnQuery {
                    agent_id: None,
                    after_created_at_ms: None,
                    after_turn_id: None,
                    limit: 20,
                },
                3_000,
            )
            .await
            .unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].turn.id, turn_id);
        assert_eq!(
            candidates[0].previous_lease.as_ref().unwrap().fencing_token,
            1
        );
        assert_eq!(candidates[0].execution_records.len(), 1);
        assert_eq!(
            candidates[0].execution_records[0].status,
            ToolExecutionLedgerStatus::Started
        );

        let report = coordinator
            .prepare_turn(turn_id.clone(), "recovery-worker".into(), 3_000, 30_000)
            .await
            .unwrap();
        assert_eq!(report.fencing_token, 2);
        assert!(report.operator_attention_required);
        assert_eq!(
            report.interrupted_call_ids,
            vec![ToolCallId::new("turn-recovery-tool-1").unwrap()]
        );
        assert_eq!(report.execution_records.len(), 1);
        assert_eq!(
            report.execution_records[0].status,
            ToolExecutionLedgerStatus::Unknown
        );
        assert!(report.has_unknown_execution());

        let current_lease = store
            .get_turn_lease(turn_id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current_lease.fencing_token, 2);
        assert_eq!(current_lease.owner_id, "recovery-worker");
        assert_eq!(current_lease.expires_at_ms, 3_001);

        // A completion from the stale owner is rejected by the new fence.
        assert!(store
            .complete_turn_with_lease(
                CompleteTurnRequest {
                    turn_id: turn_id.clone(),
                    assistant_message: assistant_message(
                        "assistant-recovery",
                        "session-1",
                        "Recovered",
                    ),
                    completed_at_ms: 3_001,
                },
                old_lease,
            )
            .await
            .is_err());

        let ledger = store
            .get_execution(ToolCallId::new("turn-recovery-tool-1").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ledger.status, ToolExecutionLedgerStatus::Unknown);
        assert_eq!(
            store.get_turn(turn_id).await.unwrap().unwrap().status,
            TurnStatus::Pending
        );
    }

    #[tokio::test]
    async fn durable_tool_result_checkpoint_commits_with_completed_ledger_and_survives_restart() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("tool-result-checkpoint.sqlite");
        let options = SqliteStoreOptions::new(&path);
        let store = SqliteSessionStore::open(options.clone()).await.unwrap();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        store
            .begin_turn(begin_turn_request(
                "turn-checkpoint",
                "session-1",
                "user-checkpoint",
                "Look up Astra",
            ))
            .await
            .unwrap();

        let execution_call_id = ToolCallId::new("turn-checkpoint-tool-1").unwrap();
        let batch = ToolBatchCheckpoint {
            turn_id: TurnId::new("turn-checkpoint").unwrap(),
            agent_id: "assistant".into(),
            session_id: Some(SessionId::new("session-1").unwrap()),
            round_index: 1,
            assistant_content: "Searching.".into(),
            finish_reason: FinishReason::Other,
            usage: Some(TokenUsage {
                input_tokens: 10,
                output_tokens: 3,
            }),
            calls: vec![ToolCheckpointCall {
                ordinal: 1,
                execution_call_id: execution_call_id.clone(),
                tool_id: ToolId::new("knowledge.lookup").unwrap(),
                model_call: ModelToolCall {
                    id: "provider-call-1".into(),
                    name: "astra_tool_0".into(),
                    arguments: serde_json::json!({"query": "Astra"}),
                },
            }],
            fencing_token: None,
            created_at_ms: 1_200,
        };
        ToolAuditSink::save_tool_batch_checkpoint(&store, batch.clone())
            .await
            .unwrap();
        // Batch checkpoint creation is idempotent for identical content.
        ToolAuditSink::save_tool_batch_checkpoint(&store, batch)
            .await
            .unwrap();

        let started = ToolAuditEvent {
            call_id: execution_call_id.clone(),
            tool_id: ToolId::new("knowledge.lookup").unwrap(),
            agent_id: "assistant".into(),
            session_id: Some(SessionId::new("session-1").unwrap()),
            turn_id: None,
            fencing_token: None,
            kind: ToolAuditEventKind::Started,
            occurred_at_ms: 1_300,
            duration_ms: None,
            failure_code: None,
            execution_started: true,
        };
        ToolAuditSink::record(&store, started).await.unwrap();

        let result = ToolResultCheckpoint {
            turn_id: TurnId::new("turn-checkpoint").unwrap(),
            round_index: 1,
            ordinal: 1,
            execution_call_id: execution_call_id.clone(),
            result: ModelToolResult {
                tool_call_id: "provider-call-1".into(),
                name: "astra_tool_0".into(),
                content: r#"{"matches":["Astra Core"]}"#.into(),
            },
            fencing_token: None,
            checkpointed_at_ms: 1_450,
        };
        let completed = ToolAuditEvent {
            call_id: execution_call_id.clone(),
            tool_id: ToolId::new("knowledge.lookup").unwrap(),
            agent_id: "assistant".into(),
            session_id: Some(SessionId::new("session-1").unwrap()),
            turn_id: None,
            fencing_token: None,
            kind: ToolAuditEventKind::Completed,
            occurred_at_ms: 1_450,
            duration_ms: Some(150),
            failure_code: None,
            execution_started: true,
        };
        ToolAuditSink::record_completed_with_checkpoint(&store, completed.clone(), result.clone())
            .await
            .unwrap();
        // The exact terminal write is idempotent and does not duplicate the result row.
        ToolAuditSink::record_completed_with_checkpoint(&store, completed, result)
            .await
            .unwrap();

        let ledger = ToolAuditSink::lookup_execution(&store, execution_call_id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ledger.status, ToolExecutionLedgerStatus::Completed);
        store.close().await;

        let reopened = SqliteSessionStore::open(options).await.unwrap();
        let checkpoints = ToolAuditSink::list_tool_batch_checkpoints(
            &reopened,
            TurnId::new("turn-checkpoint").unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(checkpoints.len(), 1);
        assert_eq!(checkpoints[0].batch.calls.len(), 1);
        assert_eq!(checkpoints[0].results.len(), 1);
        assert_eq!(
            checkpoints[0].results[0].result.content,
            r#"{"matches":["Astra Core"]}"#
        );
        let ledger = ToolAuditSink::lookup_execution(&reopened, execution_call_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ledger.status, ToolExecutionLedgerStatus::Completed);
        reopened.close().await;
    }

    #[tokio::test]
    async fn durable_tool_ledger_survives_restart_and_reconciles_unknown_execution() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("tool-ledger.sqlite");
        let options = SqliteStoreOptions::new(&path);
        let store = SqliteSessionStore::open(options.clone()).await.unwrap();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();

        let started = tool_audit_event(
            "turn-1-tool-1",
            ToolAuditEventKind::Started,
            2_000,
            None,
            None,
            true,
        );
        ToolAuditSink::record(&store, started.clone())
            .await
            .unwrap();
        store.close().await;

        let reopened = SqliteSessionStore::open(options).await.unwrap();
        let unresolved = ToolExecutionLedger::list_unresolved_executions(&reopened, 10)
            .await
            .unwrap();
        assert_eq!(unresolved.len(), 1);
        assert_eq!(unresolved[0].status, ToolExecutionLedgerStatus::Started);
        assert!(unresolved[0].execution_started);
        assert_eq!(unresolved[0].first_seen_at_ms, 2_000);

        let unknown = ToolExecutionLedger::mark_interrupted(
            &reopened,
            ToolCallId::new("turn-1-tool-1").unwrap(),
            2_500,
        )
        .await
        .unwrap();
        assert_eq!(unknown.status, ToolExecutionLedgerStatus::Unknown);

        let reconciled = ToolExecutionLedger::reconcile_unknown(
            &reopened,
            ToolCallId::new("turn-1-tool-1").unwrap(),
            ToolExecutionResolution::ConfirmedCompleted,
            3_000,
        )
        .await
        .unwrap();
        assert_eq!(
            reconciled.status,
            ToolExecutionLedgerStatus::ReconciledCompleted
        );
        assert_eq!(
            reconciled.resolution,
            Some(ToolExecutionResolution::ConfirmedCompleted)
        );
        assert!(
            ToolExecutionLedger::list_unresolved_executions(&reopened, 10)
                .await
                .unwrap()
                .is_empty()
        );

        // The original logical call ID remains consumed after reconciliation.
        assert!(ToolAuditSink::record(&reopened, started).await.is_err());
    }

    #[tokio::test]
    async fn durable_tool_ledger_finalizes_started_calls_and_rejects_duplicate_starts() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();

        let started = tool_audit_event(
            "turn-2-tool-1",
            ToolAuditEventKind::Started,
            4_000,
            None,
            None,
            true,
        );
        ToolAuditSink::record(&store, started.clone())
            .await
            .unwrap();

        let completed = tool_audit_event(
            "turn-2-tool-1",
            ToolAuditEventKind::Completed,
            4_125,
            Some(125),
            None,
            true,
        );
        ToolAuditSink::record(&store, completed.clone())
            .await
            .unwrap();

        // Retrying the exact same terminal write is idempotent.
        ToolAuditSink::record(&store, completed).await.unwrap();

        let record =
            ToolExecutionLedger::get_execution(&store, ToolCallId::new("turn-2-tool-1").unwrap())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(record.status, ToolExecutionLedgerStatus::Completed);
        assert_eq!(record.duration_ms, Some(125));

        // A repeated Started event cannot invoke the handler again.
        assert!(ToolAuditSink::record(&store, started).await.is_err());
    }

    #[tokio::test]
    async fn durable_interrupted_tool_execution_transitions_started_to_unknown() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();

        let started = tool_audit_event(
            "turn-interrupted-tool-1",
            ToolAuditEventKind::Started,
            8_000,
            None,
            None,
            true,
        );
        ToolAuditSink::record(&store, started.clone())
            .await
            .unwrap();

        let interrupted = tool_audit_event(
            "turn-interrupted-tool-1",
            ToolAuditEventKind::Interrupted,
            8_125,
            None,
            None,
            true,
        );
        ToolAuditSink::record(&store, interrupted.clone())
            .await
            .unwrap();
        ToolAuditSink::record(&store, interrupted).await.unwrap();

        let record = ToolAuditSink::lookup_execution(
            &store,
            ToolCallId::new("turn-interrupted-tool-1").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(record.status, ToolExecutionLedgerStatus::Unknown);
        assert!(record.execution_started);
        assert_eq!(record.updated_at_ms, 8_125);
        assert!(record.failure_code.is_none());
        assert!(record.resolution.is_none());

        // The stable execution ID remains consumed after interruption.
        assert!(ToolAuditSink::record(&store, started).await.is_err());
    }

    #[tokio::test]
    async fn durable_tool_ledger_records_pre_execution_denials_without_starting_them() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();

        let denied = tool_audit_event(
            "turn-3-tool-1",
            ToolAuditEventKind::Denied,
            5_000,
            None,
            Some(ToolErrorCode::PolicyDenied),
            false,
        );
        ToolAuditSink::record(&store, denied).await.unwrap();
        let record =
            ToolExecutionLedger::get_execution(&store, ToolCallId::new("turn-3-tool-1").unwrap())
                .await
                .unwrap()
                .unwrap();

        assert_eq!(record.status, ToolExecutionLedgerStatus::Denied);
        assert!(!record.execution_started);
        assert_eq!(record.failure_code, Some(ToolErrorCode::PolicyDenied));
    }

    struct CountingLedgerTool {
        definition: astra_core::ToolDefinition,
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl astra_core::ToolHandler for CountingLedgerTool {
        fn definition(&self) -> &astra_core::ToolDefinition {
            &self.definition
        }

        fn approval_summary(&self, input: &serde_json::Value) -> anyhow::Result<String> {
            let amount = input
                .get("amount")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| anyhow::anyhow!("amount is missing"))?;
            Ok(format!("Capture test payment for {amount} cents"))
        }

        async fn execute(
            &self,
            _context: astra_core::ToolExecutionContext,
            _input: serde_json::Value,
        ) -> anyhow::Result<serde_json::Value> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(serde_json::json!({"captured": true}))
        }
    }

    #[tokio::test]
    async fn tool_engine_requires_exact_human_approval_before_side_effect_execution() {
        let directory = TempDir::new().unwrap();
        let store = Arc::new(open_store(&directory).await);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let tool_id = ToolId::new("payments.capture").unwrap();
        let definition = astra_core::ToolDefinition {
            id: tool_id.clone(),
            name: "Payment capture".into(),
            description: "Capture a test payment.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "amount": { "type": "integer", "minimum": 1 }
                },
                "required": ["amount"],
                "additionalProperties": false
            }),
            execution_class: astra_core::ToolExecutionClass::SideEffecting,
            timeout_ms: 5_000,
            max_input_bytes: 1_024,
            max_output_bytes: 1_024,
            max_concurrent_calls: 1,
        };
        let registry = astra_core::ToolRegistry::new();
        registry
            .register(Arc::new(CountingLedgerTool {
                definition,
                calls: Arc::clone(&calls),
            }))
            .await
            .unwrap();

        let policy: Arc<dyn astra_core::ToolPolicy> = Arc::new(
            astra_core::ToolAllowlistPolicy::new([("assistant".into(), tool_id.clone())]),
        );
        let audit: Arc<dyn astra_core::ToolAuditSink> = store.clone();
        let engine =
            astra_core::ToolEngine::new(registry, policy, audit).with_approval_store(store.clone());

        let request = || astra_core::ToolExecutionRequest {
            tool_id: tool_id.clone(),
            context: astra_core::ToolExecutionContext {
                call_id: ToolCallId::new("turn-payment-tool-1").unwrap(),
                agent_id: "assistant".into(),
                session_id: None,
                turn_id: None,
                fencing_token: None,
            },
            input: serde_json::json!({"amount": 25}),
        };

        let unapproved = engine.execute(request()).await.unwrap_err();
        assert_eq!(
            unapproved.code(),
            astra_core::ToolErrorCode::ApprovalRequired
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);

        let approval = engine
            .request_approval(
                request(),
                ToolApprovalId::new("approval-payment-1").unwrap(),
                Duration::from_secs(300),
            )
            .await
            .unwrap();
        assert_eq!(approval.status, ToolApprovalStatus::Pending);
        assert_eq!(approval.summary, "Capture test payment for 25 cents");

        engine
            .decide_approval(
                approval.id.clone(),
                "operator-1".into(),
                ToolApprovalDecision::Approve,
            )
            .await
            .unwrap();

        let altered = astra_core::ToolExecutionRequest {
            input: serde_json::json!({"amount": 26}),
            ..request()
        };
        let mismatch = engine
            .execute_approved(altered, approval.id.clone())
            .await
            .unwrap_err();
        assert_eq!(mismatch.code(), astra_core::ToolErrorCode::ApprovalMismatch);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);

        let first = engine
            .execute_approved(request(), approval.id.clone())
            .await
            .unwrap();
        assert_eq!(first.output, serde_json::json!({"captured": true}));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

        let replay = engine
            .execute_approved(request(), approval.id.clone())
            .await
            .unwrap_err();
        assert_eq!(
            replay.code(),
            astra_core::ToolErrorCode::ApprovalAlreadyConsumed
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

        let stored_approval = ToolApprovalStore::get_approval(store.as_ref(), approval.id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored_approval.status, ToolApprovalStatus::Consumed);

        let execution = ToolExecutionLedger::get_execution(
            store.as_ref(),
            ToolCallId::new("turn-payment-tool-1").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(execution.status, ToolExecutionLedgerStatus::Completed);
    }

    #[tokio::test]
    async fn durable_tool_approval_survives_reopen_and_consumes_once() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("tool-approvals.sqlite");
        let options = SqliteStoreOptions::new(&path);
        let store = SqliteSessionStore::open(options.clone()).await.unwrap();

        let input = serde_json::json!({"amount": 25});
        let created = store
            .create_approval(approval_record(
                "approval-1",
                "turn-approval-tool-1",
                input.clone(),
                10_000,
                310_000,
            ))
            .await
            .unwrap();
        assert_eq!(created.status, ToolApprovalStatus::Pending);
        assert_eq!(created.tool_name, "Payment capture");
        assert_eq!(
            store
                .list_pending_approvals(11_000, 10)
                .await
                .unwrap()
                .len(),
            1
        );

        let approved = store
            .decide_approval(ToolApprovalDecisionRequest {
                approval_id: created.id.clone(),
                approver_id: "operator-1".into(),
                decision: ToolApprovalDecision::Approve,
                decided_at_ms: 12_000,
            })
            .await
            .unwrap();
        assert_eq!(approved.status, ToolApprovalStatus::Approved);

        // Host retries can supply a fresh timestamp; the original decision remains immutable.
        let repeated_decision = store
            .decide_approval(ToolApprovalDecisionRequest {
                approval_id: created.id.clone(),
                approver_id: "operator-1".into(),
                decision: ToolApprovalDecision::Approve,
                decided_at_ms: 12_100,
            })
            .await
            .unwrap();
        assert_eq!(repeated_decision.decided_at_ms, Some(12_000));

        store.close().await;

        let reopened = SqliteSessionStore::open(options).await.unwrap();
        let persisted = reopened
            .get_approval(created.id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.status, ToolApprovalStatus::Approved);
        assert_eq!(persisted.summary, "Capture invoice INV-42 for 2500 cents");

        let mismatch = reopened
            .consume_approval(consume_approval_request(
                "approval-1",
                "turn-approval-tool-1",
                serde_json::json!({"amount": 26}),
                13_000,
            ))
            .await
            .unwrap_err();
        assert_eq!(mismatch.code(), ToolApprovalStoreErrorCode::BindingMismatch);

        let consumed = reopened
            .consume_approval(consume_approval_request(
                "approval-1",
                "turn-approval-tool-1",
                input.clone(),
                13_000,
            ))
            .await
            .unwrap();
        assert_eq!(consumed.status, ToolApprovalStatus::Consumed);
        assert_eq!(consumed.consumed_at_ms, Some(13_000));

        let replay = reopened
            .consume_approval(consume_approval_request(
                "approval-1",
                "turn-approval-tool-1",
                input,
                13_100,
            ))
            .await
            .unwrap_err();
        assert_eq!(replay.code(), ToolApprovalStoreErrorCode::AlreadyConsumed);

        let columns = sqlx::query("PRAGMA table_info(tool_approvals)")
            .fetch_all(&reopened.pool)
            .await
            .unwrap();
        let column_names = columns
            .iter()
            .map(|row| row.try_get::<String, _>("name").unwrap())
            .collect::<Vec<_>>();
        assert!(!column_names.iter().any(|name| name == "input_json"));
        assert!(!column_names.iter().any(|name| name == "output_json"));
    }

    #[tokio::test]
    async fn tool_approval_rejection_and_expiry_are_terminal() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;

        let rejected = store
            .create_approval(approval_record(
                "approval-rejected",
                "call-rejected",
                serde_json::json!({"amount": 10}),
                1_000,
                301_000,
            ))
            .await
            .unwrap();
        let rejected = store
            .decide_approval(ToolApprovalDecisionRequest {
                approval_id: rejected.id.clone(),
                approver_id: "operator-2".into(),
                decision: ToolApprovalDecision::Reject,
                decided_at_ms: 1_200,
            })
            .await
            .unwrap();
        assert_eq!(rejected.status, ToolApprovalStatus::Rejected);

        let reject_consume = store
            .consume_approval(consume_approval_request(
                "approval-rejected",
                "call-rejected",
                serde_json::json!({"amount": 10}),
                1_300,
            ))
            .await
            .unwrap_err();
        assert_eq!(reject_consume.code(), ToolApprovalStoreErrorCode::Rejected);

        let expired = store
            .create_approval(approval_record(
                "approval-expired",
                "call-expired",
                serde_json::json!({"amount": 11}),
                2_000,
                2_500,
            ))
            .await
            .unwrap();
        let expire_result = store
            .decide_approval(ToolApprovalDecisionRequest {
                approval_id: expired.id.clone(),
                approver_id: "operator-2".into(),
                decision: ToolApprovalDecision::Approve,
                decided_at_ms: 2_500,
            })
            .await
            .unwrap_err();
        assert_eq!(expire_result.code(), ToolApprovalStoreErrorCode::Expired);
        let expired = store.get_approval(expired.id).await.unwrap().unwrap();
        assert_eq!(expired.status, ToolApprovalStatus::Expired);
    }

    #[tokio::test]
    async fn concurrent_approval_consumption_has_exactly_one_winner() {
        let directory = TempDir::new().unwrap();
        let store = Arc::new(
            SqliteSessionStore::open(
                SqliteStoreOptions::new(directory.path().join("concurrent-approvals.sqlite"))
                    .with_max_connections(8)
                    .with_busy_timeout(Duration::from_secs(20)),
            )
            .await
            .unwrap(),
        );
        let input = serde_json::json!({"amount": 500});
        let created = store
            .create_approval(approval_record(
                "approval-concurrent",
                "call-concurrent",
                input.clone(),
                10_000,
                310_000,
            ))
            .await
            .unwrap();
        store
            .decide_approval(ToolApprovalDecisionRequest {
                approval_id: created.id,
                approver_id: "operator-3".into(),
                decision: ToolApprovalDecision::Approve,
                decided_at_ms: 11_000,
            })
            .await
            .unwrap();

        let tasks = (0..12).map(|_| {
            let store = Arc::clone(&store);
            let input = input.clone();
            tokio::spawn(async move {
                store
                    .consume_approval(consume_approval_request(
                        "approval-concurrent",
                        "call-concurrent",
                        input,
                        12_000,
                    ))
                    .await
                    .is_ok()
            })
        });
        let mut successes = 0;
        for task in tasks {
            if task.await.unwrap() {
                successes += 1;
            }
        }
        assert_eq!(successes, 1);
        let final_record = store
            .get_approval(ToolApprovalId::new("approval-concurrent").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(final_record.status, ToolApprovalStatus::Consumed);
    }

    #[tokio::test]
    async fn active_memory_scan_is_ordered_cursor_paginated_and_filters_lifecycle() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;

        for (id, expires_at_ms) in [
            ("scan-a", None),
            ("scan-b", None),
            ("scan-c", Some(1_500)),
            ("scan-d", None),
        ] {
            MemoryStore::create_memory(
                &store,
                new_memory(MemoryFixture {
                    id,
                    namespace: MemoryNamespace::Shared,
                    kind: MemoryKind::Fact,
                    title: "Maintenance scan fixture",
                    content: "Active memory scan pagination fixture.",
                    tags: &["maintenance"],
                    created_at_ms: 1_000,
                    expires_at_ms,
                }),
            )
            .await
            .unwrap();
        }
        MemoryStore::archive_memory(
            &store,
            ArchiveMemoryRequest {
                id: MemoryId::new("scan-d").unwrap(),
                expected_version: 1,
                archived_at_ms: 1_800,
            },
        )
        .await
        .unwrap();

        let first = MemoryScanStore::scan_active_memories(
            &store,
            MemoryScanQuery {
                after_id: None,
                as_of_ms: 2_000,
                limit: 1,
            },
        )
        .await
        .unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].id.as_str(), "scan-a");

        let second = MemoryScanStore::scan_active_memories(
            &store,
            MemoryScanQuery {
                after_id: Some(first[0].id.clone()),
                as_of_ms: 2_000,
                limit: 10,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            second
                .iter()
                .map(|memory| memory.id.as_str())
                .collect::<Vec<_>>(),
            vec!["scan-b"]
        );
        store.close().await;
    }

    #[tokio::test]
    async fn maintenance_schedule_creation_is_idempotent_and_only_one_worker_claims_due_run() {
        let directory = TempDir::new().unwrap();
        let store = Arc::new(
            SqliteSessionStore::open(
                SqliteStoreOptions::new(directory.path().join("maintenance-claim.sqlite"))
                    .with_max_connections(8)
                    .with_busy_timeout(Duration::from_secs(20)),
            )
            .await
            .unwrap(),
        );
        let schedule = memory_maintenance_schedule("daily-memory-review", 1_000, 3);
        let created = MemoryMaintenanceStore::create_schedule(store.as_ref(), schedule.clone())
            .await
            .unwrap();
        let repeated = MemoryMaintenanceStore::create_schedule(store.as_ref(), schedule.clone())
            .await
            .unwrap();
        assert_eq!(created, repeated);

        let first_claim = MemoryMaintenanceStore::claim_due_run(
            store.as_ref(),
            schedule.id.clone(),
            "worker-a".into(),
            1_000,
        );
        let second_claim = MemoryMaintenanceStore::claim_due_run(
            store.as_ref(),
            schedule.id.clone(),
            "worker-b".into(),
            1_000,
        );
        let (first, second) = tokio::join!(first_claim, second_claim);
        let first = first.unwrap();
        let second = second.unwrap();
        assert_ne!(first.is_some(), second.is_some());
        let claimed = first.or(second).unwrap();
        assert_eq!(claimed.attempt_count, 1);
        assert_eq!(claimed.lease.fencing_token, 1);
        assert!(claimed.lease.is_active_at(1_001));
        store.close().await;
    }

    #[tokio::test]
    async fn maintenance_checkpoint_survives_reopen_and_expired_lease_takeover_fences_old_worker() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("maintenance-resume.sqlite");
        let schedule = memory_maintenance_schedule("resumable-maintenance", 1_000, 3);
        let store = SqliteSessionStore::open(
            SqliteStoreOptions::new(&path)
                .with_max_connections(8)
                .with_busy_timeout(Duration::from_secs(20)),
        )
        .await
        .unwrap();
        MemoryMaintenanceStore::create_schedule(&store, schedule.clone())
            .await
            .unwrap();

        let lease_one = MemoryMaintenanceStore::claim_due_run(
            &store,
            schedule.id.clone(),
            "worker-before-restart".into(),
            1_000,
        )
        .await
        .unwrap()
        .unwrap();
        let mut saved = lease_one.clone();
        saved.cursor_after = Some(MemoryId::new("memory-010").unwrap());
        saved.processed_count = 1;
        saved.skipped_without_duplicates = 1;
        MemoryMaintenanceStore::advance_checkpoint(&store, saved.clone(), 2_000)
            .await
            .unwrap();
        store.close().await;

        let reopened = SqliteSessionStore::open(
            SqliteStoreOptions::new(&path)
                .with_max_connections(8)
                .with_busy_timeout(Duration::from_secs(20)),
        )
        .await
        .unwrap();
        let lease_two = MemoryMaintenanceStore::claim_due_run(
            &reopened,
            schedule.id.clone(),
            "worker-after-restart".into(),
            12_000,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(lease_two.cursor_after, saved.cursor_after);
        assert_eq!(lease_two.processed_count, 1);
        assert_eq!(lease_two.skipped_without_duplicates, 1);
        assert_eq!(lease_two.attempt_count, 2);
        assert_eq!(
            lease_two.lease.fencing_token,
            lease_one.lease.fencing_token + 1
        );
        assert!(
            MemoryMaintenanceStore::advance_checkpoint(&reopened, saved, 12_001)
                .await
                .is_err()
        );

        let mut next = lease_two.clone();
        next.cursor_after = Some(MemoryId::new("memory-020").unwrap());
        next.processed_count = 2;
        next.skipped_without_duplicates = 2;
        MemoryMaintenanceStore::advance_checkpoint(&reopened, next, 12_001)
            .await
            .unwrap();
        reopened.close().await;
    }

    #[tokio::test]
    async fn maintenance_lease_renewal_extends_expiry_without_changing_fence() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let schedule = memory_maintenance_schedule("renewable-maintenance", 1_000, 3);
        MemoryMaintenanceStore::create_schedule(&store, schedule.clone())
            .await
            .unwrap();

        let original = MemoryMaintenanceStore::claim_due_run(
            &store,
            schedule.id.clone(),
            "worker-renew".into(),
            1_000,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(original.lease.expires_at_ms, 11_000);

        let renewed = MemoryMaintenanceStore::renew_lease(&store, original.lease.clone(), 5_000)
            .await
            .unwrap();
        assert_eq!(renewed.fencing_token, original.lease.fencing_token);
        assert_eq!(renewed.owner_id, original.lease.owner_id);
        assert_eq!(renewed.expires_at_ms, 15_000);
        assert!(!original.lease.is_active_at(12_000));
        assert!(renewed.is_active_at(12_000));

        assert!(
            MemoryMaintenanceStore::renew_lease(&store, renewed.clone(), 15_000)
                .await
                .is_err()
        );
        store.close().await;
    }

    #[tokio::test]
    async fn maintenance_retry_backoff_and_exhaustion_follow_schedule_max_attempts() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let schedule = memory_maintenance_schedule("retry-maintenance", 1_000, 2);
        MemoryMaintenanceStore::create_schedule(&store, schedule.clone())
            .await
            .unwrap();

        let first = MemoryMaintenanceStore::claim_due_run(
            &store,
            schedule.id.clone(),
            "worker-a".into(),
            1_000,
        )
        .await
        .unwrap()
        .unwrap();
        MemoryMaintenanceStore::fail_run(
            &store,
            first.lease.clone(),
            1_001,
            MemoryMaintenanceFailureCode::ScanFailed,
        )
        .await
        .unwrap();
        assert!(MemoryMaintenanceStore::claim_due_run(
            &store,
            schedule.id.clone(),
            "worker-b".into(),
            2_000,
        )
        .await
        .unwrap()
        .is_none());

        let second = MemoryMaintenanceStore::claim_due_run(
            &store,
            schedule.id.clone(),
            "worker-b".into(),
            2_001,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(second.attempt_count, 2);
        MemoryMaintenanceStore::fail_run(
            &store,
            second.lease.clone(),
            2_002,
            MemoryMaintenanceFailureCode::CandidateSourceFailed,
        )
        .await
        .unwrap();

        let run_status: String =
            sqlx::query_scalar("SELECT status FROM memory_maintenance_runs WHERE run_id = ?1")
                .bind(&second.lease.run_id)
                .fetch_one(&store.pool)
                .await
                .unwrap();
        assert_eq!(run_status, "failed");
        let updated_schedule = MemoryMaintenanceStore::get_schedule(&store, schedule.id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            updated_schedule.next_run_at_ms,
            2_002 + schedule.interval_ms
        );
        store.close().await;
    }

    #[tokio::test]
    async fn migrates_v3_database_to_v18_without_losing_execution_ledger() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("v3-to-v6.sqlite");
        let legacy = create_v1_database(&path, false).await;
        let mut transaction = legacy.begin().await.unwrap();
        create_schema_v2(&mut transaction).await.unwrap();
        create_schema_v3(&mut transaction).await.unwrap();
        transaction.commit().await.unwrap();

        sqlx::query(
            r#"
            INSERT INTO tool_execution_ledger (
                call_id, tool_id, agent_id, session_id, status, first_seen_at_ms,
                updated_at_ms, duration_ms, failure_code, execution_started, resolution
            ) VALUES ('legacy-call', 'legacy-tool', 'assistant', NULL, 'started',
                1200, 1200, NULL, NULL, 1, NULL)
            "#,
        )
        .execute(&legacy)
        .await
        .unwrap();
        legacy.close().await;

        let store = SqliteSessionStore::open(SqliteStoreOptions::new(&path))
            .await
            .unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(version, 18);

        let execution = store
            .get_execution(ToolCallId::new("legacy-call").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(execution.status, ToolExecutionLedgerStatus::Started);

        let approval_table_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM sqlite_master
                WHERE type = 'table' AND name = 'tool_approvals'
            )",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert!(approval_table_exists);

        let checkpoint_tables_exist: bool = sqlx::query_scalar(
            "SELECT
                EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'tool_execution_batches')
                AND EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'tool_execution_results')",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert!(checkpoint_tables_exist);
        let lease_table_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM sqlite_master
                WHERE type = 'table' AND name = 'conversation_turn_leases'
            )",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert!(lease_table_exists);
    }
    #[tokio::test]
    async fn migrates_v12_database_to_v18_without_losing_existing_sessions() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("v12-to-v13.sqlite");
        let legacy = create_v1_database(&path, false).await;
        let mut transaction = legacy.begin().await.unwrap();
        create_schema_v2(&mut transaction).await.unwrap();
        create_schema_v3(&mut transaction).await.unwrap();
        create_schema_v4(&mut transaction).await.unwrap();
        create_schema_v5(&mut transaction).await.unwrap();
        create_schema_v6(&mut transaction).await.unwrap();
        create_schema_v7(&mut transaction).await.unwrap();
        create_schema_v8(&mut transaction).await.unwrap();
        create_schema_v9(&mut transaction).await.unwrap();
        create_schema_v10(&mut transaction).await.unwrap();
        create_schema_v11(&mut transaction).await.unwrap();
        create_schema_v12(&mut transaction).await.unwrap();
        transaction.commit().await.unwrap();

        let legacy_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&legacy)
            .await
            .unwrap();
        assert_eq!(legacy_version, 12);
        legacy.close().await;

        let store = SqliteSessionStore::open(SqliteStoreOptions::new(&path))
            .await
            .unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(version, 18);

        let import_tables_exist: bool = sqlx::query_scalar(
            "SELECT
                EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'memory_import_batches')
                AND EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'memory_import_items')
                AND EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'memory_import_relationships')",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert!(import_tables_exist);

        let preserved_session: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM sessions WHERE id = 'legacy-session')")
                .fetch_one(&store.pool)
                .await
                .unwrap();
        let preserved_message: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM conversation_messages WHERE id = 'legacy-message')",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert!(preserved_session);
        assert!(preserved_message);
        store.close().await;
    }
}
