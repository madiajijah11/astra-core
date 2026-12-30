//! SQLite implementation of Astra Core's provider-neutral SessionStore port.
//!
//! This crate owns the SQL schema, connection policy, migrations, and transaction
//! boundaries. No SQLx or SQLite type is exposed by astra-core.

use anyhow::{bail, Context, Result};
use astra_core::{
    AssistantExecutionMetadata, BeginTurnRequest, CompleteTurnRequest, ConversationMessage,
    ConversationRole, ConversationTurn, ConversationTurnStore, FailTurnRequest, MessageId,
    MessageListQuery, NewConversationMessage, NewSession, PendingTurnQuery, Session, SessionId,
    SessionListQuery, SessionStatus, SessionStore, ToolAuditEvent, ToolAuditEventKind, ToolAuditSink,
    ToolCallId, ToolErrorCode, ToolExecutionLedger, ToolExecutionLedgerRecord,
    ToolExecutionLedgerStatus, ToolExecutionResolution,
    ToolId, TurnFailureCode, TurnId, TurnStatus, MAX_PAGE_SIZE,
};
use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteRow},
    Row, SqlitePool,
};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

const SCHEMA_VERSION: i64 = 3;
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
        }
        1 => {
            create_schema_v2(&mut transaction).await?;
            create_schema_v3(&mut transaction).await?;
        }
        2 => create_schema_v3(&mut transaction).await?,
        SCHEMA_VERSION => {}
        version => {
            bail!(
                "SQLite session database schema version {version} is unsupported; expected 0, 1, 2, or {SCHEMA_VERSION}"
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
              AND (
                  ?1 IS NULL
                  OR created_at_ms > ?1
                  OR (created_at_ms = ?1 AND turn_id > ?2)
              )
            ORDER BY created_at_ms ASC, turn_id ASC
            LIMIT ?3
            "#
        ))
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_core::{FinishReason, TokenUsage, MAX_PAGE_SIZE};
    use std::sync::Arc;
    use tempfile::TempDir;

    async fn open_store(directory: &TempDir) -> SqliteSessionStore {
        SqliteSessionStore::open(SqliteStoreOptions::new(
            directory.path().join("sessions.sqlite"),
        ))
        .await
        .unwrap()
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

        assert_eq!(version, 2);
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

        let first_page = store
            .list_pending_turns(PendingTurnQuery {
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
                after_created_at_ms: Some(first_page[0].created_at_ms),
                after_turn_id: Some(first_page[0].id.clone()),
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(next_page.len(), 1);
        assert_eq!(next_page[0].id.as_str(), "turn-b");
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
}
