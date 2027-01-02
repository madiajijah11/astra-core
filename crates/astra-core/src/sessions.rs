//! Provider-neutral session and conversation persistence contracts.
//!
//! Concrete database implementations belong in separate storage adapter crates.
//! This module defines only validated domain values and the asynchronous port.

use crate::agent::{AgentId, FinishReason, TokenUsage};
use anyhow::{bail, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{cmp::Ordering, fmt};

const MAX_IDENTIFIER_BYTES: usize = 128;
const MAX_TITLE_CHARS: usize = 200;
pub const MAX_PAGE_SIZE: u32 = 100;

/// Stable identifier for a persisted conversation session.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionId(String);

impl SessionId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_identifier(&value, "session_id")?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SessionId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Stable identifier for one persisted conversation message.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MessageId(String);

impl MessageId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_identifier(&value, "message_id")?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for MessageId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

fn validate_identifier(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{field} must not be empty");
    }
    if value != value.trim() {
        bail!("{field} must not contain leading or trailing whitespace");
    }
    if value.len() > MAX_IDENTIFIER_BYTES {
        bail!("{field} must not exceed {MAX_IDENTIFIER_BYTES} bytes");
    }
    if value.chars().any(char::is_control) {
        bail!("{field} must not contain control characters");
    }

    Ok(())
}

/// Lifecycle state for a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    Active,
    Archived,
}

/// Persisted session metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Session {
    pub id: SessionId,
    pub agent_id: AgentId,
    pub title: Option<String>,
    pub status: SessionStatus,
    /// UTC Unix timestamp in milliseconds.
    pub created_at_ms: i64,
    /// UTC Unix timestamp in milliseconds.
    pub updated_at_ms: i64,
    /// Incremented whenever session state changes.
    pub version: u64,
}

/// Input used to create a new session. The first version is assigned by the store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSession {
    pub id: SessionId,
    pub agent_id: AgentId,
    pub title: Option<String>,
    /// UTC Unix timestamp in milliseconds.
    pub created_at_ms: i64,
}

impl NewSession {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(self.id.as_str(), "session_id")?;
        validate_identifier(&self.agent_id, "agent_id")?;

        if self
            .title
            .as_ref()
            .is_some_and(|title| title.chars().count() > MAX_TITLE_CHARS)
        {
            bail!("session title must not exceed {MAX_TITLE_CHARS} characters");
        }
        if self.created_at_ms < 0 {
            bail!("session.created_at_ms must not be negative");
        }

        Ok(())
    }
}

impl Session {
    pub fn from_new(input: NewSession) -> Result<Self> {
        input.validate()?;
        Ok(Self {
            id: input.id,
            agent_id: input.agent_id,
            title: input.title,
            status: SessionStatus::Active,
            created_at_ms: input.created_at_ms,
            updated_at_ms: input.created_at_ms,
            version: 1,
        })
    }

    pub fn validate(&self) -> Result<()> {
        validate_identifier(self.id.as_str(), "session_id")?;
        validate_identifier(&self.agent_id, "agent_id")?;
        if self
            .title
            .as_ref()
            .is_some_and(|title| title.chars().count() > MAX_TITLE_CHARS)
        {
            bail!("session title must not exceed {MAX_TITLE_CHARS} characters");
        }
        if self.created_at_ms < 0 || self.updated_at_ms < self.created_at_ms {
            bail!("session timestamps are invalid");
        }
        if self.version == 0 {
            bail!("session.version must be greater than zero");
        }
        Ok(())
    }
}

/// Roles that can be durably stored in the initial conversation history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConversationRole {
    User,
    Assistant,
}

/// Normalized assistant execution metadata. No provider request or raw response is stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssistantExecutionMetadata {
    pub provider_id: String,
    pub model_id: String,
    pub finish_reason: FinishReason,
    pub usage: Option<TokenUsage>,
}

impl AssistantExecutionMetadata {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(&self.provider_id, "execution.provider_id")?;
        validate_identifier(&self.model_id, "execution.model_id")?;
        Ok(())
    }
}

/// An append-only conversation message with its store-assigned sequence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationMessage {
    pub id: MessageId,
    pub session_id: SessionId,
    /// One-based, monotonically increasing position within the session.
    pub sequence: u64,
    pub role: ConversationRole,
    pub content: String,
    /// UTC Unix timestamp in milliseconds.
    pub created_at_ms: i64,
    pub execution: Option<AssistantExecutionMetadata>,
}

impl ConversationMessage {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(self.id.as_str(), "message_id")?;
        validate_identifier(self.session_id.as_str(), "session_id")?;
        if self.sequence == 0 {
            bail!("message.sequence must be greater than zero");
        }
        if self.content.trim().is_empty() {
            bail!("message.content must not be empty");
        }
        if self.created_at_ms < 0 {
            bail!("message.created_at_ms must not be negative");
        }

        match (self.role, &self.execution) {
            (ConversationRole::User, Some(_)) => {
                bail!("user messages must not contain assistant execution metadata");
            }
            (ConversationRole::Assistant, Some(metadata)) => metadata.validate()?,
            (ConversationRole::Assistant, None) | (ConversationRole::User, None) => {}
        }

        Ok(())
    }
}

/// Input for appending a message. The store assigns the sequence number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewConversationMessage {
    pub id: MessageId,
    pub session_id: SessionId,
    pub role: ConversationRole,
    pub content: String,
    /// UTC Unix timestamp in milliseconds.
    pub created_at_ms: i64,
    pub execution: Option<AssistantExecutionMetadata>,
}

impl NewConversationMessage {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(self.id.as_str(), "message_id")?;
        validate_identifier(self.session_id.as_str(), "session_id")?;
        if self.content.trim().is_empty() {
            bail!("message.content must not be empty");
        }
        if self.created_at_ms < 0 {
            bail!("message.created_at_ms must not be negative");
        }

        match (self.role, &self.execution) {
            (ConversationRole::User, Some(_)) => {
                bail!("user messages must not contain assistant execution metadata");
            }
            (ConversationRole::Assistant, Some(metadata)) => metadata.validate()?,
            (ConversationRole::Assistant, None) | (ConversationRole::User, None) => {}
        }

        Ok(())
    }
}

/// Bounded, deterministic page of sessions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionListQuery {
    pub agent_id: Option<AgentId>,
    pub status: Option<SessionStatus>,
    pub offset: u64,
    /// Must be between 1 and MAX_PAGE_SIZE.
    pub limit: u32,
}

impl Default for SessionListQuery {
    fn default() -> Self {
        Self {
            agent_id: None,
            status: None,
            offset: 0,
            limit: 50,
        }
    }
}

impl SessionListQuery {
    pub fn validate(&self) -> Result<()> {
        if let Some(agent_id) = &self.agent_id {
            validate_identifier(agent_id, "agent_id")?;
        }
        validate_page_size(self.limit)
    }
}

/// Bounded message history query. Only messages after the supplied sequence are returned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageListQuery {
    pub session_id: SessionId,
    pub after_sequence: Option<u64>,
    /// Must be between 1 and MAX_PAGE_SIZE.
    pub limit: u32,
}

impl MessageListQuery {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(self.session_id.as_str(), "session_id")?;
        validate_page_size(self.limit)
    }
}

fn validate_page_size(limit: u32) -> Result<()> {
    if !(1..=MAX_PAGE_SIZE).contains(&limit) {
        bail!("page limit must be between 1 and {MAX_PAGE_SIZE}");
    }
    Ok(())
}

/// Persistence port owned by Astra Core.
///
/// Implementations must validate all inputs, allocate message sequence numbers,
/// and append the message atomically. Session listings are ordered by
/// (created_at_ms, id); message listings are ordered by ascending sequence.
/// Messages are append-only; session archival prevents later appends.
#[async_trait]
pub trait SessionStore: Send + Sync {
    async fn create_session(&self, session: NewSession) -> Result<Session>;

    async fn get_session(&self, session_id: SessionId) -> Result<Option<Session>>;

    async fn list_sessions(&self, query: SessionListQuery) -> Result<Vec<Session>>;

    /// Archive a session. Repeated archival is idempotent.
    async fn archive_session(&self, session_id: SessionId, archived_at_ms: i64) -> Result<Session>;

    async fn append_message(&self, message: NewConversationMessage) -> Result<ConversationMessage>;

    async fn list_messages(&self, query: MessageListQuery) -> Result<Vec<ConversationMessage>>;
}

/// Stable identifier for one durable conversation turn.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TurnId(String);

impl TurnId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_identifier(&value, "turn_id")?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TurnId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Sanitized, bounded failure category. Never put raw provider errors here.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TurnFailureCode(String);

impl TurnFailureCode {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_failure_code(&value)?;
        Ok(Self(value))
    }

    pub fn validate(&self) -> Result<()> {
        validate_failure_code(&self.0)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn validate_failure_code(value: &str) -> Result<()> {
    if value.is_empty() || value.len() > 64 {
        bail!("turn failure code must contain 1 to 64 ASCII characters");
    }
    if !value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        bail!("turn failure code may contain only ASCII letters, digits, '.', '_' and '-'");
    }
    Ok(())
}

/// Durable lifecycle state of one user-to-assistant interaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnStatus {
    Pending,
    Completed,
    Failed,
}

/// Durable turn record. A pending turn has a user message but no assistant result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationTurn {
    pub id: TurnId,
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub user_message_id: MessageId,
    pub assistant_message_id: Option<MessageId>,
    pub status: TurnStatus,
    /// UTC Unix timestamp in milliseconds.
    pub created_at_ms: i64,
    /// UTC Unix timestamp in milliseconds.
    pub updated_at_ms: i64,
    pub failure_code: Option<TurnFailureCode>,
    /// Incremented on each successful state transition.
    pub version: u64,
}

impl ConversationTurn {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(self.id.as_str(), "turn_id")?;
        validate_identifier(self.session_id.as_str(), "session_id")?;
        validate_identifier(&self.agent_id, "agent_id")?;
        validate_identifier(self.user_message_id.as_str(), "user_message_id")?;
        if let Some(message_id) = &self.assistant_message_id {
            validate_identifier(message_id.as_str(), "assistant_message_id")?;
            if message_id == &self.user_message_id {
                bail!("user and assistant message IDs must be different");
            }
        }
        if self.created_at_ms < 0 || self.updated_at_ms < self.created_at_ms {
            bail!("conversation turn timestamps are invalid");
        }
        if self.version == 0 {
            bail!("conversation turn version must be greater than zero");
        }

        match (self.status, &self.assistant_message_id, &self.failure_code) {
            (TurnStatus::Pending, None, None) | (TurnStatus::Completed, Some(_), None) => Ok(()),
            (TurnStatus::Failed, None, Some(failure_code)) => failure_code.validate(),
            _ => bail!("conversation turn fields do not match its lifecycle status"),
        }
    }
}

/// Atomically create a pending turn and append its user message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeginTurnRequest {
    pub id: TurnId,
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub user_message: NewConversationMessage,
}

impl BeginTurnRequest {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(self.id.as_str(), "turn_id")?;
        validate_identifier(self.session_id.as_str(), "session_id")?;
        validate_identifier(&self.agent_id, "agent_id")?;
        self.user_message.validate()?;

        if self.user_message.role != ConversationRole::User {
            bail!("begin turn requires a user message");
        }
        if self.user_message.session_id != self.session_id {
            bail!("user message session_id does not match turn session_id");
        }
        if self.user_message.execution.is_some() {
            bail!("user message must not contain assistant execution metadata");
        }
        Ok(())
    }

    pub fn created_at_ms(&self) -> i64 {
        self.user_message.created_at_ms
    }
}

/// Atomically append an assistant message and complete a pending turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteTurnRequest {
    pub turn_id: TurnId,
    pub assistant_message: NewConversationMessage,
    /// UTC Unix timestamp in milliseconds.
    pub completed_at_ms: i64,
}

impl CompleteTurnRequest {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(self.turn_id.as_str(), "turn_id")?;
        self.assistant_message.validate()?;
        if self.assistant_message.role != ConversationRole::Assistant {
            bail!("complete turn requires an assistant message");
        }
        if self.completed_at_ms < 0 {
            bail!("completed_at_ms must not be negative");
        }
        Ok(())
    }
}

/// Transition a pending turn to failed using a sanitized failure category.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailTurnRequest {
    pub turn_id: TurnId,
    /// UTC Unix timestamp in milliseconds.
    pub failed_at_ms: i64,
    pub failure_code: TurnFailureCode,
}

impl FailTurnRequest {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(self.turn_id.as_str(), "turn_id")?;
        if self.failed_at_ms < 0 {
            bail!("failed_at_ms must not be negative");
        }
        self.failure_code.validate()?;
        Ok(())
    }
}

/// Durable ownership lease for one pending conversation turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationTurnLease {
    pub turn_id: TurnId,
    pub owner_id: String,
    /// Monotonically increases whenever an expired lease is claimed by a new owner.
    pub fencing_token: u64,
    pub acquired_at_ms: i64,
    pub expires_at_ms: i64,
}

impl ConversationTurnLease {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(self.turn_id.as_str(), "turn_id")?;
        validate_identifier(&self.owner_id, "lease_owner_id")?;
        if self.fencing_token == 0
            || self.acquired_at_ms < 0
            || self.expires_at_ms <= self.acquired_at_ms
            || self.fencing_token > i64::MAX as u64
        {
            bail!("conversation turn lease fields are invalid");
        }
        Ok(())
    }

    pub fn is_active_at(&self, now_ms: i64) -> bool {
        now_ms >= self.acquired_at_ms && now_ms < self.expires_at_ms
    }

    pub fn matches_fence(&self, other: &Self) -> bool {
        self.turn_id == other.turn_id
            && self.owner_id == other.owner_id
            && self.fencing_token == other.fencing_token
    }
}

/// Cursor-based, bounded query for pending-turn recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingTurnQuery {
    /// Optional trusted agent filter applied by storage before pagination.
    pub agent_id: Option<AgentId>,
    pub after_created_at_ms: Option<i64>,
    pub after_turn_id: Option<TurnId>,
    /// Must be between 1 and MAX_PAGE_SIZE.
    pub limit: u32,
}

impl Default for PendingTurnQuery {
    fn default() -> Self {
        Self {
            agent_id: None,
            after_created_at_ms: None,
            after_turn_id: None,
            limit: 50,
        }
    }
}

impl PendingTurnQuery {
    pub fn validate(&self) -> Result<()> {
        validate_page_size(self.limit)?;
        if let Some(agent_id) = &self.agent_id {
            validate_identifier(agent_id, "agent_id")?;
        }
        match (self.after_created_at_ms, &self.after_turn_id) {
            (None, None) => Ok(()),
            (Some(timestamp), Some(turn_id)) => {
                if timestamp < 0 {
                    bail!("pending turn cursor timestamp must not be negative");
                }
                validate_identifier(turn_id.as_str(), "after_turn_id")
            }
            _ => bail!("pending turn cursor requires both timestamp and turn_id"),
        }
    }
}

/// Extension port for durable turn lifecycle operations.
///
/// Implementations must make begin (user message + pending record) and complete
/// (assistant message + completed record) atomic. A session may have at most one
/// pending turn, enforced by storage rather than only an in-process lock.
#[async_trait]
pub trait ConversationTurnStore: SessionStore {
    /// Begin a turn or return the identical existing pending turn for an idempotent retry.
    async fn begin_turn(&self, request: BeginTurnRequest) -> Result<ConversationTurn>;

    async fn get_turn(&self, turn_id: TurnId) -> Result<Option<ConversationTurn>>;

    /// Return pending turns ordered by (created_at_ms, turn_id), after an exclusive cursor.
    async fn list_pending_turns(&self, query: PendingTurnQuery) -> Result<Vec<ConversationTurn>>;

    /// Return messages from the most recent completed turns, in ascending message sequence.
    /// The limit counts turns; each returned turn contributes its user and assistant messages.
    async fn list_completed_turn_messages(
        &self,
        session_id: SessionId,
        limit: u32,
    ) -> Result<Vec<ConversationMessage>>;

    /// Atomically append the assistant message and move pending to completed.
    async fn complete_turn(&self, request: CompleteTurnRequest) -> Result<ConversationTurn>;

    /// Move pending to failed without persisting raw provider or transport errors.
    async fn fail_turn(&self, request: FailTurnRequest) -> Result<ConversationTurn>;

    async fn claim_turn_lease(
        &self,
        turn_id: TurnId,
        owner_id: String,
        now_ms: i64,
        ttl_ms: i64,
    ) -> Result<ConversationTurnLease>;

    async fn get_turn_lease(&self, turn_id: TurnId) -> Result<Option<ConversationTurnLease>>;

    async fn release_turn_lease(
        &self,
        lease: ConversationTurnLease,
        released_at_ms: i64,
    ) -> Result<bool>;

    async fn complete_turn_with_lease(
        &self,
        request: CompleteTurnRequest,
        lease: ConversationTurnLease,
    ) -> Result<ConversationTurn>;

    async fn fail_turn_with_lease(
        &self,
        request: FailTurnRequest,
        lease: ConversationTurnLease,
    ) -> Result<ConversationTurn>;

    async fn list_recoverable_pending_turns(
        &self,
        query: PendingTurnQuery,
        now_ms: i64,
    ) -> Result<Vec<ConversationTurn>>;
}

/// Compare sessions consistently across storage backends.
pub fn compare_sessions(left: &Session, right: &Session) -> Ordering {
    (left.created_at_ms, left.id.as_str()).cmp(&(right.created_at_ms, right.id.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        agent::{
            AgentEngine, AgentProfile, GenerationConfig, ModelProvider, ModelRequest,
            ModelResponse, ModelRoute, ModelStreamEvent,
        },
        conversation::{
            ConversationRequest, ConversationService, ConversationServiceConfig,
            ConversationStreamEvent,
        },
        memory::{
            InMemoryMemoryStore, MemoryEngine, MemoryId, MemoryKind, MemoryNamespace, MemoryOrigin,
            MemoryProvenance, NewMemory, UpdateMemoryRequest,
        },
        memory_context::{MemoryContextConfig, MemoryContextEngine},
        memory_context_snapshot::{
            ConversationMemoryContextSnapshot, ConversationMemoryContextSnapshotStore,
        },
    };
    use anyhow::Context;
    use async_trait::async_trait;
    use futures_util::StreamExt;
    use std::{collections::BTreeMap, sync::Arc};
    use tokio::sync::{Mutex as AsyncMutex, RwLock};

    #[derive(Default)]
    struct MemorySessionStore {
        sessions: RwLock<BTreeMap<SessionId, Session>>,
        messages: RwLock<BTreeMap<SessionId, Vec<ConversationMessage>>>,
        turns: RwLock<BTreeMap<TurnId, ConversationTurn>>,
        leases: RwLock<BTreeMap<TurnId, ConversationTurnLease>>,
        memory_context_snapshots: RwLock<BTreeMap<TurnId, ConversationMemoryContextSnapshot>>,
    }

    #[async_trait]
    impl SessionStore for MemorySessionStore {
        async fn create_session(&self, input: NewSession) -> Result<Session> {
            input.validate()?;
            let mut sessions = self.sessions.write().await;
            if sessions.contains_key(&input.id) {
                bail!("session '{}' already exists", input.id);
            }
            let session = Session::from_new(input)?;
            self.messages
                .write()
                .await
                .insert(session.id.clone(), Vec::new());
            sessions.insert(session.id.clone(), session.clone());
            Ok(session)
        }

        async fn get_session(&self, session_id: SessionId) -> Result<Option<Session>> {
            Ok(self.sessions.read().await.get(&session_id).cloned())
        }

        async fn list_sessions(&self, query: SessionListQuery) -> Result<Vec<Session>> {
            query.validate()?;
            let sessions = self.sessions.read().await;
            let mut values: Vec<_> = sessions
                .values()
                .filter(|session| {
                    query
                        .agent_id
                        .as_ref()
                        .map_or(true, |agent_id| &session.agent_id == agent_id)
                        && query.status.map_or(true, |status| session.status == status)
                })
                .cloned()
                .collect();
            values.sort_by(compare_sessions);
            let offset = usize::try_from(query.offset).unwrap_or(usize::MAX);
            Ok(values
                .into_iter()
                .skip(offset)
                .take(query.limit as usize)
                .collect())
        }

        async fn archive_session(
            &self,
            session_id: SessionId,
            archived_at_ms: i64,
        ) -> Result<Session> {
            if archived_at_ms < 0 {
                bail!("archived_at_ms must not be negative");
            }
            let mut sessions = self.sessions.write().await;
            if self
                .turns
                .read()
                .await
                .values()
                .any(|turn| turn.session_id == session_id && turn.status == TurnStatus::Pending)
            {
                bail!("session '{session_id}' has a pending turn and cannot be archived");
            }
            let session = sessions
                .get_mut(&session_id)
                .with_context(|| format!("session '{session_id}' does not exist"))?;
            if session.status == SessionStatus::Active {
                let next_version = session
                    .version
                    .checked_add(1)
                    .context("session version overflow")?;
                session.status = SessionStatus::Archived;
                session.updated_at_ms = session.updated_at_ms.max(archived_at_ms);
                session.version = next_version;
            }
            Ok(session.clone())
        }

        async fn append_message(
            &self,
            input: NewConversationMessage,
        ) -> Result<ConversationMessage> {
            input.validate()?;
            let mut sessions = self.sessions.write().await;
            let session = sessions
                .get_mut(&input.session_id)
                .with_context(|| format!("session '{}' does not exist", input.session_id))?;
            if session.status != SessionStatus::Active {
                bail!("session '{}' is archived", input.session_id);
            }

            let mut messages = self.messages.write().await;
            if messages
                .values()
                .flatten()
                .any(|message| message.id == input.id)
            {
                bail!("message '{}' already exists", input.id);
            }

            let session_messages = messages
                .get_mut(&input.session_id)
                .context("session message index is missing")?;
            let sequence = match session_messages.last() {
                Some(message) => message
                    .sequence
                    .checked_add(1)
                    .context("message sequence overflow")?,
                None => 1,
            };
            let message = ConversationMessage {
                id: input.id,
                session_id: input.session_id,
                sequence,
                role: input.role,
                content: input.content,
                created_at_ms: input.created_at_ms,
                execution: input.execution,
            };
            message.validate()?;

            session.updated_at_ms = session.updated_at_ms.max(message.created_at_ms);
            session.version = session
                .version
                .checked_add(1)
                .context("session version overflow")?;
            session_messages.push(message.clone());
            Ok(message)
        }

        async fn list_messages(&self, query: MessageListQuery) -> Result<Vec<ConversationMessage>> {
            query.validate()?;
            if !self.sessions.read().await.contains_key(&query.session_id) {
                bail!("session '{}' does not exist", query.session_id);
            }
            let messages = self.messages.read().await;
            let values = messages
                .get(&query.session_id)
                .context("session message index is missing")?;
            Ok(values
                .iter()
                .filter(|message| {
                    query
                        .after_sequence
                        .map_or(true, |sequence| message.sequence > sequence)
                })
                .take(query.limit as usize)
                .cloned()
                .collect())
        }
    }

    fn same_user_message(saved: &ConversationMessage, input: &NewConversationMessage) -> bool {
        saved.id == input.id
            && saved.session_id == input.session_id
            && saved.role == input.role
            && saved.content == input.content
            && saved.created_at_ms == input.created_at_ms
            && saved.execution == input.execution
    }

    fn same_assistant_message(saved: &ConversationMessage, input: &NewConversationMessage) -> bool {
        same_user_message(saved, input)
    }

    #[async_trait]
    impl ConversationTurnStore for MemorySessionStore {
        async fn begin_turn(&self, request: BeginTurnRequest) -> Result<ConversationTurn> {
            request.validate()?;

            // Lock order is always sessions -> messages -> turns.
            let mut sessions = self.sessions.write().await;
            let mut messages = self.messages.write().await;
            let mut turns = self.turns.write().await;

            if let Some(existing) = turns.get(&request.id) {
                if existing.status == TurnStatus::Pending
                    && existing.session_id == request.session_id
                    && existing.agent_id == request.agent_id
                    && existing.user_message_id == request.user_message.id
                {
                    let saved = messages
                        .get(&request.session_id)
                        .and_then(|items| {
                            items.iter().find(|item| item.id == request.user_message.id)
                        })
                        .context("pending turn user message is missing")?;
                    if same_user_message(saved, &request.user_message) {
                        return Ok(existing.clone());
                    }
                }
                bail!(
                    "turn '{}' already exists with a conflicting request or terminal status",
                    request.id
                );
            }

            let session = sessions
                .get_mut(&request.session_id)
                .with_context(|| format!("session '{}' does not exist", request.session_id))?;
            if session.status != SessionStatus::Active {
                bail!("session '{}' is archived", request.session_id);
            }
            if session.agent_id != request.agent_id {
                bail!("turn agent_id does not match the owning session agent");
            }
            if turns.values().any(|turn| {
                turn.session_id == request.session_id && turn.status == TurnStatus::Pending
            }) {
                bail!(
                    "session '{}' already has a pending turn",
                    request.session_id
                );
            }

            if messages
                .values()
                .flatten()
                .any(|message| message.id == request.user_message.id)
            {
                bail!("message '{}' already exists", request.user_message.id);
            }
            let session_messages = messages
                .get_mut(&request.session_id)
                .context("session message index is missing")?;

            let sequence = session_messages.last().map_or(Ok(1), |message| {
                message
                    .sequence
                    .checked_add(1)
                    .context("message sequence overflow")
            })?;
            let user_message = ConversationMessage {
                id: request.user_message.id.clone(),
                session_id: request.user_message.session_id.clone(),
                sequence,
                role: ConversationRole::User,
                content: request.user_message.content.clone(),
                created_at_ms: request.user_message.created_at_ms,
                execution: None,
            };
            user_message.validate()?;

            let turn = ConversationTurn {
                id: request.id.clone(),
                session_id: request.session_id.clone(),
                agent_id: request.agent_id.clone(),
                user_message_id: user_message.id.clone(),
                assistant_message_id: None,
                status: TurnStatus::Pending,
                created_at_ms: request.created_at_ms(),
                updated_at_ms: request.created_at_ms(),
                failure_code: None,
                version: 1,
            };
            turn.validate()?;

            let next_session_version = session
                .version
                .checked_add(1)
                .context("session version overflow")?;
            session.updated_at_ms = session.updated_at_ms.max(user_message.created_at_ms);
            session.version = next_session_version;
            session_messages.push(user_message);
            turns.insert(turn.id.clone(), turn.clone());
            Ok(turn)
        }

        async fn get_turn(&self, turn_id: TurnId) -> Result<Option<ConversationTurn>> {
            Ok(self.turns.read().await.get(&turn_id).cloned())
        }

        async fn list_pending_turns(
            &self,
            query: PendingTurnQuery,
        ) -> Result<Vec<ConversationTurn>> {
            query.validate()?;
            let turns = self.turns.read().await;
            let mut pending: Vec<_> = turns
                .values()
                .filter(|turn| {
                    if turn.status != TurnStatus::Pending {
                        return false;
                    }
                    if query
                        .agent_id
                        .as_ref()
                        .is_some_and(|agent_id| &turn.agent_id != agent_id)
                    {
                        return false;
                    }
                    match (query.after_created_at_ms, &query.after_turn_id) {
                        (Some(timestamp), Some(turn_id)) => {
                            (turn.created_at_ms, turn.id.as_str()) > (timestamp, turn_id.as_str())
                        }
                        _ => true,
                    }
                })
                .cloned()
                .collect();
            pending.sort_by(|left, right| {
                (left.created_at_ms, left.id.as_str())
                    .cmp(&(right.created_at_ms, right.id.as_str()))
            });
            Ok(pending.into_iter().take(query.limit as usize).collect())
        }

        async fn list_completed_turn_messages(
            &self,
            session_id: SessionId,
            limit: u32,
        ) -> Result<Vec<ConversationMessage>> {
            validate_identifier(session_id.as_str(), "session_id")?;
            validate_page_size(limit)?;

            // Keep the same messages -> turns lock order used by the lifecycle writer.
            let messages = self.messages.read().await;
            let turns = self.turns.read().await;
            let mut completed: Vec<_> = turns
                .values()
                .filter(|turn| {
                    turn.session_id == session_id && turn.status == TurnStatus::Completed
                })
                .cloned()
                .collect();
            completed.sort_by(|left, right| {
                (right.updated_at_ms, right.id.as_str())
                    .cmp(&(left.updated_at_ms, left.id.as_str()))
            });
            completed.truncate(limit as usize);

            let mut selected: Vec<_> = completed
                .iter()
                .flat_map(|turn| {
                    std::iter::once(turn.user_message_id.clone())
                        .chain(turn.assistant_message_id.iter().cloned())
                })
                .collect();
            selected.sort();
            let mut result: Vec<_> = messages
                .get(&session_id)
                .context("session message index is missing")?
                .iter()
                .filter(|message| selected.binary_search(&message.id).is_ok())
                .cloned()
                .collect();
            result.sort_by_key(|message| message.sequence);
            Ok(result)
        }

        async fn complete_turn(&self, request: CompleteTurnRequest) -> Result<ConversationTurn> {
            request.validate()?;

            // Lock order is always sessions -> messages -> turns.
            let mut sessions = self.sessions.write().await;
            let mut messages = self.messages.write().await;
            let mut turns = self.turns.write().await;
            let turn = turns
                .get(&request.turn_id)
                .with_context(|| format!("turn '{}' does not exist", request.turn_id))?
                .clone();

            if turn.status == TurnStatus::Completed {
                if turn.assistant_message_id.as_ref() == Some(&request.assistant_message.id) {
                    let saved = messages
                        .get(&turn.session_id)
                        .and_then(|items| {
                            items
                                .iter()
                                .find(|item| item.id == request.assistant_message.id)
                        })
                        .context("completed turn assistant message is missing")?;
                    if same_assistant_message(saved, &request.assistant_message)
                        && turn.updated_at_ms == request.completed_at_ms
                    {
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

            let session = sessions
                .get_mut(&turn.session_id)
                .with_context(|| format!("session '{}' does not exist", turn.session_id))?;
            if session.status != SessionStatus::Active {
                bail!("session '{}' is archived", turn.session_id);
            }
            if messages
                .values()
                .flatten()
                .any(|message| message.id == request.assistant_message.id)
            {
                bail!("message '{}' already exists", request.assistant_message.id);
            }
            let session_messages = messages
                .get_mut(&turn.session_id)
                .context("session message index is missing")?;

            let sequence = session_messages.last().map_or(Ok(1), |message| {
                message
                    .sequence
                    .checked_add(1)
                    .context("message sequence overflow")
            })?;
            let assistant_message = ConversationMessage {
                id: request.assistant_message.id.clone(),
                session_id: request.assistant_message.session_id.clone(),
                sequence,
                role: ConversationRole::Assistant,
                content: request.assistant_message.content.clone(),
                created_at_ms: request.assistant_message.created_at_ms,
                execution: request.assistant_message.execution.clone(),
            };
            assistant_message.validate()?;

            let next_session_version = session
                .version
                .checked_add(1)
                .context("session version overflow")?;
            let mut completed = turn;
            completed.assistant_message_id = Some(request.assistant_message.id);
            completed.status = TurnStatus::Completed;
            completed.updated_at_ms = request.completed_at_ms.max(completed.updated_at_ms);
            completed.version = completed
                .version
                .checked_add(1)
                .context("turn version overflow")?;
            completed.validate()?;

            session.updated_at_ms = session.updated_at_ms.max(assistant_message.created_at_ms);
            session.version = next_session_version;
            session_messages.push(assistant_message);
            turns.insert(completed.id.clone(), completed.clone());
            Ok(completed)
        }

        async fn fail_turn(&self, request: FailTurnRequest) -> Result<ConversationTurn> {
            request.validate()?;
            let mut sessions = self.sessions.write().await;
            let mut turns = self.turns.write().await;
            let turn = turns
                .get_mut(&request.turn_id)
                .with_context(|| format!("turn '{}' does not exist", request.turn_id))?;

            if turn.status == TurnStatus::Failed
                && turn.failure_code.as_ref() == Some(&request.failure_code)
                && turn.updated_at_ms == request.failed_at_ms
            {
                return Ok(turn.clone());
            }
            if turn.status != TurnStatus::Pending {
                bail!("turn '{}' is not pending", request.turn_id);
            }
            if request.failed_at_ms < turn.created_at_ms {
                bail!("failed_at_ms must not precede turn creation");
            }

            let session = sessions
                .get_mut(&turn.session_id)
                .with_context(|| format!("session '{}' does not exist", turn.session_id))?;
            let next_session_version = session
                .version
                .checked_add(1)
                .context("session version overflow")?;
            let next_turn_version = turn
                .version
                .checked_add(1)
                .context("turn version overflow")?;

            session.updated_at_ms = session.updated_at_ms.max(request.failed_at_ms);
            session.version = next_session_version;
            turn.status = TurnStatus::Failed;
            turn.failure_code = Some(request.failure_code);
            turn.updated_at_ms = request.failed_at_ms;
            turn.version = next_turn_version;
            turn.validate()?;
            Ok(turn.clone())
        }
        async fn claim_turn_lease(
            &self,
            turn_id: TurnId,
            owner_id: String,
            now_ms: i64,
            ttl_ms: i64,
        ) -> Result<ConversationTurnLease> {
            validate_identifier(&owner_id, "lease_owner_id")?;
            if now_ms < 0 || ttl_ms <= 0 || ttl_ms > 86_400_000 {
                bail!("conversation lease timestamp or TTL is invalid");
            }
            let expires_at_ms = now_ms
                .checked_add(ttl_ms)
                .context("conversation lease expiry overflow")?;
            let turn = self
                .get_turn(turn_id.clone())
                .await?
                .context("conversation turn does not exist")?;
            if turn.status != TurnStatus::Pending {
                bail!("only pending turns can be leased");
            }
            let mut leases = self.leases.write().await;
            let lease = match leases.get(&turn_id) {
                Some(existing)
                    if existing.expires_at_ms > now_ms && existing.owner_id != owner_id =>
                {
                    bail!("conversation turn is leased by another active worker");
                }
                Some(existing) if existing.expires_at_ms > now_ms => ConversationTurnLease {
                    turn_id: turn_id.clone(),
                    owner_id,
                    fencing_token: existing.fencing_token,
                    acquired_at_ms: existing.acquired_at_ms,
                    expires_at_ms,
                },
                Some(existing) => ConversationTurnLease {
                    turn_id: turn_id.clone(),
                    owner_id,
                    fencing_token: existing
                        .fencing_token
                        .checked_add(1)
                        .context("conversation lease fencing token overflow")?,
                    acquired_at_ms: now_ms,
                    expires_at_ms,
                },
                None => ConversationTurnLease {
                    turn_id: turn_id.clone(),
                    owner_id,
                    fencing_token: 1,
                    acquired_at_ms: now_ms,
                    expires_at_ms,
                },
            };
            lease.validate()?;
            leases.insert(turn_id, lease.clone());
            Ok(lease)
        }

        async fn get_turn_lease(&self, turn_id: TurnId) -> Result<Option<ConversationTurnLease>> {
            Ok(self.leases.read().await.get(&turn_id).cloned())
        }

        async fn release_turn_lease(
            &self,
            lease: ConversationTurnLease,
            released_at_ms: i64,
        ) -> Result<bool> {
            lease.validate()?;
            if released_at_ms < lease.acquired_at_ms {
                bail!("lease release timestamp precedes lease acquisition");
            }
            let release_at_ms = released_at_ms.max(
                lease
                    .acquired_at_ms
                    .checked_add(1)
                    .context("conversation lease acquisition timestamp cannot be released")?,
            );
            let mut leases = self.leases.write().await;
            let Some(existing) = leases.get_mut(&lease.turn_id) else {
                return Ok(false);
            };
            if !existing.matches_fence(&lease) {
                return Ok(false);
            }
            existing.expires_at_ms = existing.expires_at_ms.min(release_at_ms);
            Ok(true)
        }

        async fn complete_turn_with_lease(
            &self,
            request: CompleteTurnRequest,
            lease: ConversationTurnLease,
        ) -> Result<ConversationTurn> {
            lease.validate()?;
            if lease.turn_id != request.turn_id || !lease.is_active_at(request.completed_at_ms) {
                bail!("conversation turn lease is expired or does not match the request");
            }
            let leases = self.leases.read().await;
            let existing = leases
                .get(&lease.turn_id)
                .context("conversation turn lease does not exist")?;
            if !existing.matches_fence(&lease) || existing.expires_at_ms <= request.completed_at_ms
            {
                bail!("conversation turn lease fencing check failed");
            }
            self.complete_turn(request).await
        }

        async fn fail_turn_with_lease(
            &self,
            request: FailTurnRequest,
            lease: ConversationTurnLease,
        ) -> Result<ConversationTurn> {
            lease.validate()?;
            if lease.turn_id != request.turn_id || !lease.is_active_at(request.failed_at_ms) {
                bail!("conversation turn lease is expired or does not match the request");
            }
            let leases = self.leases.read().await;
            let existing = leases
                .get(&lease.turn_id)
                .context("conversation turn lease does not exist")?;
            if !existing.matches_fence(&lease) || existing.expires_at_ms <= request.failed_at_ms {
                bail!("conversation turn lease fencing check failed");
            }
            self.fail_turn(request).await
        }

        async fn list_recoverable_pending_turns(
            &self,
            query: PendingTurnQuery,
            now_ms: i64,
        ) -> Result<Vec<ConversationTurn>> {
            query.validate()?;
            if now_ms < 0 {
                bail!("recovery query timestamp must not be negative");
            }
            let pending = self.list_pending_turns(query).await?;
            let leases = self.leases.read().await;
            Ok(pending
                .into_iter()
                .filter(|turn| {
                    leases
                        .get(&turn.id)
                        .map_or(true, |lease| lease.expires_at_ms <= now_ms)
                })
                .collect())
        }
    }

    #[async_trait]
    impl ConversationMemoryContextSnapshotStore for MemorySessionStore {
        async fn get_memory_context_snapshot(
            &self,
            turn_id: TurnId,
        ) -> Result<Option<ConversationMemoryContextSnapshot>> {
            Ok(self
                .memory_context_snapshots
                .read()
                .await
                .get(&turn_id)
                .cloned())
        }

        async fn create_memory_context_snapshot(
            &self,
            snapshot: ConversationMemoryContextSnapshot,
            lease: ConversationTurnLease,
            persisted_at_ms: i64,
        ) -> Result<ConversationMemoryContextSnapshot> {
            snapshot.validate()?;
            lease.validate()?;
            if snapshot.turn_id != lease.turn_id
                || snapshot.created_at_ms != persisted_at_ms
                || !lease.is_active_at(persisted_at_ms)
            {
                bail!("memory-context snapshot lease or timestamp is invalid");
            }

            let turn = self
                .turns
                .read()
                .await
                .get(&snapshot.turn_id)
                .cloned()
                .context("memory-context snapshot turn does not exist")?;
            if turn.status != TurnStatus::Pending
                || turn.session_id != snapshot.session_id
                || turn.agent_id != snapshot.agent_id
                || turn.created_at_ms != snapshot.retrieval_as_of_ms
            {
                bail!("memory-context snapshot does not match the pending turn");
            }

            let leases = self.leases.read().await;
            let current_lease = leases
                .get(&snapshot.turn_id)
                .context("memory-context snapshot turn lease does not exist")?;
            if !current_lease.matches_fence(&lease)
                || current_lease.expires_at_ms <= persisted_at_ms
            {
                bail!("memory-context snapshot turn lease fencing check failed");
            }
            drop(leases);

            let mut snapshots = self.memory_context_snapshots.write().await;
            if let Some(existing) = snapshots.get(&snapshot.turn_id) {
                if existing.session_id != snapshot.session_id
                    || existing.agent_id != snapshot.agent_id
                    || existing.query_sha256 != snapshot.query_sha256
                    || existing.retrieval_as_of_ms != snapshot.retrieval_as_of_ms
                    || existing.format_version != snapshot.format_version
                {
                    bail!(
                        "conversation turn is already bound to a different memory-context snapshot"
                    );
                }
                return Ok(existing.clone());
            }

            snapshots.insert(snapshot.turn_id.clone(), snapshot.clone());
            Ok(snapshot)
        }
    }

    fn new_session(id: &str) -> NewSession {
        NewSession {
            id: SessionId::new(id).unwrap(),
            agent_id: "assistant".into(),
            title: Some("Test conversation".into()),
            created_at_ms: 1_000,
        }
    }

    fn user_message(id: &str, session_id: &str, content: &str) -> NewConversationMessage {
        NewConversationMessage {
            id: MessageId::new(id).unwrap(),
            session_id: SessionId::new(session_id).unwrap(),
            role: ConversationRole::User,
            content: content.into(),
            created_at_ms: 1_001,
            execution: None,
        }
    }

    fn begin_request(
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
                usage: None,
            }),
        }
    }

    #[test]
    fn validates_turn_ids_failure_codes_and_lifecycle_invariants() {
        assert!(TurnId::new(" ").is_err());
        assert!(TurnFailureCode::new("provider error with secret").is_err());
        assert!(TurnFailureCode::new("x".repeat(65)).is_err());
        assert!(TurnFailureCode::new("provider_timeout").is_ok());

        let mut pending = ConversationTurn {
            id: TurnId::new("turn-1").unwrap(),
            session_id: SessionId::new("session-1").unwrap(),
            agent_id: "assistant".into(),
            user_message_id: MessageId::new("user-1").unwrap(),
            assistant_message_id: None,
            status: TurnStatus::Pending,
            created_at_ms: 1_001,
            updated_at_ms: 1_001,
            failure_code: None,
            version: 1,
        };
        assert!(pending.validate().is_ok());
        pending.status = TurnStatus::Completed;
        assert!(pending.validate().is_err());

        let invalid_failure_code: TurnFailureCode =
            toml::Value::String("provider error with secret".into())
                .try_into()
                .unwrap();
        let mut failed = ConversationTurn {
            status: TurnStatus::Failed,
            failure_code: Some(invalid_failure_code),
            ..pending.clone()
        };
        assert!(failed.validate().is_err());

        failed.status = TurnStatus::Completed;
        failed.failure_code = None;
        failed.assistant_message_id = Some(failed.user_message_id.clone());
        assert!(failed.validate().is_err());
    }

    #[tokio::test]
    async fn begins_turn_and_persists_user_message_together() {
        let store = MemorySessionStore::default();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();

        let turn = store
            .begin_turn(begin_request("turn-1", "session-1", "user-1", "Hello"))
            .await
            .unwrap();
        let messages = store
            .list_messages(MessageListQuery {
                session_id: turn.session_id.clone(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();

        assert_eq!(turn.status, TurnStatus::Pending);
        assert_eq!(turn.version, 1);
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].id, turn.user_message_id);
        assert_eq!(messages[0].role, ConversationRole::User);
    }

    #[tokio::test]
    async fn begin_turn_is_idempotent_without_duplicate_user_message() {
        let store = MemorySessionStore::default();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        let request = begin_request("turn-1", "session-1", "user-1", "Hello");

        let first = store.begin_turn(request.clone()).await.unwrap();
        let retry = store.begin_turn(request).await.unwrap();
        let messages = store
            .list_messages(MessageListQuery {
                session_id: first.session_id.clone(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();

        assert_eq!(first, retry);
        assert_eq!(messages.len(), 1);
    }

    #[tokio::test]
    async fn rejects_second_pending_turn_and_agent_mismatch() {
        let store = MemorySessionStore::default();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        store
            .begin_turn(begin_request("turn-1", "session-1", "user-1", "First"))
            .await
            .unwrap();

        assert!(store
            .begin_turn(begin_request("turn-2", "session-1", "user-2", "Second"))
            .await
            .is_err());
        assert!(store
            .archive_session(SessionId::new("session-1").unwrap(), 1_500)
            .await
            .is_err());

        let mut mismatch = begin_request("turn-3", "session-1", "user-3", "Wrong agent");
        mismatch.agent_id = "another-agent".into();
        assert!(store.begin_turn(mismatch).await.is_err());

        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);
    }

    #[tokio::test]
    async fn completes_turn_and_assistant_message_together() {
        let store = MemorySessionStore::default();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        store
            .begin_turn(begin_request("turn-1", "session-1", "user-1", "Hello"))
            .await
            .unwrap();

        let request = CompleteTurnRequest {
            turn_id: TurnId::new("turn-1").unwrap(),
            assistant_message: assistant_message("assistant-1", "session-1", "Hello back"),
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

        assert_eq!(completed.status, TurnStatus::Completed);
        assert_eq!(
            completed.assistant_message_id.as_ref().unwrap().as_str(),
            "assistant-1"
        );
        assert_eq!(completed.version, 2);
        assert_eq!(completed, retry);
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[1].role, ConversationRole::Assistant);
    }

    #[tokio::test]
    async fn complete_turn_rejects_wrong_session_and_invalid_timestamps() {
        let store = MemorySessionStore::default();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        store
            .begin_turn(begin_request("turn-1", "session-1", "user-1", "Hello"))
            .await
            .unwrap();

        let wrong_session = store
            .complete_turn(CompleteTurnRequest {
                turn_id: TurnId::new("turn-1").unwrap(),
                assistant_message: assistant_message("assistant-1", "other-session", "Wrong"),
                completed_at_ms: 1_300,
            })
            .await;
        assert!(wrong_session.is_err());

        let early_timestamp = store
            .complete_turn(CompleteTurnRequest {
                turn_id: TurnId::new("turn-1").unwrap(),
                assistant_message: NewConversationMessage {
                    created_at_ms: 900,
                    ..assistant_message("assistant-2", "session-1", "Too early")
                },
                completed_at_ms: 1_300,
            })
            .await;
        assert!(early_timestamp.is_err());

        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);
    }

    #[tokio::test]
    async fn failed_turn_is_terminal_and_stores_only_safe_failure_code() {
        let store = MemorySessionStore::default();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        store
            .begin_turn(begin_request("turn-1", "session-1", "user-1", "Hello"))
            .await
            .unwrap();

        let failure = FailTurnRequest {
            turn_id: TurnId::new("turn-1").unwrap(),
            failed_at_ms: 1_250,
            failure_code: TurnFailureCode::new("provider_timeout").unwrap(),
        };
        let failed = store.fail_turn(failure.clone()).await.unwrap();
        let retry = store.fail_turn(failure).await.unwrap();
        assert_eq!(failed.status, TurnStatus::Failed);
        assert_eq!(
            failed.failure_code.as_ref().unwrap().as_str(),
            "provider_timeout"
        );
        assert_eq!(failed.version, 2);
        assert_eq!(failed, retry);

        assert!(store
            .complete_turn(CompleteTurnRequest {
                turn_id: TurnId::new("turn-1").unwrap(),
                assistant_message: assistant_message("assistant-1", "session-1", "Late"),
                completed_at_ms: 1_300,
            })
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
        assert_eq!(
            messages.len(),
            1,
            "failed turn must not create an assistant message"
        );
    }

    #[tokio::test]
    async fn pending_turn_recovery_is_ordered_and_cursor_paginated() {
        let store = MemorySessionStore::default();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        store
            .begin_turn(begin_request("turn-a", "session-1", "user-a", "A"))
            .await
            .unwrap();

        // Complete the first turn so a second pending turn can be created in the same session.
        store
            .complete_turn(CompleteTurnRequest {
                turn_id: TurnId::new("turn-a").unwrap(),
                assistant_message: assistant_message("assistant-a", "session-1", "A done"),
                completed_at_ms: 1_300,
            })
            .await
            .unwrap();
        store
            .begin_turn(begin_request("turn-b", "session-1", "user-b", "B"))
            .await
            .unwrap();

        store
            .create_session(NewSession {
                id: SessionId::new("foreign-session").unwrap(),
                agent_id: "another-agent".into(),
                title: Some("Foreign agent session".into()),
                created_at_ms: 1_000,
            })
            .await
            .unwrap();
        let mut foreign_turn = begin_request(
            "aaa-foreign-turn",
            "foreign-session",
            "foreign-user",
            "Foreign",
        );
        foreign_turn.agent_id = "another-agent".into();
        store.begin_turn(foreign_turn).await.unwrap();

        let page = store
            .list_pending_turns(PendingTurnQuery {
                agent_id: Some("assistant".into()),
                ..PendingTurnQuery::default()
            })
            .await
            .unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].id.as_str(), "turn-b");

        let cursor = PendingTurnQuery {
            agent_id: Some("assistant".into()),
            after_created_at_ms: Some(page[0].created_at_ms),
            after_turn_id: Some(page[0].id.clone()),
            limit: 10,
        };
        assert!(store.list_pending_turns(cursor).await.unwrap().is_empty());
        let global = store
            .list_pending_turns(PendingTurnQuery::default())
            .await
            .unwrap();
        assert_eq!(global.len(), 2);
        assert!(global.iter().any(|turn| turn.agent_id == "another-agent"));
    }

    #[tokio::test]
    async fn concurrent_begin_turn_allows_only_one_pending_turn() {
        let store = Arc::new(MemorySessionStore::default());
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();

        let first_store = Arc::clone(&store);
        let second_store = Arc::clone(&store);
        let first = tokio::spawn(async move {
            first_store
                .begin_turn(begin_request("turn-1", "session-1", "user-1", "First"))
                .await
        });
        let second = tokio::spawn(async move {
            second_store
                .begin_turn(begin_request("turn-2", "session-1", "user-2", "Second"))
                .await
        });
        let results = [first.await.unwrap(), second.await.unwrap()];
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);

        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);
    }

    #[tokio::test]
    async fn rejects_invalid_turn_role_and_partial_recovery_cursor() {
        let store = MemorySessionStore::default();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();

        let mut request = begin_request("turn-1", "session-1", "message-1", "Hello");
        request.user_message.role = ConversationRole::Assistant;
        assert!(request.validate().is_err());

        let partial_cursor = PendingTurnQuery {
            agent_id: None,
            after_created_at_ms: Some(1_000),
            after_turn_id: None,
            limit: 10,
        };
        assert!(partial_cursor.validate().is_err());

        assert!(store
            .list_pending_turns(PendingTurnQuery {
                agent_id: None,
                after_created_at_ms: None,
                after_turn_id: None,
                limit: MAX_PAGE_SIZE + 1,
            })
            .await
            .is_err());
    }

    #[test]
    fn validates_identifiers_and_page_bounds() {
        assert!(SessionId::new(" ").is_err());
        assert!(MessageId::new("invalid\nid").is_err());
        assert!(SessionId::new(" x").is_err());
        assert!(SessionListQuery {
            limit: MAX_PAGE_SIZE + 1,
            ..SessionListQuery::default()
        }
        .validate()
        .is_err());
    }

    #[tokio::test]
    async fn creates_and_retrieves_a_session() {
        let store = MemorySessionStore::default();
        let created = store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        assert_eq!(created.status, SessionStatus::Active);
        assert_eq!(created.version, 1);
        assert_eq!(
            store
                .get_session(SessionId::new("session-1").unwrap())
                .await
                .unwrap(),
            Some(created)
        );
    }

    #[tokio::test]
    async fn rejects_duplicate_session_ids() {
        let store = MemorySessionStore::default();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        assert!(store
            .create_session(new_session("session-1"))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn appends_messages_with_monotonic_sequences() {
        let store = MemorySessionStore::default();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();

        let first = store
            .append_message(user_message("message-1", "session-1", "Hello"))
            .await
            .unwrap();
        let second = store
            .append_message(user_message("message-2", "session-1", "Again"))
            .await
            .unwrap();

        assert_eq!(first.sequence, 1);
        assert_eq!(second.sequence, 2);
    }

    #[tokio::test]
    async fn message_pagination_is_ordered_and_bounded() {
        let store = MemorySessionStore::default();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        for index in 1..=5 {
            store
                .append_message(user_message(
                    &format!("message-{index}"),
                    "session-1",
                    "Hello",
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
    async fn archives_are_idempotent_and_block_appends() {
        let store = MemorySessionStore::default();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        let id = SessionId::new("session-1").unwrap();

        let archived = store.archive_session(id.clone(), 2_000).await.unwrap();
        assert_eq!(archived.status, SessionStatus::Archived);
        assert_eq!(archived.version, 2);
        let archived_again = store.archive_session(id, 3_000).await.unwrap();
        assert_eq!(archived_again.version, 2);
        assert!(store
            .append_message(user_message("message-1", "session-1", "No longer allowed"))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn rejects_invalid_message_content_and_missing_sessions() {
        let store = MemorySessionStore::default();
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        assert!(store
            .append_message(user_message("message-1", "session-1", "  "))
            .await
            .is_err());
        assert!(store
            .append_message(user_message("message-2", "missing", "Hello"))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn concurrent_appends_receive_unique_sequences() {
        let store = Arc::new(MemorySessionStore::default());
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
                        "Concurrent message",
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
    #[derive(Debug, Clone, Copy, Default)]
    enum ConversationMockStreamBehavior {
        #[default]
        Normal,
        FailToStart,
        StallAfterDelta,
        EndWithoutCompletion,
    }

    struct ConversationMockProvider {
        requests: AsyncMutex<Vec<crate::agent::ModelRequest>>,
        should_fail: bool,
        stream_behavior: AsyncMutex<ConversationMockStreamBehavior>,
    }

    #[async_trait]
    impl ModelProvider for ConversationMockProvider {
        fn provider_id(&self) -> &str {
            "conversation-mock"
        }

        async fn generate(&self, request: ModelRequest) -> Result<ModelResponse> {
            self.requests.lock().await.push(request);
            if self.should_fail {
                bail!("mock provider failed with a private diagnostic");
            }
            Ok(ModelResponse {
                content: "Generated conversation answer".into(),
                finish_reason: FinishReason::Stop,
                usage: Some(TokenUsage {
                    input_tokens: 12,
                    output_tokens: 5,
                }),
                tool_calls: Vec::new(),
            })
        }

        async fn stream(&self, request: ModelRequest) -> Result<crate::agent::ModelEventStream> {
            self.requests.lock().await.push(request);
            match *self.stream_behavior.lock().await {
                ConversationMockStreamBehavior::Normal => {
                    Ok(Box::pin(futures_util::stream::iter(vec![
                        Ok(ModelStreamEvent::TextDelta("Generated ".into())),
                        Ok(ModelStreamEvent::TextDelta("streamed answer".into())),
                        Ok(ModelStreamEvent::Completed {
                            finish_reason: FinishReason::Stop,
                            usage: Some(TokenUsage {
                                input_tokens: 12,
                                output_tokens: 5,
                            }),
                        }),
                    ])))
                }
                ConversationMockStreamBehavior::FailToStart => {
                    bail!("mock stream failed with a private diagnostic")
                }
                ConversationMockStreamBehavior::StallAfterDelta => {
                    Ok(Box::pin(async_stream::stream! {
                        yield Ok(ModelStreamEvent::TextDelta("partial".into()));
                        std::future::pending::<()>().await;
                    }))
                }
                ConversationMockStreamBehavior::EndWithoutCompletion => {
                    Ok(Box::pin(futures_util::stream::iter(vec![Ok(
                        ModelStreamEvent::TextDelta("partial".into()),
                    )])))
                }
            }
        }
    }

    fn conversation_agent_profile(timeout_seconds: u64) -> AgentProfile {
        AgentProfile {
            id: "assistant".into(),
            name: "Conversation assistant".into(),
            description: "Conversation service test profile".into(),
            system_prompt: "You are Astra.".into(),
            model: ModelRoute {
                provider: "conversation-mock".into(),
                model: "conversation-test-model".into(),
            },
            generation: GenerationConfig {
                temperature: Some(0.1),
                max_output_tokens: 128,
            },
            timeout_seconds,
        }
    }

    struct ConversationToolStreamProvider {
        requests: AsyncMutex<Vec<ModelRequest>>,
    }

    #[async_trait]
    impl ModelProvider for ConversationToolStreamProvider {
        fn provider_id(&self) -> &str {
            "conversation-tool-stream-mock"
        }

        async fn generate(&self, _request: ModelRequest) -> Result<ModelResponse> {
            bail!("streaming conversation fixture must use stream")
        }

        async fn stream(&self, request: ModelRequest) -> Result<crate::agent::ModelEventStream> {
            let has_tool_exchange = !request.tool_exchanges.is_empty();
            self.requests.lock().await.push(request);

            let events = if has_tool_exchange {
                vec![
                    Ok(ModelStreamEvent::TextDelta("Astra found ".into())),
                    Ok(ModelStreamEvent::TextDelta("the requested record.".into())),
                    Ok(ModelStreamEvent::Completed {
                        finish_reason: FinishReason::Stop,
                        usage: Some(TokenUsage {
                            input_tokens: 18,
                            output_tokens: 6,
                        }),
                    }),
                ]
            } else {
                vec![
                    Ok(ModelStreamEvent::ToolCallDelta(crate::ModelToolCallDelta {
                        index: 0,
                        id: Some("provider-conversation-call-1".into()),
                        name: Some("astra_tool_0".into()),
                        arguments_delta: "{\"query\":".into(),
                    })),
                    Ok(ModelStreamEvent::ToolCallDelta(crate::ModelToolCallDelta {
                        index: 0,
                        id: None,
                        name: None,
                        arguments_delta: "\"Astra\"}".into(),
                    })),
                    Ok(ModelStreamEvent::Completed {
                        finish_reason: FinishReason::Other,
                        usage: Some(TokenUsage {
                            input_tokens: 10,
                            output_tokens: 3,
                        }),
                    }),
                ]
            };
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    struct ConversationReadOnlyTool {
        definition: crate::ToolDefinition,
        calls: Arc<AsyncMutex<Vec<serde_json::Value>>>,
    }

    #[async_trait]
    impl crate::ToolHandler for ConversationReadOnlyTool {
        fn definition(&self) -> &crate::ToolDefinition {
            &self.definition
        }

        async fn execute(
            &self,
            _context: crate::ToolExecutionContext,
            input: serde_json::Value,
        ) -> Result<serde_json::Value> {
            self.calls.lock().await.push(input);
            Ok(serde_json::json!({"matches": ["Astra Core"]}))
        }
    }

    async fn conversation_tool_stream_service(
        store: Arc<MemorySessionStore>,
    ) -> (
        ConversationService,
        Arc<ConversationToolStreamProvider>,
        Arc<AsyncMutex<Vec<serde_json::Value>>>,
    ) {
        let engine = Arc::new(AgentEngine::new());
        let provider = Arc::new(ConversationToolStreamProvider {
            requests: AsyncMutex::new(Vec::new()),
        });
        engine.register_provider(provider.clone()).await.unwrap();
        let mut profile = conversation_agent_profile(5);
        profile.model.provider = "conversation-tool-stream-mock".into();
        engine.register_agent(profile).await.unwrap();

        let tool_id = crate::ToolId::new("knowledge.lookup").unwrap();
        let definition = crate::ToolDefinition {
            id: tool_id.clone(),
            name: "Knowledge lookup".into(),
            description: "Find a read-only knowledge entry.".into(),
            input_schema: serde_json::json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": { "query": { "type": "string", "minLength": 1 } },
                "required": ["query"],
                "additionalProperties": false
            }),
            execution_class: crate::ToolExecutionClass::ReadOnly,
            timeout_ms: 1_000,
            max_input_bytes: 1_024,
            max_output_bytes: 1_024,
            max_concurrent_calls: 1,
        };
        let calls = Arc::new(AsyncMutex::new(Vec::new()));
        let registry = crate::ToolRegistry::new();
        registry
            .register(Arc::new(ConversationReadOnlyTool {
                definition,
                calls: Arc::clone(&calls),
            }))
            .await
            .unwrap();
        let policy: Arc<dyn crate::ToolPolicy> = Arc::new(crate::ToolAllowlistPolicy::new([(
            "assistant".into(),
            tool_id,
        )]));
        let audit: Arc<dyn crate::ToolAuditSink> = Arc::new(crate::InMemoryToolAuditSink::new());
        let tool_engine = Arc::new(crate::ToolEngine::new(registry, policy, audit));
        let store_port: Arc<dyn ConversationTurnStore> = store;
        let service = ConversationService::with_tool_engine(
            engine,
            store_port,
            tool_engine,
            ConversationServiceConfig {
                history_turn_limit: 10,
            },
            crate::AgentToolUseConfig::default(),
        )
        .unwrap();
        (service, provider, calls)
    }

    async fn conversation_service(
        store: Arc<MemorySessionStore>,
        should_fail: bool,
        history_turn_limit: u32,
    ) -> (ConversationService, Arc<ConversationMockProvider>) {
        conversation_service_with_timeout(store, should_fail, history_turn_limit, 5).await
    }

    async fn conversation_service_with_timeout(
        store: Arc<MemorySessionStore>,
        should_fail: bool,
        history_turn_limit: u32,
        timeout_seconds: u64,
    ) -> (ConversationService, Arc<ConversationMockProvider>) {
        let engine = Arc::new(AgentEngine::new());
        let provider = Arc::new(ConversationMockProvider {
            requests: AsyncMutex::new(Vec::new()),
            should_fail,
            stream_behavior: AsyncMutex::new(ConversationMockStreamBehavior::Normal),
        });
        engine.register_provider(provider.clone()).await.unwrap();
        engine
            .register_agent(conversation_agent_profile(timeout_seconds))
            .await
            .unwrap();
        let store_port: Arc<dyn ConversationTurnStore> = store;
        let service = ConversationService::with_config(
            engine,
            store_port,
            ConversationServiceConfig { history_turn_limit },
        )
        .unwrap();
        (service, provider)
    }

    fn conversation_request(
        turn_id: &str,
        user_message_id: &str,
        assistant_message_id: &str,
        input: &str,
    ) -> ConversationRequest {
        ConversationRequest {
            session_id: SessionId::new("session-1").unwrap(),
            turn_id: TurnId::new(turn_id).unwrap(),
            user_message_id: MessageId::new(user_message_id).unwrap(),
            assistant_message_id: MessageId::new(assistant_message_id).unwrap(),
            input: input.into(),
            created_at_ms: 1_500,
        }
    }

    #[tokio::test]
    async fn conversation_service_uses_only_bounded_completed_history_and_persists_success() {
        let store = Arc::new(MemorySessionStore::default());
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();

        store
            .begin_turn(begin_request(
                "turn-old",
                "session-1",
                "user-old",
                "Old question",
            ))
            .await
            .unwrap();
        store
            .complete_turn(CompleteTurnRequest {
                turn_id: TurnId::new("turn-old").unwrap(),
                assistant_message: assistant_message("assistant-old", "session-1", "Old answer"),
                completed_at_ms: 1_300,
            })
            .await
            .unwrap();

        let mut latest_begin =
            begin_request("turn-latest", "session-1", "user-latest", "Latest question");
        latest_begin.user_message.created_at_ms = 1_400;
        store.begin_turn(latest_begin).await.unwrap();
        let mut latest_reply = assistant_message("assistant-latest", "session-1", "Latest answer");
        latest_reply.created_at_ms = 1_450;
        store
            .complete_turn(CompleteTurnRequest {
                turn_id: TurnId::new("turn-latest").unwrap(),
                assistant_message: latest_reply,
                completed_at_ms: 1_460,
            })
            .await
            .unwrap();

        let (service, provider) = conversation_service(Arc::clone(&store), false, 1).await;
        let request = conversation_request(
            "turn-current",
            "user-current",
            "assistant-current",
            "Current question",
        );
        let response = service.run(request.clone()).await.unwrap();

        assert_eq!(response.turn.status, TurnStatus::Completed);
        assert_eq!(response.execution.output, "Generated conversation answer");
        assert_eq!(
            response
                .turn
                .assistant_message_id
                .as_ref()
                .unwrap()
                .as_str(),
            "assistant-current"
        );

        let messages = {
            let requests = provider.requests.lock().await;
            requests[0].messages.clone()
        };
        assert_eq!(messages.len(), 4);
        assert_eq!(messages[0].role, crate::agent::MessageRole::System);
        assert_eq!(messages[0].content, "You are Astra.");
        assert_eq!(messages[1].content, "Latest question");
        assert_eq!(messages[2].content, "Latest answer");
        assert_eq!(messages[3].content, "Current question");
        assert!(!messages
            .iter()
            .any(|message| message.content == "Old question"));

        let persisted = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(persisted.len(), 6);
        assert_eq!(persisted[4].role, ConversationRole::User);
        assert_eq!(persisted[5].role, ConversationRole::Assistant);

        assert!(service.run(request).await.is_err());
        assert_eq!(provider.requests.lock().await.len(), 1);
    }

    #[tokio::test]
    async fn conversation_service_marks_provider_failure_without_saving_assistant_output() {
        let store = Arc::new(MemorySessionStore::default());
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        let (service, provider) = conversation_service(Arc::clone(&store), true, 10).await;
        let request = conversation_request(
            "turn-failed",
            "user-failed",
            "assistant-failed",
            "Cause a provider failure",
        );

        assert!(service.run(request).await.is_err());
        let turn = store
            .get_turn(TurnId::new("turn-failed").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(turn.status, TurnStatus::Failed);
        assert_eq!(
            turn.failure_code.as_ref().unwrap().as_str(),
            "agent_execution_failed"
        );

        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].role, ConversationRole::User);
        assert!(!messages[0].content.contains("private diagnostic"));
        assert_eq!(provider.requests.lock().await.len(), 1);
    }

    #[tokio::test]
    async fn conversation_service_resumes_the_same_pending_turn_without_duplicate_user_message() {
        let store = Arc::new(MemorySessionStore::default());
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        let request = conversation_request(
            "turn-resume",
            "user-resume",
            "assistant-resume",
            "Resume this request",
        );
        store
            .begin_turn(BeginTurnRequest {
                id: request.turn_id.clone(),
                session_id: request.session_id.clone(),
                agent_id: "assistant".into(),
                user_message: NewConversationMessage {
                    id: request.user_message_id.clone(),
                    session_id: request.session_id.clone(),
                    role: ConversationRole::User,
                    content: request.input.clone(),
                    created_at_ms: request.created_at_ms,
                    execution: None,
                },
            })
            .await
            .unwrap();

        let (service, provider) = conversation_service(Arc::clone(&store), false, 10).await;
        let result = service.run(request).await.unwrap();
        assert_eq!(result.turn.status, TurnStatus::Completed);

        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].id.as_str(), "user-resume");
        assert_eq!(messages[1].id.as_str(), "assistant-resume");
        assert_eq!(provider.requests.lock().await.len(), 1);
    }
    #[tokio::test]
    async fn conversation_stream_forwards_read_only_tool_status_and_persists_final_response() {
        let store = Arc::new(MemorySessionStore::default());
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        let (service, provider, calls) = conversation_tool_stream_service(Arc::clone(&store)).await;

        let mut stream = service
            .run_stream(conversation_request(
                "turn-stream-tool-success",
                "user-stream-tool-success",
                "assistant-stream-tool-success",
                "Look up Astra",
            ))
            .await
            .unwrap();

        let mut started = 0;
        let mut completed_tool = 0;
        let mut output = String::new();
        let mut terminal = None;
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                ConversationStreamEvent::TextDelta(delta) => output.push_str(&delta),
                ConversationStreamEvent::ToolExecutionStarted { tool_name, .. } => {
                    assert_eq!(tool_name, "Knowledge lookup");
                    started += 1;
                }
                ConversationStreamEvent::ToolExecutionCompleted { .. } => {
                    completed_tool += 1;
                }
                ConversationStreamEvent::ToolExecutionFailed { code, .. } => {
                    panic!("unexpected native tool failure: {code:?}");
                }
                ConversationStreamEvent::Completed(response) => terminal = Some(response),
            }
        }

        let response = terminal.expect("conversation should complete after the tool round");
        assert_eq!(response.turn.status, TurnStatus::Completed);
        assert_eq!(
            response.execution.output,
            "Astra found the requested record."
        );
        assert_eq!(output, "Astra found the requested record.");
        assert_eq!(started, 1);
        assert_eq!(completed_tool, 1);
        assert_eq!(
            calls.lock().await.as_slice(),
            &[serde_json::json!({"query": "Astra"})]
        );

        let requests = provider.requests.lock().await;
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].tools.len(), 1);
        assert_eq!(requests[1].tool_exchanges.len(), 1);
        let tool_result: serde_json::Value =
            serde_json::from_str(&requests[1].tool_exchanges[0].results[0].content).unwrap();
        assert_eq!(tool_result["matches"][0], "Astra Core");

        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].role, ConversationRole::User);
        assert_eq!(messages[1].role, ConversationRole::Assistant);
        assert_eq!(messages[1].content, "Astra found the requested record.");
    }

    #[tokio::test]
    async fn conversation_stream_resumes_after_checkpoint_without_duplicate_tool_execution() {
        let store = Arc::new(MemorySessionStore::default());
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        let (service, provider, calls) = conversation_tool_stream_service(Arc::clone(&store)).await;
        let request = conversation_request(
            "turn-stream-tool-checkpoint",
            "user-stream-tool-checkpoint",
            "assistant-stream-tool-checkpoint",
            "Look up Astra and resume",
        );

        let mut interrupted = service.run_stream(request.clone()).await.unwrap();
        assert!(matches!(
            interrupted.next().await.unwrap().unwrap(),
            ConversationStreamEvent::ToolExecutionStarted { .. }
        ));
        assert!(matches!(
            interrupted.next().await.unwrap().unwrap(),
            ConversationStreamEvent::ToolExecutionCompleted { .. }
        ));
        drop(interrupted);

        assert_eq!(calls.lock().await.len(), 1);
        let pending = store
            .get_turn(TurnId::new("turn-stream-tool-checkpoint").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pending.status, TurnStatus::Pending);

        let mut resumed = service.run_stream(request).await.unwrap();
        let mut terminal = None;
        while let Some(event) = resumed.next().await {
            match event.unwrap() {
                ConversationStreamEvent::Completed(response) => terminal = Some(response),
                ConversationStreamEvent::ToolExecutionFailed { code, .. } => {
                    panic!("unexpected recovered tool failure: {code:?}");
                }
                ConversationStreamEvent::TextDelta(_)
                | ConversationStreamEvent::ToolExecutionStarted { .. }
                | ConversationStreamEvent::ToolExecutionCompleted { .. } => {}
            }
        }

        let response = terminal.expect("resumed conversation should complete");
        assert_eq!(response.turn.status, TurnStatus::Completed);
        assert_eq!(
            response.execution.output,
            "Astra found the requested record."
        );
        assert_eq!(calls.lock().await.len(), 1);
        assert_eq!(provider.requests.lock().await.len(), 2);

        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].id.as_str(), "user-stream-tool-checkpoint");
        assert_eq!(messages[1].id.as_str(), "assistant-stream-tool-checkpoint");
        assert_eq!(messages[1].content, "Astra found the requested record.");
    }

    #[tokio::test]
    async fn conversation_stream_persists_only_after_terminal_completion() {
        let store = Arc::new(MemorySessionStore::default());
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        store
            .begin_turn(begin_request(
                "turn-stream-history",
                "session-1",
                "user-stream-history",
                "Earlier streaming context",
            ))
            .await
            .unwrap();
        store
            .complete_turn(CompleteTurnRequest {
                turn_id: TurnId::new("turn-stream-history").unwrap(),
                assistant_message: assistant_message(
                    "assistant-stream-history",
                    "session-1",
                    "Earlier streaming answer",
                ),
                completed_at_ms: 1_300,
            })
            .await
            .unwrap();

        let (service, provider) = conversation_service(Arc::clone(&store), false, 10).await;
        let request = conversation_request(
            "turn-stream-success",
            "user-stream-success",
            "assistant-stream-success",
            "Stream this answer",
        );

        let mut stream = service.run_stream(request).await.unwrap();
        assert!(matches!(
            stream.next().await.unwrap().unwrap(),
            ConversationStreamEvent::TextDelta(delta) if delta == "Generated "
        ));

        let pending = store
            .get_turn(TurnId::new("turn-stream-success").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pending.status, TurnStatus::Pending);
        let before_completion = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(before_completion.len(), 3);
        assert_eq!(before_completion[0].role, ConversationRole::User);
        assert_eq!(before_completion[1].role, ConversationRole::Assistant);
        assert_eq!(before_completion[2].role, ConversationRole::User);

        assert!(matches!(
            stream.next().await.unwrap().unwrap(),
            ConversationStreamEvent::TextDelta(delta) if delta == "streamed answer"
        ));
        let response = match stream.next().await.unwrap().unwrap() {
            ConversationStreamEvent::Completed(response) => response,
            ConversationStreamEvent::TextDelta(_)
            | ConversationStreamEvent::ToolExecutionStarted { .. }
            | ConversationStreamEvent::ToolExecutionCompleted { .. }
            | ConversationStreamEvent::ToolExecutionFailed { .. } => {
                panic!("expected terminal completion")
            }
        };

        assert_eq!(response.turn.status, TurnStatus::Completed);
        assert_eq!(response.execution.output, "Generated streamed answer");
        assert_eq!(response.execution.finish_reason, FinishReason::Stop);
        assert_eq!(response.execution.usage.unwrap().output_tokens, 5);
        assert!(stream.next().await.is_none());

        let persisted = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(persisted.len(), 4);
        assert_eq!(persisted[1].content, "Earlier streaming answer");
        assert_eq!(persisted[3].content, "Generated streamed answer");
        assert_eq!(persisted[3].role, ConversationRole::Assistant);
        assert_eq!(
            persisted[3].execution.as_ref().unwrap().provider_id,
            "conversation-mock"
        );
        let requests = provider.requests.lock().await;
        assert_eq!(requests[0].messages.len(), 4);
        assert_eq!(
            requests[0].messages[0].role,
            crate::agent::MessageRole::System
        );
        assert_eq!(requests[0].messages[1].content, "Earlier streaming context");
        assert_eq!(requests[0].messages[2].content, "Earlier streaming answer");
        assert_eq!(requests[0].messages[3].content, "Stream this answer");
    }

    #[tokio::test]
    async fn dropping_stream_reuses_the_exact_memory_context_snapshot_after_memory_changes() {
        let store = Arc::new(MemorySessionStore::default());
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();

        let memory_store = Arc::new(InMemoryMemoryStore::new());
        let memory_engine = MemoryEngine::new(memory_store);
        memory_engine
            .remember(NewMemory {
                id: MemoryId::new("memory-snapshot-source").unwrap(),
                namespace: MemoryNamespace::agent("assistant").unwrap(),
                kind: MemoryKind::Fact,
                title: Some("Astra Core".into()),
                content: "Astra Core baseline architecture uses a Rust agent runtime.".into(),
                tags: vec!["astra".into(), "architecture".into()],
                provenance: MemoryProvenance {
                    origin: MemoryOrigin::UserProvided,
                    reference: None,
                },
                confidence: 95,
                importance: 5,
                created_at_ms: 1_000,
                expires_at_ms: None,
            })
            .await
            .unwrap();
        let context_engine = Arc::new(
            MemoryContextEngine::new(memory_engine.clone(), MemoryContextConfig::default())
                .unwrap(),
        );

        let (base_service, provider) = conversation_service(Arc::clone(&store), false, 10).await;
        let service = base_service.with_durable_memory_context(context_engine, store.clone());
        *provider.stream_behavior.lock().await = ConversationMockStreamBehavior::StallAfterDelta;
        let request = conversation_request(
            "turn-memory-snapshot-replay",
            "user-memory-snapshot-replay",
            "assistant-memory-snapshot-replay",
            "Astra Core architecture",
        );

        let mut interrupted = service.run_stream(request.clone()).await.unwrap();
        assert!(matches!(
            interrupted.next().await.unwrap().unwrap(),
            ConversationStreamEvent::TextDelta(delta) if delta == "partial"
        ));
        drop(interrupted);

        let snapshot = store
            .get_memory_context_snapshot(request.turn_id.clone())
            .await
            .unwrap()
            .expect("the pending turn must have a durable memory-context snapshot");
        let saved_prompt = snapshot
            .system_message
            .clone()
            .expect("the fixture query should retrieve a memory");
        assert!(saved_prompt.contains("baseline architecture uses a Rust agent runtime"));
        assert_eq!(
            snapshot.memory_ids,
            vec![MemoryId::new("memory-snapshot-source").unwrap()]
        );

        memory_engine
            .update(UpdateMemoryRequest {
                id: MemoryId::new("memory-snapshot-source").unwrap(),
                expected_version: 1,
                title: Some("Astra Core — revised".into()),
                content:
                    "REVISED CONTENT: Astra Core now uses a completely different architecture."
                        .into(),
                tags: vec!["astra".into(), "revised".into()],
                confidence: 95,
                importance: 5,
                expires_at_ms: None,
                updated_at_ms: 2_000,
            })
            .await
            .unwrap();

        *provider.stream_behavior.lock().await = ConversationMockStreamBehavior::Normal;
        let mut resumed = service.run_stream(request).await.unwrap();
        let mut completed = false;
        while let Some(event) = resumed.next().await {
            if let ConversationStreamEvent::Completed(response) = event.unwrap() {
                assert_eq!(response.turn.status, TurnStatus::Completed);
                completed = true;
            }
        }
        assert!(completed);

        let requests = provider.requests.lock().await;
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].messages, requests[1].messages,
            "resuming the same turn must send the exact same provider prompt"
        );
        assert!(requests[1]
            .messages
            .iter()
            .any(|message| message.content == saved_prompt));
        assert!(!requests[1]
            .messages
            .iter()
            .any(|message| message.content.contains("REVISED CONTENT")));

        let persisted_snapshot = store
            .get_memory_context_snapshot(TurnId::new("turn-memory-snapshot-replay").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted_snapshot, snapshot);
    }

    #[tokio::test]
    async fn dropping_stream_leaves_pending_turn_and_resume_does_not_duplicate_user_message() {
        let store = Arc::new(MemorySessionStore::default());
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        let (service, provider) = conversation_service(Arc::clone(&store), false, 10).await;
        *provider.stream_behavior.lock().await = ConversationMockStreamBehavior::StallAfterDelta;
        let request = conversation_request(
            "turn-stream-resume",
            "user-stream-resume",
            "assistant-stream-resume",
            "Resume interrupted stream",
        );

        let mut interrupted = service.run_stream(request.clone()).await.unwrap();
        assert!(matches!(
            interrupted.next().await.unwrap().unwrap(),
            ConversationStreamEvent::TextDelta(delta) if delta == "partial"
        ));
        drop(interrupted);

        let pending = store
            .get_turn(TurnId::new("turn-stream-resume").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pending.status, TurnStatus::Pending);
        let after_drop = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(after_drop.len(), 1);
        assert_eq!(after_drop[0].content, "Resume interrupted stream");

        *provider.stream_behavior.lock().await = ConversationMockStreamBehavior::Normal;
        let mut resumed = service.run_stream(request).await.unwrap();
        let mut completed = false;
        while let Some(event) = resumed.next().await {
            if let ConversationStreamEvent::Completed(response) = event.unwrap() {
                assert_eq!(response.turn.status, TurnStatus::Completed);
                assert_eq!(response.execution.output, "Generated streamed answer");
                completed = true;
            }
        }
        assert!(completed);

        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].id.as_str(), "user-stream-resume");
        assert_eq!(messages[1].id.as_str(), "assistant-stream-resume");
        assert_eq!(provider.requests.lock().await.len(), 2);
    }

    #[tokio::test]
    async fn streaming_timeout_marks_turn_failed_without_persisting_partial_output() {
        let store = Arc::new(MemorySessionStore::default());
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        let (service, provider) =
            conversation_service_with_timeout(Arc::clone(&store), false, 10, 1).await;
        *provider.stream_behavior.lock().await = ConversationMockStreamBehavior::StallAfterDelta;
        let request = conversation_request(
            "turn-stream-timeout",
            "user-stream-timeout",
            "assistant-stream-timeout",
            "Timeout this stream",
        );

        let mut stream = service.run_stream(request).await.unwrap();
        assert!(matches!(
            stream.next().await.unwrap().unwrap(),
            ConversationStreamEvent::TextDelta(delta) if delta == "partial"
        ));
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(format!("{error:#}").contains("execution timeout"));

        let turn = store
            .get_turn(TurnId::new("turn-stream-timeout").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(turn.status, TurnStatus::Failed);
        assert_eq!(
            turn.failure_code.as_ref().unwrap().as_str(),
            "stream_execution_failed"
        );
        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].role, ConversationRole::User);
    }

    #[tokio::test]
    async fn incomplete_stream_marks_turn_failed_without_persisting_partial_output() {
        let store = Arc::new(MemorySessionStore::default());
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        let (service, provider) = conversation_service(Arc::clone(&store), false, 10).await;
        *provider.stream_behavior.lock().await =
            ConversationMockStreamBehavior::EndWithoutCompletion;
        let request = conversation_request(
            "turn-stream-incomplete",
            "user-stream-incomplete",
            "assistant-stream-incomplete",
            "Incomplete stream",
        );

        let mut stream = service.run_stream(request).await.unwrap();
        assert!(matches!(
            stream.next().await.unwrap().unwrap(),
            ConversationStreamEvent::TextDelta(delta) if delta == "partial"
        ));
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(format!("{error:#}").contains("without a terminal completion event"));

        let turn = store
            .get_turn(TurnId::new("turn-stream-incomplete").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(turn.status, TurnStatus::Failed);
        assert_eq!(
            turn.failure_code.as_ref().unwrap().as_str(),
            "stream_incomplete"
        );
        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].role, ConversationRole::User);
    }

    #[tokio::test]
    async fn stream_startup_error_marks_turn_failed_without_saving_assistant_message() {
        let store = Arc::new(MemorySessionStore::default());
        store
            .create_session(new_session("session-1"))
            .await
            .unwrap();
        let (service, provider) = conversation_service(Arc::clone(&store), false, 10).await;
        *provider.stream_behavior.lock().await = ConversationMockStreamBehavior::FailToStart;
        let request = conversation_request(
            "turn-stream-startup",
            "user-stream-startup",
            "assistant-stream-startup",
            "Fail while opening stream",
        );

        assert!(service.run_stream(request).await.is_err());
        let turn = store
            .get_turn(TurnId::new("turn-stream-startup").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(turn.status, TurnStatus::Failed);
        assert_eq!(
            turn.failure_code.as_ref().unwrap().as_str(),
            "stream_execution_failed"
        );
        let messages = store
            .list_messages(MessageListQuery {
                session_id: SessionId::new("session-1").unwrap(),
                after_sequence: None,
                limit: MAX_PAGE_SIZE,
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(provider.requests.lock().await.len(), 1);
    }
}
