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

/// Compare sessions consistently across storage backends.
pub fn compare_sessions(left: &Session, right: &Session) -> Ordering {
    (left.created_at_ms, left.id.as_str()).cmp(&(right.created_at_ms, right.id.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context;
    use std::{collections::BTreeMap, sync::Arc};
    use tokio::sync::RwLock;

    #[derive(Default)]
    struct MemorySessionStore {
        sessions: RwLock<BTreeMap<SessionId, Session>>,
        messages: RwLock<BTreeMap<SessionId, Vec<ConversationMessage>>>,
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
            let session = sessions
                .get_mut(&session_id)
                .with_context(|| format!("session '{session_id}' does not exist"))?;
            if session.status == SessionStatus::Active {
                session.status = SessionStatus::Archived;
                session.updated_at_ms = session.updated_at_ms.max(archived_at_ms);
                session.version = session
                    .version
                    .checked_add(1)
                    .context("session version overflow")?;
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
}
