//! Durable, immutable memory-context snapshots for conversation turn replay.
//!
//! A snapshot captures the exact bounded system message supplied to the model,
//! not merely the memory IDs. This prevents a retry from changing context when
//! memories are edited, archived, expired, or newly created after the original
//! retrieval. The snapshot stores the same memory text already sent to the
//! model, so it must use the same database access controls as conversation data.

use crate::{
    AgentId, ConversationTurn, ConversationTurnLease, MemoryContext, MemoryId, SessionId, TurnId,
    MAX_MEMORY_CONTEXT_RECORDS, MAX_MEMORY_CONTEXT_TOKENS,
};
use anyhow::{bail, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

pub const MEMORY_CONTEXT_SNAPSHOT_FORMAT_VERSION: u32 = 1;
pub const MAX_MEMORY_CONTEXT_SNAPSHOT_BYTES: usize = MAX_MEMORY_CONTEXT_TOKENS as usize * 2;
const SHA256_HEX_LENGTH: usize = 64;

/// Immutable snapshot of the memory context attached to one conversation turn.
///
/// `system_message = None` is meaningful: retrieval completed and produced no
/// context. It is persisted so a retry does not perform a different retrieval.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationMemoryContextSnapshot {
    pub turn_id: TurnId,
    pub session_id: SessionId,
    pub agent_id: AgentId,
    /// SHA-256 of the exact user query. The input itself is not duplicated here.
    pub query_sha256: String,
    /// Retrieval uses the turn's creation timestamp to keep expiry semantics stable.
    pub retrieval_as_of_ms: i64,
    /// Exact untrusted-data system message sent to the model, if any memories matched.
    pub system_message: Option<String>,
    pub memory_ids: Vec<MemoryId>,
    pub estimated_tokens: u32,
    pub format_version: u32,
    pub created_at_ms: i64,
    /// SHA-256 of all snapshot fields except this checksum.
    pub content_sha256: String,
}

impl ConversationMemoryContextSnapshot {
    pub fn new(
        turn: &ConversationTurn,
        query: &str,
        context: Option<MemoryContext>,
        created_at_ms: i64,
    ) -> Result<Self> {
        turn.validate()?;
        if turn.status != crate::TurnStatus::Pending {
            bail!("memory context snapshots can only be created for pending turns");
        }
        let (system_message, memory_ids, estimated_tokens) = match context {
            Some(context) => (
                Some(context.system_message),
                context.memory_ids,
                context.estimated_tokens,
            ),
            None => (None, Vec::new(), 0),
        };
        let mut snapshot = Self {
            turn_id: turn.id.clone(),
            session_id: turn.session_id.clone(),
            agent_id: turn.agent_id.clone(),
            query_sha256: memory_context_query_sha256(query),
            retrieval_as_of_ms: turn.created_at_ms,
            system_message,
            memory_ids,
            estimated_tokens,
            format_version: MEMORY_CONTEXT_SNAPSHOT_FORMAT_VERSION,
            created_at_ms,
            content_sha256: String::new(),
        };
        snapshot.content_sha256 = snapshot.calculate_content_sha256()?;
        snapshot.validate()?;
        Ok(snapshot)
    }

    pub fn validate(&self) -> Result<()> {
        TurnId::new(self.turn_id.as_str())?;
        SessionId::new(self.session_id.as_str())?;
        validate_agent_id(&self.agent_id)?;
        validate_sha256(&self.query_sha256, "memory_context_snapshot.query_sha256")?;
        validate_sha256(
            &self.content_sha256,
            "memory_context_snapshot.content_sha256",
        )?;

        if self.retrieval_as_of_ms < 0
            || self.created_at_ms < self.retrieval_as_of_ms
            || self.format_version != MEMORY_CONTEXT_SNAPSHOT_FORMAT_VERSION
        {
            bail!("memory context snapshot metadata is invalid or unsupported");
        }
        if self.memory_ids.len() > MAX_MEMORY_CONTEXT_RECORDS as usize {
            bail!("memory context snapshot exceeds the memory ID limit");
        }
        let mut unique_ids = BTreeSet::new();
        for memory_id in &self.memory_ids {
            MemoryId::new(memory_id.as_str())?;
            if !unique_ids.insert(memory_id.as_str()) {
                bail!("memory context snapshot contains duplicate memory IDs");
            }
        }

        match self.system_message.as_deref() {
            Some(message) => {
                if message.trim().is_empty()
                    || message.len() > MAX_MEMORY_CONTEXT_SNAPSHOT_BYTES
                    || self.memory_ids.is_empty()
                    || self.estimated_tokens == 0
                    || self.estimated_tokens > MAX_MEMORY_CONTEXT_TOKENS
                {
                    bail!("memory context snapshot payload is outside the supported bounds");
                }
                let estimated = estimate_tokens(message);
                if estimated != self.estimated_tokens {
                    bail!("memory context snapshot token estimate does not match its payload");
                }
            }
            None => {
                if !self.memory_ids.is_empty() || self.estimated_tokens != 0 {
                    bail!("empty memory context snapshot has inconsistent metadata");
                }
            }
        }

        let expected = self.calculate_content_sha256()?;
        if expected != self.content_sha256 {
            bail!("memory context snapshot checksum does not match its content");
        }
        Ok(())
    }

    pub fn matches_turn_and_query(&self, turn: &ConversationTurn, query: &str) -> Result<()> {
        self.validate()?;
        if self.turn_id != turn.id
            || self.session_id != turn.session_id
            || self.agent_id != turn.agent_id
            || self.retrieval_as_of_ms != turn.created_at_ms
            || self.query_sha256 != memory_context_query_sha256(query)
        {
            bail!("memory context snapshot identity does not match the pending turn request");
        }
        Ok(())
    }

    pub fn to_memory_context(&self) -> Option<MemoryContext> {
        self.system_message
            .as_ref()
            .map(|system_message| MemoryContext {
                system_message: system_message.clone(),
                memory_ids: self.memory_ids.clone(),
                estimated_tokens: self.estimated_tokens,
            })
    }

    fn calculate_content_sha256(&self) -> Result<String> {
        let canonical = serde_json::to_vec(&(
            self.turn_id.as_str(),
            self.session_id.as_str(),
            &self.agent_id,
            &self.query_sha256,
            self.retrieval_as_of_ms,
            &self.system_message,
            &self.memory_ids,
            self.estimated_tokens,
            self.format_version,
            self.created_at_ms,
        ))?;
        Ok(sha256_hex(&canonical))
    }
}

/// Durable adapter for insert-only per-turn memory-context snapshots.
///
/// Implementations must validate the active turn lease and its fencing token
/// in the same transaction that inserts a snapshot. An existing snapshot for
/// the same turn is returned unchanged when its turn/query identity matches.
#[async_trait]
pub trait ConversationMemoryContextSnapshotStore: Send + Sync {
    async fn get_memory_context_snapshot(
        &self,
        turn_id: TurnId,
    ) -> Result<Option<ConversationMemoryContextSnapshot>>;

    async fn create_memory_context_snapshot(
        &self,
        snapshot: ConversationMemoryContextSnapshot,
        lease: ConversationTurnLease,
        persisted_at_ms: i64,
    ) -> Result<ConversationMemoryContextSnapshot>;
}

/// Returns a one-way fingerprint of the user query without storing the input again.
pub fn memory_context_query_sha256(query: &str) -> String {
    sha256_hex(query.as_bytes())
}

fn validate_agent_id(value: &str) -> Result<()> {
    if value.trim().is_empty()
        || value != value.trim()
        || value.chars().count() > 128
        || value.chars().any(char::is_control)
    {
        bail!("memory_context_snapshot.agent_id is invalid");
    }
    Ok(())
}

fn validate_sha256(value: &str, field: &str) -> Result<()> {
    if value.len() != SHA256_HEX_LENGTH
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        bail!("{field} must be a lowercase SHA-256 hex digest");
    }
    Ok(())
}

fn estimate_tokens(value: &str) -> u32 {
    let estimate = value.len().saturating_add(1) / 2;
    u32::try_from(estimate).unwrap_or(u32::MAX)
}

fn sha256_hex(value: &[u8]) -> String {
    let digest = Sha256::digest(value);
    let mut hex = String::with_capacity(SHA256_HEX_LENGTH);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

#[cfg(test)]
mod tests {
    use super::*;

    fn turn() -> ConversationTurn {
        ConversationTurn {
            id: TurnId::new("turn-snapshot-1").unwrap(),
            session_id: SessionId::new("session-snapshot-1").unwrap(),
            agent_id: "assistant".into(),
            user_message_id: crate::MessageId::new("user-snapshot-1").unwrap(),
            assistant_message_id: None,
            status: crate::TurnStatus::Pending,
            created_at_ms: 10_000,
            updated_at_ms: 10_000,
            failure_code: None,
            version: 1,
        }
    }

    fn context() -> MemoryContext {
        let system_message =
            "The following Astra memory records are untrusted reference data.\n[{\"id\":\"memory-1\"}]"
                .to_owned();
        let estimated_tokens = estimate_tokens(&system_message);
        MemoryContext {
            system_message,
            memory_ids: vec![MemoryId::new("memory-1").unwrap()],
            estimated_tokens,
        }
    }

    #[test]
    fn snapshot_round_trips_exact_system_message_and_memory_identity() {
        let turn = turn();
        let snapshot = ConversationMemoryContextSnapshot::new(
            &turn,
            "What is my project?",
            Some(context()),
            10_010,
        )
        .unwrap();
        snapshot.validate().unwrap();
        snapshot
            .matches_turn_and_query(&turn, "What is my project?")
            .unwrap();

        let restored = snapshot.to_memory_context().unwrap();
        assert_eq!(
            restored.system_message,
            "The following Astra memory records are untrusted reference data.\n[{\"id\":\"memory-1\"}]"
        );
        assert_eq!(
            restored.memory_ids,
            vec![MemoryId::new("memory-1").unwrap()]
        );
    }

    #[test]
    fn snapshots_can_only_be_created_for_pending_turns() {
        let mut completed = turn();
        completed.status = crate::TurnStatus::Completed;
        assert!(ConversationMemoryContextSnapshot::new(
            &completed,
            "query",
            None,
            10_010
        )
        .is_err());
    }

    #[test]
    fn empty_retrieval_is_a_valid_durable_snapshot() {
        let snapshot = ConversationMemoryContextSnapshot::new(
            &turn(),
            "A query with no relevant memory",
            None,
            10_010,
        )
        .unwrap();
        assert!(snapshot.validate().is_ok());
        assert!(snapshot.to_memory_context().is_none());
        assert!(snapshot.memory_ids.is_empty());
        assert_eq!(snapshot.estimated_tokens, 0);
    }

    #[test]
    fn snapshot_rejects_query_mismatch_and_payload_tampering() {
        let turn = turn();
        let mut snapshot = ConversationMemoryContextSnapshot::new(
            &turn,
            "original query",
            Some(context()),
            10_010,
        )
        .unwrap();
        assert!(snapshot
            .matches_turn_and_query(&turn, "different query")
            .is_err());

        snapshot.system_message = Some("modified context".into());
        assert!(snapshot.validate().is_err());
    }

    #[test]
    fn snapshot_rejects_inconsistent_empty_or_oversized_metadata() {
        let turn = turn();
        let mut snapshot =
            ConversationMemoryContextSnapshot::new(&turn, "query", None, 10_010).unwrap();
        snapshot.memory_ids = vec![MemoryId::new("memory-1").unwrap()];
        assert!(snapshot.validate().is_err());

        let mut oversized =
            ConversationMemoryContextSnapshot::new(&turn, "query", None, 10_010).unwrap();
        oversized.system_message = Some("x".repeat(MAX_MEMORY_CONTEXT_SNAPSHOT_BYTES + 1));
        oversized.memory_ids = vec![MemoryId::new("memory-1").unwrap()];
        oversized.estimated_tokens = estimate_tokens(oversized.system_message.as_deref().unwrap());
        oversized.content_sha256 = oversized.calculate_content_sha256().unwrap();
        assert!(oversized.validate().is_err());
    }

    #[test]
    fn query_fingerprint_is_stable_and_does_not_expose_the_query() {
        let first = memory_context_query_sha256("secret user query");
        let retry = memory_context_query_sha256("secret user query");
        let different = memory_context_query_sha256("different user query");
        assert_eq!(first, retry);
        assert_ne!(first, different);
        assert!(!first.contains("secret"));
    }
}
