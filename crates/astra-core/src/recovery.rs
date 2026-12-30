//! Durable conversation recovery coordination.
//!
//! Recovery is intentionally conservative: a worker claims an expired turn lease,
//! fences stale workers, and converts leftover Started tool executions to Unknown.
//! It never retries an external operation and never assumes Unknown means failed.

use std::sync::Arc;

use crate::{
    ConversationTurn, ConversationTurnLease, ConversationTurnStore, PendingTurnQuery, ToolCallId,
    ToolExecutionLedger, ToolExecutionLedgerRecord, ToolExecutionLedgerStatus, TurnId,
};
use anyhow::{bail, Context, Result};

/// Maximum deterministic tool-call ordinals reserved by one conversation turn.
pub const MAX_TOOL_CALLS_PER_TURN: u32 = 32;
const MAX_RECOVERY_LEASE_TTL_MS: i64 = 86_400_000;

/// A pending turn eligible for recovery inspection because it has no live worker lease.
#[derive(Debug, Clone, PartialEq)]
pub struct ConversationRecoveryCandidate {
    pub turn: ConversationTurn,
    pub previous_lease: Option<ConversationTurnLease>,
    pub execution_records: Vec<ToolExecutionLedgerRecord>,
}

/// Outcome of preparing an expired pending turn for recovery.
///
/// The lease is released after stale Started records are marked Unknown. A caller
/// may then re-submit the same stable turn IDs through ConversationService. The
/// normal checkpoint/ledger validation remains authoritative for actual resumption.
#[derive(Debug, Clone, PartialEq)]
pub struct ConversationRecoveryReport {
    pub turn: ConversationTurn,
    pub recovery_owner_id: String,
    pub fencing_token: u64,
    pub interrupted_call_ids: Vec<ToolCallId>,
    pub execution_records: Vec<ToolExecutionLedgerRecord>,
    /// True when at least one execution requires operator review or lacks a
    /// completed result checkpoint.
    pub operator_attention_required: bool,
}

impl ConversationRecoveryReport {
    pub fn has_unknown_execution(&self) -> bool {
        self.execution_records
            .iter()
            .any(|record| record.status == ToolExecutionLedgerStatus::Unknown)
    }
}

/// Coordinates expired conversation leases with the durable native-tool ledger.
pub struct ConversationRecoveryCoordinator {
    store: Arc<dyn ConversationTurnStore>,
    ledger: Arc<dyn ToolExecutionLedger>,
}

impl ConversationRecoveryCoordinator {
    pub fn new(
        store: Arc<dyn ConversationTurnStore>,
        ledger: Arc<dyn ToolExecutionLedger>,
    ) -> Self {
        Self { store, ledger }
    }

    /// List pending turns without a lease or with an expired lease, including
    /// deterministic tool execution records associated with each turn.
    pub async fn list_recoverable(
        &self,
        query: PendingTurnQuery,
        now_ms: i64,
    ) -> Result<Vec<ConversationRecoveryCandidate>> {
        if now_ms < 0 {
            bail!("recovery inspection timestamp must not be negative");
        }
        query.validate()?;
        let turns = self
            .store
            .list_recoverable_pending_turns(query, now_ms)
            .await
            .context("failed to list recoverable pending turns")?;

        let mut candidates = Vec::with_capacity(turns.len());
        for turn in turns {
            let previous_lease = self.store.get_turn_lease(turn.id.clone()).await?;
            // The lease could have been claimed after the first page query.
            if previous_lease
                .as_ref()
                .is_some_and(|lease| lease.expires_at_ms > now_ms)
            {
                continue;
            }
            let execution_records = self.execution_records_for_turn(&turn.id).await?;
            candidates.push(ConversationRecoveryCandidate {
                turn,
                previous_lease,
                execution_records,
            });
        }
        Ok(candidates)
    }

    /// Claim an expired pending turn, fence the prior worker, and convert any
    /// remaining Started execution records to Unknown.
    ///
    /// Unknown is not a failure result. The report signals that an operator or
    /// higher-level recovery workflow must decide what happened. This method
    /// never invokes a tool handler or automatically retries an execution.
    pub async fn prepare_turn(
        &self,
        turn_id: TurnId,
        recovery_owner_id: String,
        now_ms: i64,
        lease_ttl_ms: i64,
    ) -> Result<ConversationRecoveryReport> {
        if now_ms < 0 || lease_ttl_ms <= 0 || lease_ttl_ms > MAX_RECOVERY_LEASE_TTL_MS {
            bail!("conversation recovery lease timestamp or TTL is invalid");
        }

        let lease = self
            .store
            .claim_turn_lease(
                turn_id.clone(),
                recovery_owner_id.clone(),
                now_ms,
                lease_ttl_ms,
            )
            .await
            .context("could not claim expired conversation turn for recovery")?;

        let turn = self
            .store
            .get_turn(turn_id.clone())
            .await?
            .context("conversation turn disappeared after recovery lease claim")?;
        if turn.status != crate::TurnStatus::Pending {
            bail!("only pending turns can be prepared for recovery");
        }

        let mut records = self.execution_records_for_turn(&turn_id).await?;
        let mut interrupted_call_ids = Vec::new();

        for record in records
            .iter()
            .filter(|record| record.status == ToolExecutionLedgerStatus::Started)
        {
            self.verify_current_lease(&lease, now_ms).await?;
            let interrupted_at_ms =
                u64::try_from(now_ms).context("recovery timestamp exceeds ledger range")?;
            self.ledger
                .mark_interrupted_with_lease(
                    record.call_id.clone(),
                    interrupted_at_ms,
                    lease.clone(),
                )
                .await
                .with_context(|| {
                    format!(
                        "failed to classify stale Started execution '{}' as Unknown",
                        record.call_id
                    )
                })?;
            interrupted_call_ids.push(record.call_id.clone());
        }

        // Re-read after transitions so callers see authoritative Unknown states.
        records = self.execution_records_for_turn(&turn_id).await?;
        self.verify_current_lease(&lease, now_ms).await?;

        let operator_attention_required = records
            .iter()
            .any(|record| record.status != ToolExecutionLedgerStatus::Completed);

        let released = self
            .store
            .release_turn_lease(lease.clone(), now_ms.max(lease.acquired_at_ms))
            .await
            .context("failed to release recovery lease after inspection")?;
        if !released {
            bail!("recovery lease was replaced before it could be released");
        }

        Ok(ConversationRecoveryReport {
            turn,
            recovery_owner_id,
            fencing_token: lease.fencing_token,
            interrupted_call_ids,
            execution_records: records,
            operator_attention_required,
        })
    }

    async fn verify_current_lease(
        &self,
        expected: &ConversationTurnLease,
        now_ms: i64,
    ) -> Result<()> {
        let current = self
            .store
            .get_turn_lease(expected.turn_id.clone())
            .await?
            .context("conversation recovery lease disappeared")?;
        if !current.matches_fence(expected) || !current.is_active_at(now_ms) {
            bail!("conversation recovery worker lost its lease fencing token");
        }
        Ok(())
    }

    async fn execution_records_for_turn(
        &self,
        turn_id: &TurnId,
    ) -> Result<Vec<ToolExecutionLedgerRecord>> {
        let prefix = format!("{}-tool-", turn_id.as_str());
        let mut records = Vec::new();
        for ordinal in 1..=MAX_TOOL_CALLS_PER_TURN {
            let call_id = ToolCallId::new(format!("{prefix}{ordinal}"))?;
            if let Some(record) = self
                .ledger
                .get_execution(call_id)
                .await
                .context("failed to inspect conversation tool execution ledger")?
            {
                record.validate()?;
                records.push(record);
            }
        }
        Ok(records)
    }
}
