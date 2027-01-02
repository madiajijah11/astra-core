//! Durable non-streaming conversation orchestration.
//!
//! This layer coordinates the provider-neutral Agent Engine with the durable
//! conversation-turn port. It never depends on a concrete provider or database.

use crate::{
    AgentEngine, AgentRunHistoryRequest, AgentRunResult, AgentToolUseConfig, AgentToolUseRequest,
    AgentToolUseService, AgentToolUseStreamEvent, AssistantExecutionMetadata, BeginTurnRequest,
    CompleteTurnRequest, ConversationMemoryContextSnapshot,
    ConversationMemoryContextSnapshotStore, ConversationMessage, ConversationRole,
    ConversationTurn, ConversationTurnLease, ConversationTurnStore, FailTurnRequest,
    HostMemoryWriteGate,
    HostMemoryWriteRequest, MemoryContextEngine, MemoryRecord, MessageId, MessageRole,
    ModelMessage, ModelStreamEvent, NewConversationMessage, SessionId, SessionStatus, ToolEngine,
    ToolErrorCode, ToolId, TurnFailureCode, TurnId, TurnStatus, MAX_PAGE_SIZE,
};
use anyhow::{anyhow, bail, Context, Result};
use futures_core::Stream;
use futures_util::StreamExt;
use std::{
    collections::HashSet,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};

/// Settings for bounded conversation context assembly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConversationServiceConfig {
    /// Maximum number of completed turns loaded into the next model request.
    /// Each turn contributes one user and one assistant message.
    pub history_turn_limit: u32,
}

impl Default for ConversationServiceConfig {
    fn default() -> Self {
        Self {
            history_turn_limit: 20,
        }
    }
}

impl ConversationServiceConfig {
    pub fn validate(&self) -> Result<()> {
        if !(1..=MAX_PAGE_SIZE).contains(&self.history_turn_limit) {
            bail!("conversation history_turn_limit must be between 1 and {MAX_PAGE_SIZE}");
        }
        Ok(())
    }
}

/// Caller-supplied stable identifiers make an interrupted request safe to resume.
/// A retry must reuse the same turn, user-message, and assistant-message IDs and
/// the same input/timestamp.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConversationRequest {
    pub session_id: SessionId,
    pub turn_id: TurnId,
    pub user_message_id: MessageId,
    pub assistant_message_id: MessageId,
    pub input: String,
    /// UTC Unix timestamp in milliseconds for the user message.
    pub created_at_ms: i64,
}

impl ConversationRequest {
    pub fn validate(&self) -> Result<()> {
        if self.input.trim().is_empty() {
            bail!("conversation input must not be empty");
        }
        if self.created_at_ms < 0 {
            bail!("conversation created_at_ms must not be negative");
        }
        if self.user_message_id == self.assistant_message_id {
            bail!("user and assistant message IDs must be different");
        }
        Ok(())
    }
}

/// Result of one fully persisted conversation turn.
#[derive(Debug, Clone)]
pub struct ConversationResponse {
    pub turn: ConversationTurn,
    pub execution: AgentRunResult,
}

/// Event emitted by a durable streaming conversation execution.
///
/// Text deltas are transient. Only Completed represents a response whose
/// assistant message and completed turn have been committed to storage.
#[derive(Debug, Clone)]
pub enum ConversationStreamEvent {
    TextDelta(String),
    ToolExecutionStarted {
        tool_id: ToolId,
        tool_name: String,
    },
    ToolExecutionCompleted {
        tool_id: ToolId,
        tool_name: String,
        duration_ms: u64,
    },
    ToolExecutionFailed {
        tool_id: ToolId,
        tool_name: String,
        code: ToolErrorCode,
        execution_started: bool,
    },
    Completed(Box<ConversationResponse>),
}

enum ConversationExecutionEvent {
    Model(ModelStreamEvent),
    ToolUse(AgentToolUseStreamEvent),
}

type ConversationExecutionEventStream =
    Pin<Box<dyn Stream<Item = Result<ConversationExecutionEvent>> + Send + 'static>>;

/// Owned stream returned by ConversationService::run_stream.
pub type ConversationEventStream =
    Pin<Box<dyn Stream<Item = Result<ConversationStreamEvent>> + Send + 'static>>;

/// Core-owned conversation coordinator.
///
/// Keep one shared instance per process. Its in-process session guard prevents
/// duplicate executions when the same service instance receives concurrent calls.
#[derive(Clone)]
pub struct ConversationService {
    engine: Arc<AgentEngine>,
    tool_use: Option<Arc<AgentToolUseService>>,
    memory_context: Option<Arc<MemoryContextEngine>>,
    memory_write_gate: Option<Arc<HostMemoryWriteGate>>,
    memory_context_snapshot_store: Option<Arc<dyn ConversationMemoryContextSnapshotStore>>,
    store: Arc<dyn ConversationTurnStore>,
    config: ConversationServiceConfig,
    active_sessions: Arc<Mutex<HashSet<SessionId>>>,
    worker_id: String,
}

struct ActiveSessionGuard {
    active_sessions: Arc<Mutex<HashSet<SessionId>>>,
    session_id: SessionId,
}

impl Drop for ActiveSessionGuard {
    fn drop(&mut self) {
        if let Ok(mut active) = self.active_sessions.lock() {
            active.remove(&self.session_id);
        }
    }
}

impl ConversationService {
    pub fn new(engine: Arc<AgentEngine>, store: Arc<dyn ConversationTurnStore>) -> Self {
        Self::with_config(engine, store, ConversationServiceConfig::default())
            .expect("default conversation service configuration is valid")
    }

    pub fn with_config(
        engine: Arc<AgentEngine>,
        store: Arc<dyn ConversationTurnStore>,
        config: ConversationServiceConfig,
    ) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            engine,
            tool_use: None,
            memory_context: None,
            memory_write_gate: None,
            memory_context_snapshot_store: None,
            store,
            config,
            active_sessions: Arc::new(Mutex::new(HashSet::new())),
            worker_id: new_conversation_worker_id(),
        })
    }

    /// Construct a conversation service with bounded, read-only model tool use.
    ///
    /// The tool-use service only advertises policy-approved read-only tools.
    /// Streaming conversations remain text-only in this milestone.
    pub fn with_tool_engine(
        engine: Arc<AgentEngine>,
        store: Arc<dyn ConversationTurnStore>,
        tool_engine: Arc<ToolEngine>,
        config: ConversationServiceConfig,
        tool_use_config: AgentToolUseConfig,
    ) -> Result<Self> {
        let tool_use = Arc::new(AgentToolUseService::with_config(
            Arc::clone(&engine),
            tool_engine,
            tool_use_config,
        )?);
        let mut service = Self::with_config(engine, store, config)?;
        service.tool_use = Some(tool_use);
        Ok(service)
    }

    /// Enable bounded, host-scoped memory recall for agent and conversation context.
    pub fn with_memory_context(mut self, memory_context: Arc<MemoryContextEngine>) -> Self {
        self.memory_context = Some(memory_context);
        self
    }

    /// Persist exact per-turn memory context so retries reuse the same prompt data.
    ///
    /// This adapter is optional for compatibility. Durable SQLite hosts should
    /// configure it whenever memory context is enabled.
    pub fn with_memory_context_snapshot_store(
        mut self,
        store: Arc<dyn ConversationMemoryContextSnapshotStore>,
    ) -> Self {
        self.memory_context_snapshot_store = Some(store);
        self
    }

    /// Enable memory recall and durable, deterministic per-turn context replay.
    pub fn with_durable_memory_context(
        self,
        memory_context: Arc<MemoryContextEngine>,
        snapshot_store: Arc<dyn ConversationMemoryContextSnapshotStore>,
    ) -> Self {
        self.with_memory_context(memory_context)
            .with_memory_context_snapshot_store(snapshot_store)
    }

    /// Enable explicit host-originated memory writes. Model/tool calls do not use this gate.
    pub fn with_memory_write_gate(mut self, write_gate: Arc<HostMemoryWriteGate>) -> Self {
        self.memory_write_gate = Some(write_gate);
        self
    }

    /// Persist a memory through the configured host write policy.
    pub async fn remember_from_host(
        &self,
        request: HostMemoryWriteRequest,
    ) -> Result<MemoryRecord> {
        let gate = self
            .memory_write_gate
            .as_ref()
            .context("host memory write gate is not configured")?;
        gate.remember_from_host(request).await
    }

    async fn build_memory_context(
        &self,
        turn: &ConversationTurn,
        lease: &ConversationTurnLease,
        input: &str,
    ) -> Result<Option<String>> {
        let Some(memory_context) = &self.memory_context else {
            return Ok(None);
        };

        let Some(snapshot_store) = &self.memory_context_snapshot_store else {
            // Preserve legacy behavior for custom hosts that have not opted into
            // the durable snapshot adapter.
            return Ok(memory_context
                .build_for_agent(turn.agent_id.clone(), input, turn.created_at_ms)
                .await?
                .map(|context| context.system_message));
        };

        if let Some(snapshot) = snapshot_store
            .get_memory_context_snapshot(turn.id.clone())
            .await?
        {
            snapshot.matches_turn_and_query(turn, input)?;
            return Ok(snapshot.system_message);
        }

        let context = memory_context
            .build_for_agent(turn.agent_id.clone(), input, turn.created_at_ms)
            .await?;
        let persisted_at_ms = unix_timestamp_ms()?
            .max(turn.created_at_ms)
            .max(lease.acquired_at_ms);
        let snapshot = ConversationMemoryContextSnapshot::new(
            turn,
            input,
            context,
            persisted_at_ms,
        )?;
        let stored = snapshot_store
            .create_memory_context_snapshot(snapshot, lease.clone(), persisted_at_ms)
            .await?;
        stored.matches_turn_and_query(turn, input)?;
        Ok(stored.system_message)
    }

    fn reserve_session(&self, session_id: &SessionId) -> Result<ActiveSessionGuard> {
        let mut active = self
            .active_sessions
            .lock()
            .map_err(|_| anyhow::anyhow!("conversation execution lock is poisoned"))?;
        if !active.insert(session_id.clone()) {
            bail!("session '{session_id}' already has an execution in this process");
        }
        drop(active);

        Ok(ActiveSessionGuard {
            active_sessions: Arc::clone(&self.active_sessions),
            session_id: session_id.clone(),
        })
    }

    async fn claim_turn_lease(&self, turn: &ConversationTurn) -> Result<ConversationTurnLease> {
        let timeout_seconds = self
            .engine
            .agent_timeout_seconds(&turn.agent_id)
            .await
            .context("failed to resolve conversation worker lease duration")?;
        let ttl_ms = timeout_seconds
            .checked_mul(1_000)
            .and_then(|value| value.checked_add(30_000))
            .context("conversation worker lease duration overflow")?;
        if ttl_ms > 86_400_000 {
            bail!("agent timeout exceeds the maximum 24-hour conversation worker lease");
        }
        let now_ms = unix_timestamp_ms()?.max(turn.created_at_ms);
        self.store
            .claim_turn_lease(
                turn.id.clone(),
                self.worker_id.clone(),
                now_ms,
                i64::try_from(ttl_ms).context("conversation lease TTL exceeds storage range")?,
            )
            .await
            .context("failed to claim durable conversation worker lease")
    }

    async fn release_turn_lease(&self, lease: &ConversationTurnLease) -> Result<()> {
        let released_at_ms = unix_timestamp_ms()?.max(lease.acquired_at_ms);
        self.store
            .release_turn_lease(lease.clone(), released_at_ms)
            .await
            .context("failed to release durable conversation worker lease")?;
        Ok(())
    }

    /// Execute a conversation turn, persisting the user input before model execution
    /// and the assistant result atomically with the completed turn.
    ///
    /// Re-submit the exact same request to resume a pending turn after a process
    /// restart. Completed and failed turn IDs are terminal and cannot be re-run.
    pub async fn run(&self, request: ConversationRequest) -> Result<ConversationResponse> {
        request.validate()?;
        let _active_session = self.reserve_session(&request.session_id)?;

        let session = self
            .store
            .get_session(request.session_id.clone())
            .await?
            .with_context(|| format!("session '{}' does not exist", request.session_id))?;
        session.validate()?;
        if session.status != SessionStatus::Active {
            bail!("session '{}' is archived", session.id);
        }

        // Validate the fixed session agent and provider before creating a pending turn.
        self.engine.ensure_agent_ready(&session.agent_id).await?;

        if let Some(existing) = self.store.get_turn(request.turn_id.clone()).await? {
            if existing.status != TurnStatus::Pending {
                bail!(
                    "turn '{}' is terminal ({:?}) and cannot be executed again",
                    existing.id,
                    existing.status
                );
            }
            if existing.session_id != session.id || existing.agent_id != session.agent_id {
                bail!("pending turn ownership does not match the session");
            }
        }

        let turn = self
            .store
            .begin_turn(BeginTurnRequest {
                id: request.turn_id.clone(),
                session_id: session.id.clone(),
                agent_id: session.agent_id.clone(),
                user_message: NewConversationMessage {
                    id: request.user_message_id.clone(),
                    session_id: session.id.clone(),
                    role: ConversationRole::User,
                    content: request.input.clone(),
                    created_at_ms: request.created_at_ms,
                    execution: None,
                },
            })
            .await
            .context("failed to begin or resume durable conversation turn")?;

        let lease = self.claim_turn_lease(&turn).await?;

        // This query returns only message pairs attached to completed turns.
        // Pending and failed user inputs never enter model context.
        let completed_messages = self
            .store
            .list_completed_turn_messages(session.id.clone(), self.config.history_turn_limit)
            .await
            .context("failed to load completed conversation history")?;
        let history = history_to_model_messages(completed_messages)?;
        let memory_context = match self
            .build_memory_context(&turn, &lease, &request.input)
            .await
        {
            Ok(context) => context,
            Err(error) => {
                self.fail_pending_turn(&turn, &lease, "agent_execution_failed")
                    .await
                    .context(
                        "memory recall failed and its pending turn could not be marked failed",
                    )?;
                return Err(error).context("failed to build bounded agent memory context");
            }
        };

        let execution_result = if let Some(tool_use) = &self.tool_use {
            tool_use
                .run_with_system_context(
                    AgentToolUseRequest {
                        agent_id: session.agent_id.clone(),
                        execution_scope: request.turn_id.as_str().to_owned(),
                        history,
                        input: request.input,
                        session_id: Some(session.id.clone()),
                        turn_id: Some(turn.id.clone()),
                        fencing_token: Some(lease.fencing_token),
                    },
                    memory_context.clone(),
                )
                .await
                .map(|result| result.execution)
        } else {
            self.engine
                .run_with_history_and_system_context(
                    AgentRunHistoryRequest {
                        agent_id: session.agent_id,
                        history,
                        input: request.input,
                    },
                    memory_context,
                )
                .await
        };

        let execution = match execution_result {
            Ok(result) => result,
            Err(error) => {
                self.fail_pending_turn(&turn, &lease, "agent_execution_failed")
                    .await
                    .context("agent execution failed and its turn could not be marked failed")?;
                return Err(error).context("conversation agent execution failed");
            }
        };

        if execution.output.trim().is_empty() {
            self.fail_pending_turn(&turn, &lease, "empty_model_response")
                .await
                .context("empty model response and its turn could not be marked failed")?;
            bail!("agent returned an empty assistant response");
        }

        let completed_at_ms = unix_timestamp_ms()?.max(turn.created_at_ms);
        let completed = self
            .store
            .complete_turn_with_lease(
                CompleteTurnRequest {
                    turn_id: turn.id.clone(),
                    assistant_message: NewConversationMessage {
                        id: request.assistant_message_id,
                        session_id: session.id,
                        role: ConversationRole::Assistant,
                        content: execution.output.clone(),
                        created_at_ms: completed_at_ms,
                        execution: Some(AssistantExecutionMetadata {
                            provider_id: execution.provider.clone(),
                            model_id: execution.model.clone(),
                            finish_reason: execution.finish_reason,
                            usage: execution.usage,
                        }),
                    },
                    completed_at_ms,
                },
                lease.clone(),
            )
            .await
            .context("failed to atomically persist assistant response and complete turn")?;

        if completed.status != TurnStatus::Completed {
            bail!("storage returned a non-completed turn after successful completion");
        }
        let _ = self.release_turn_lease(&lease).await;

        Ok(ConversationResponse {
            turn: completed,
            execution,
        })
    }

    /// Stream a durable conversation turn.
    ///
    /// Streaming remains text-only in the current tool-use milestone. Configuring
    /// a Tool Engine affects run(), not this streaming path.
    ///
    /// Text deltas are forwarded immediately but remain transient. The assistant
    /// message is committed only after the provider emits its terminal Completed
    /// event. Dropping this stream cancels the provider stream and deliberately
    /// leaves the turn pending so the same request can resume it later.
    ///
    /// Provider errors and timeouts mark the turn failed using a safe failure code.
    /// A stream that ends without a terminal completion event is also failed.
    /// Stream a durable conversation turn, optionally including bounded read-only
    /// model/tool/model orchestration when the service was constructed with a ToolEngine.
    ///
    /// Text and tool status events are transient. The assistant message is committed
    /// only after the final model response is terminal and the complete turn is stored.
    /// Cancelling before any tool crosses the durable execution boundary leaves the
    /// turn resumable. If any tool call has a ledger record, a retry fails closed with
    /// tool_recovery_required because tool results are not checkpointed yet.
    pub async fn run_stream(
        &self,
        request: ConversationRequest,
    ) -> Result<ConversationEventStream> {
        request.validate()?;
        let active_session = self.reserve_session(&request.session_id)?;

        let session = self
            .store
            .get_session(request.session_id.clone())
            .await?
            .with_context(|| format!("session '{}' does not exist", request.session_id))?;
        session.validate()?;
        if session.status != SessionStatus::Active {
            bail!("session '{}' is archived", session.id);
        }

        // Resolve the immutable route before beginning the durable turn.
        let route = self.engine.agent_model_route(&session.agent_id).await?;

        if let Some(existing) = self.store.get_turn(request.turn_id.clone()).await? {
            if existing.status != TurnStatus::Pending {
                bail!(
                    "turn '{}' is terminal ({:?}) and cannot be streamed again",
                    existing.id,
                    existing.status
                );
            }
            if existing.session_id != session.id || existing.agent_id != session.agent_id {
                bail!("pending turn ownership does not match the session");
            }
        }

        let turn = self
            .store
            .begin_turn(BeginTurnRequest {
                id: request.turn_id.clone(),
                session_id: session.id.clone(),
                agent_id: session.agent_id.clone(),
                user_message: NewConversationMessage {
                    id: request.user_message_id.clone(),
                    session_id: session.id.clone(),
                    role: ConversationRole::User,
                    content: request.input.clone(),
                    created_at_ms: request.created_at_ms,
                    execution: None,
                },
            })
            .await
            .context("failed to begin or resume durable streaming conversation turn")?;

        let lease = self.claim_turn_lease(&turn).await?;

        let completed_messages = self
            .store
            .list_completed_turn_messages(session.id.clone(), self.config.history_turn_limit)
            .await
            .context("failed to load completed conversation history")?;
        let history = history_to_model_messages(completed_messages)?;
        let memory_context = match self
            .build_memory_context(&turn, &lease, &request.input)
            .await
        {
            Ok(context) => context,
            Err(error) => {
                self.fail_pending_turn(&turn, &lease, "stream_execution_failed")
                    .await
                    .context(
                        "memory recall failed and its streaming turn could not be marked failed",
                    )?;
                return Err(error).context("failed to build bounded streaming memory context");
            }
        };

        let provider_events: ConversationExecutionEventStream = if let Some(tool_use) =
            &self.tool_use
        {
            let execution_scope = request.turn_id.as_str().to_owned();
            let tool_stream = match tool_use
                .run_stream_with_system_context(
                    AgentToolUseRequest {
                        agent_id: session.agent_id.clone(),
                        execution_scope,
                        history,
                        input: request.input.clone(),
                        session_id: Some(session.id.clone()),
                        turn_id: Some(turn.id.clone()),
                        fencing_token: Some(lease.fencing_token),
                    },
                    memory_context.clone(),
                )
                .await
            {
                Ok(stream) => stream,
                Err(error) => {
                    let failure_code = if format!("{error:#}").contains("tool_recovery_required") {
                        "tool_recovery_required"
                    } else {
                        "stream_execution_failed"
                    };
                    self.fail_pending_turn(&turn, &lease, failure_code)
                        .await
                        .context(
                            "tool stream startup failed and its turn could not be marked failed",
                        )?;
                    return Err(error).context("conversation tool stream startup failed");
                }
            };
            Box::pin(tool_stream.map(|event| event.map(ConversationExecutionEvent::ToolUse)))
        } else {
            let model_stream = match self
                .engine
                .run_stream_with_history_and_system_context(
                    AgentRunHistoryRequest {
                        agent_id: session.agent_id.clone(),
                        history,
                        input: request.input.clone(),
                    },
                    memory_context,
                )
                .await
            {
                Ok(stream) => stream,
                Err(error) => {
                    self.fail_pending_turn(&turn, &lease, "stream_execution_failed")
                        .await
                        .context("stream startup failed and its turn could not be marked failed")?;
                    return Err(error).context("conversation stream startup failed");
                }
            };
            Box::pin(model_stream.map(|event| event.map(ConversationExecutionEvent::Model)))
        };

        let store = Arc::clone(&self.store);
        let turn_for_stream = turn.clone();
        let lease_for_stream = lease.clone();
        let session_id = session.id;
        let assistant_message_id = request.assistant_message_id;
        let agent_id = session.agent_id;
        let provider_id = route.provider;
        let model_id = route.model;
        let started = Instant::now();

        let stream = async_stream::stream! {
            // Keep the per-service session guard for the full stream lifetime.
            // Dropping before terminal completion releases the guard and leaves the
            // durable turn pending; the tool ledger prevents replay after a tool ran.
            let _active_session = active_session;
            let mut provider_events = provider_events;
            let mut text_output = String::new();

            while let Some(event) = provider_events.next().await {
                match event {
                    Err(error) => {
                        match fail_pending_turn_in_store(
                            store.as_ref(),
                            &turn_for_stream,
                            &lease_for_stream,
                            "stream_execution_failed",
                        )
                        .await
                        {
                            Ok(()) => yield Err(error.context(
                                "conversation stream failed; no partial assistant response was saved",
                            )),
                            Err(storage_error) => yield Err(storage_error.context(format!(
                                "conversation stream failed ({error:#}) and its turn could not be marked failed"
                            ))),
                        }
                        return;
                    }
                    Ok(ConversationExecutionEvent::Model(ModelStreamEvent::TextDelta(delta)))
                    | Ok(ConversationExecutionEvent::ToolUse(AgentToolUseStreamEvent::TextDelta(delta))) => {
                        if !delta.is_empty() {
                            text_output.push_str(&delta);
                            yield Ok(ConversationStreamEvent::TextDelta(delta));
                        }
                    }
                    Ok(ConversationExecutionEvent::Model(ModelStreamEvent::ToolCallDelta(_))) => {
                        let error = anyhow!(
                            "provider streamed a tool call into a text-only conversation path"
                        );
                        match fail_pending_turn_in_store(
                            store.as_ref(),
                            &turn_for_stream,
                            &lease_for_stream,
                            "stream_execution_failed",
                        )
                        .await
                        {
                            Ok(()) => yield Err(error),
                            Err(storage_error) => yield Err(storage_error.context(
                                "unexpected tool-call stream and its turn could not be marked failed",
                            )),
                        }
                        return;
                    }
                    Ok(ConversationExecutionEvent::ToolUse(AgentToolUseStreamEvent::ToolExecutionStarted {
                        tool_id,
                        tool_name,
                    })) => {
                        yield Ok(ConversationStreamEvent::ToolExecutionStarted {
                            tool_id,
                            tool_name,
                        });
                    }
                    Ok(ConversationExecutionEvent::ToolUse(AgentToolUseStreamEvent::ToolExecutionCompleted {
                        tool_id,
                        tool_name,
                        duration_ms,
                    })) => {
                        yield Ok(ConversationStreamEvent::ToolExecutionCompleted {
                            tool_id,
                            tool_name,
                            duration_ms,
                        });
                    }
                    Ok(ConversationExecutionEvent::ToolUse(AgentToolUseStreamEvent::ToolExecutionFailed {
                        tool_id,
                        tool_name,
                        code,
                        execution_started,
                    })) => {
                        yield Ok(ConversationStreamEvent::ToolExecutionFailed {
                            tool_id,
                            tool_name,
                            code,
                            execution_started,
                        });
                    }
                    Ok(ConversationExecutionEvent::Model(ModelStreamEvent::Completed {
                        finish_reason,
                        usage,
                    })) => {
                        if text_output.trim().is_empty() {
                            match fail_pending_turn_in_store(
                                store.as_ref(),
                                &turn_for_stream,
                                &lease_for_stream,
                                "empty_model_response",
                            )
                            .await
                            {
                                Ok(()) => yield Err(anyhow!("agent returned an empty streamed response")),
                                Err(storage_error) => yield Err(storage_error.context(
                                    "empty model response and its turn could not be marked failed",
                                )),
                            }
                            return;
                        }

                        let execution = AgentRunResult {
                            agent_id: agent_id.clone(),
                            provider: provider_id.clone(),
                            model: model_id.clone(),
                            output: text_output,
                            finish_reason,
                            usage,
                            duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
                        };
                        match complete_streamed_turn(
                            store.as_ref(),
                            &turn_for_stream,
                            &lease_for_stream,
                            &session_id,
                            &assistant_message_id,
                            execution,
                        )
                        .await
                        {
                            Ok(response) => yield Ok(ConversationStreamEvent::Completed(Box::new(response))),
                            Err(error) => yield Err(error.context(
                                "failed to atomically persist streamed response and complete turn",
                            )),
                        }
                        return;
                    }
                    Ok(ConversationExecutionEvent::ToolUse(AgentToolUseStreamEvent::Completed(response))) => {
                        let execution = response.execution;
                        if execution.output.trim().is_empty() {
                            match fail_pending_turn_in_store(
                                store.as_ref(),
                                &turn_for_stream,
                                &lease_for_stream,
                                "empty_model_response",
                            )
                            .await
                            {
                                Ok(()) => yield Err(anyhow!("agent returned an empty final streamed response")),
                                Err(storage_error) => yield Err(storage_error.context(
                                    "empty final response and its turn could not be marked failed",
                                )),
                            }
                            return;
                        }
                        match complete_streamed_turn(
                            store.as_ref(),
                            &turn_for_stream,
                            &lease_for_stream,
                            &session_id,
                            &assistant_message_id,
                            execution,
                        )
                        .await
                        {
                            Ok(response) => yield Ok(ConversationStreamEvent::Completed(Box::new(response))),
                            Err(error) => yield Err(error.context(
                                "failed to atomically persist streamed tool-use response and complete turn",
                            )),
                        }
                        return;
                    }
                }
            }

            match fail_pending_turn_in_store(
                store.as_ref(),
                &turn_for_stream,
                &lease_for_stream,
                "stream_incomplete",
            )
            .await
            {
                Ok(()) => yield Err(anyhow!("provider stream ended without a terminal completion event")),
                Err(storage_error) => yield Err(storage_error.context(
                    "incomplete stream and its turn could not be marked failed",
                )),
            }
        };

        Ok(Box::pin(stream))
    }

    async fn fail_pending_turn(
        &self,
        turn: &ConversationTurn,
        lease: &ConversationTurnLease,
        code: &str,
    ) -> Result<()> {
        self.store
            .fail_turn_with_lease(
                FailTurnRequest {
                    turn_id: turn.id.clone(),
                    failed_at_ms: unix_timestamp_ms()?.max(turn.created_at_ms),
                    failure_code: TurnFailureCode::new(code)?,
                },
                lease.clone(),
            )
            .await?;
        let _ = self.release_turn_lease(lease).await;
        Ok(())
    }
}

async fn fail_pending_turn_in_store(
    store: &dyn ConversationTurnStore,
    turn: &ConversationTurn,
    lease: &ConversationTurnLease,
    code: &str,
) -> Result<()> {
    store
        .fail_turn_with_lease(
            FailTurnRequest {
                turn_id: turn.id.clone(),
                failed_at_ms: unix_timestamp_ms()?.max(turn.created_at_ms),
                failure_code: TurnFailureCode::new(code)?,
            },
            lease.clone(),
        )
        .await?;
    let _ = store
        .release_turn_lease(
            lease.clone(),
            unix_timestamp_ms()?.max(lease.acquired_at_ms),
        )
        .await?;
    Ok(())
}

async fn complete_streamed_turn(
    store: &dyn ConversationTurnStore,
    turn: &ConversationTurn,
    lease: &ConversationTurnLease,
    session_id: &SessionId,
    assistant_message_id: &MessageId,
    execution: AgentRunResult,
) -> Result<ConversationResponse> {
    if execution.output.trim().is_empty() {
        bail!("agent returned an empty streamed response");
    }
    let completed_at_ms = unix_timestamp_ms()?.max(turn.created_at_ms);
    let completed = store
        .complete_turn_with_lease(
            CompleteTurnRequest {
                turn_id: turn.id.clone(),
                assistant_message: NewConversationMessage {
                    id: assistant_message_id.clone(),
                    session_id: session_id.clone(),
                    role: ConversationRole::Assistant,
                    content: execution.output.clone(),
                    created_at_ms: completed_at_ms,
                    execution: Some(AssistantExecutionMetadata {
                        provider_id: execution.provider.clone(),
                        model_id: execution.model.clone(),
                        finish_reason: execution.finish_reason,
                        usage: execution.usage,
                    }),
                },
                completed_at_ms,
            },
            lease.clone(),
        )
        .await
        .context("failed to atomically persist assistant response and complete turn")?;
    let _ = store
        .release_turn_lease(
            lease.clone(),
            unix_timestamp_ms()?.max(lease.acquired_at_ms),
        )
        .await?;
    if completed.status != TurnStatus::Completed {
        bail!("storage returned a non-completed turn after successful completion");
    }
    Ok(ConversationResponse {
        turn: completed,
        execution,
    })
}

fn history_to_model_messages(messages: Vec<ConversationMessage>) -> Result<Vec<ModelMessage>> {
    if messages.len() % 2 != 0 {
        bail!("completed conversation history contains an incomplete message pair");
    }

    let mut history = Vec::with_capacity(messages.len());
    for pair in messages.chunks_exact(2) {
        if pair[0].role != ConversationRole::User
            || pair[1].role != ConversationRole::Assistant
            || pair[0].session_id != pair[1].session_id
            || pair[0].sequence >= pair[1].sequence
        {
            bail!("completed conversation history contains an invalid turn message pair");
        }
        history.push(ModelMessage {
            role: MessageRole::User,
            content: pair[0].content.clone(),
        });
        history.push(ModelMessage {
            role: MessageRole::Assistant,
            content: pair[1].content.clone(),
        });
    }
    Ok(history)
}

static NEXT_CONVERSATION_WORKER_ID: AtomicU64 = AtomicU64::new(1);

fn new_conversation_worker_id() -> String {
    let sequence = NEXT_CONVERSATION_WORKER_ID.fetch_add(1, Ordering::Relaxed);
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("worker-{}-{nonce}-{sequence}", std::process::id())
}

fn unix_timestamp_ms() -> Result<i64> {
    let milliseconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system clock is before the Unix epoch")?
        .as_millis();
    i64::try_from(milliseconds).context("system timestamp exceeds the supported range")
}
