//! Durable non-streaming conversation orchestration.
//!
//! This layer coordinates the provider-neutral Agent Engine with the durable
//! conversation-turn port. It never depends on a concrete provider or database.

use crate::{
    AgentEngine, AgentRunHistoryRequest, AgentRunResult, AgentToolUseConfig, AgentToolUseRequest,
    AgentToolUseService, AssistantExecutionMetadata, BeginTurnRequest, CompleteTurnRequest,
    ConversationMessage, ConversationRole, ConversationTurn, ConversationTurnStore,
    FailTurnRequest, MessageId, MessageRole, ModelMessage, ModelStreamEvent,
    NewConversationMessage, SessionId, SessionStatus, ToolEngine, TurnFailureCode, TurnId,
    TurnStatus, MAX_PAGE_SIZE,
};
use anyhow::{anyhow, bail, Context, Result};
use futures_core::Stream;
use futures_util::StreamExt;
use std::{
    collections::HashSet,
    pin::Pin,
    sync::{Arc, Mutex},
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
    Completed(Box<ConversationResponse>),
}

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
    store: Arc<dyn ConversationTurnStore>,
    config: ConversationServiceConfig,
    active_sessions: Arc<Mutex<HashSet<SessionId>>>,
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
            store,
            config,
            active_sessions: Arc::new(Mutex::new(HashSet::new())),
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

        // This query returns only message pairs attached to completed turns.
        // Pending and failed user inputs never enter model context.
        let completed_messages = self
            .store
            .list_completed_turn_messages(session.id.clone(), self.config.history_turn_limit)
            .await
            .context("failed to load completed conversation history")?;
        let history = history_to_model_messages(completed_messages)?;

        let execution_result = if let Some(tool_use) = &self.tool_use {
            tool_use
                .run(AgentToolUseRequest {
                    agent_id: session.agent_id.clone(),
                    execution_scope: request.turn_id.as_str().to_owned(),
                    history,
                    input: request.input,
                    session_id: Some(session.id.clone()),
                })
                .await
                .map(|result| result.execution)
        } else {
            self.engine
                .run_with_history(AgentRunHistoryRequest {
                    agent_id: session.agent_id,
                    history,
                    input: request.input,
                })
                .await
        };

        let execution = match execution_result {
            Ok(result) => result,
            Err(error) => {
                self.fail_pending_turn(&turn, "agent_execution_failed")
                    .await
                    .context("agent execution failed and its turn could not be marked failed")?;
                return Err(error).context("conversation agent execution failed");
            }
        };

        if execution.output.trim().is_empty() {
            self.fail_pending_turn(&turn, "empty_model_response")
                .await
                .context("empty model response and its turn could not be marked failed")?;
            bail!("agent returned an empty assistant response");
        }

        let completed_at_ms = unix_timestamp_ms()?.max(turn.created_at_ms);
        let completed = self
            .store
            .complete_turn(CompleteTurnRequest {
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
            })
            .await
            .context("failed to atomically persist assistant response and complete turn")?;

        if completed.status != TurnStatus::Completed {
            bail!("storage returned a non-completed turn after successful completion");
        }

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

        // Resolving the route also verifies the registered provider before creating
        // the durable pending turn.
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

        let completed_messages = self
            .store
            .list_completed_turn_messages(session.id.clone(), self.config.history_turn_limit)
            .await
            .context("failed to load completed conversation history")?;
        let history = history_to_model_messages(completed_messages)?;

        let started = Instant::now();
        let provider_events = match self
            .engine
            .run_stream_with_history(AgentRunHistoryRequest {
                agent_id: session.agent_id.clone(),
                history,
                input: request.input,
            })
            .await
        {
            Ok(events) => events,
            Err(error) => {
                self.fail_pending_turn(&turn, "stream_execution_failed")
                    .await
                    .context("stream startup failed and its turn could not be marked failed")?;
                return Err(error).context("conversation stream startup failed");
            }
        };

        let store = Arc::clone(&self.store);
        let turn_for_stream = turn.clone();
        let session_id = session.id;
        let agent_id = session.agent_id;
        let assistant_message_id = request.assistant_message_id;
        let provider_id = route.provider;
        let model_id = route.model;

        let stream = async_stream::stream! {
            // Keep the per-service session guard for the full lifetime of the stream.
            // Dropping the stream releases the guard and leaves the turn pending.
            let _active_session = active_session;
            let mut provider_events = provider_events;
            let mut output = String::new();

            while let Some(event) = provider_events.next().await {
                match event {
                    Ok(ModelStreamEvent::TextDelta(delta)) => {
                        if !delta.is_empty() {
                            output.push_str(&delta);
                            yield Ok(ConversationStreamEvent::TextDelta(delta));
                        }
                    }
                    Ok(ModelStreamEvent::ToolCallDelta(_)) => {
                        let error = anyhow!("provider streamed a tool call into a text-only conversation path");
                        match fail_pending_turn_in_store(
                            store.as_ref(),
                            &turn_for_stream,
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
                    Ok(ModelStreamEvent::Completed {
                        finish_reason,
                        usage,
                    }) => {
                        if output.trim().is_empty() {
                            let error = anyhow!("agent returned an empty streamed response");
                            match fail_pending_turn_in_store(
                                store.as_ref(),
                                &turn_for_stream,
                                "empty_model_response",
                            )
                            .await
                            {
                                Ok(()) => yield Err(error),
                                Err(storage_error) => yield Err(storage_error.context(
                                    "empty model response and its turn could not be marked failed",
                                )),
                            }
                            return;
                        }

                        let completed_at_ms = match unix_timestamp_ms() {
                            Ok(timestamp) => timestamp.max(turn_for_stream.created_at_ms),
                            Err(error) => {
                                yield Err(error.context(
                                    "failed to timestamp completed streaming response",
                                ));
                                return;
                            }
                        };
                        let execution = AgentRunResult {
                            agent_id: agent_id.clone(),
                            provider: provider_id.clone(),
                            model: model_id.clone(),
                            output: output.clone(),
                            finish_reason,
                            usage,
                            duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
                        };
                        let completion = store
                            .complete_turn(CompleteTurnRequest {
                                turn_id: turn_for_stream.id.clone(),
                                assistant_message: NewConversationMessage {
                                    id: assistant_message_id.clone(),
                                    session_id: session_id.clone(),
                                    role: ConversationRole::Assistant,
                                    content: output,
                                    created_at_ms: completed_at_ms,
                                    execution: Some(AssistantExecutionMetadata {
                                        provider_id: provider_id.clone(),
                                        model_id: model_id.clone(),
                                        finish_reason,
                                        usage,
                                    }),
                                },
                                completed_at_ms,
                            })
                            .await;

                        match completion {
                            Ok(completed) if completed.status == TurnStatus::Completed => {
                                yield Ok(ConversationStreamEvent::Completed(
                                    Box::new(ConversationResponse {
                                        turn: completed,
                                        execution,
                                    }),
                                ));
                            }
                            Ok(_) => {
                                yield Err(anyhow!(
                                    "storage returned a non-completed turn after stream completion"
                                ));
                            }
                            Err(error) => {
                                // The storage transaction is atomic. On failure the turn
                                // remains pending and can be resumed with the same IDs.
                                yield Err(error.context(
                                    "failed to atomically persist streamed response and complete turn",
                                ));
                            }
                        }
                        return;
                    }
                    Err(error) => {
                        match fail_pending_turn_in_store(
                            store.as_ref(),
                            &turn_for_stream,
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
                }
            }

            let error = anyhow!("provider stream ended without a terminal completion event");
            match fail_pending_turn_in_store(
                store.as_ref(),
                &turn_for_stream,
                "stream_incomplete",
            )
            .await
            {
                Ok(()) => yield Err(error),
                Err(storage_error) => yield Err(storage_error.context(
                    "incomplete stream and its turn could not be marked failed",
                )),
            }
        };

        Ok(Box::pin(stream))
    }

    async fn fail_pending_turn(&self, turn: &ConversationTurn, code: &str) -> Result<()> {
        self.store
            .fail_turn(FailTurnRequest {
                turn_id: turn.id.clone(),
                failed_at_ms: unix_timestamp_ms()?.max(turn.created_at_ms),
                failure_code: TurnFailureCode::new(code)?,
            })
            .await?;
        Ok(())
    }
}

async fn fail_pending_turn_in_store(
    store: &dyn ConversationTurnStore,
    turn: &ConversationTurn,
    code: &str,
) -> Result<()> {
    store
        .fail_turn(FailTurnRequest {
            turn_id: turn.id.clone(),
            failed_at_ms: unix_timestamp_ms()?.max(turn.created_at_ms),
            failure_code: TurnFailureCode::new(code)?,
        })
        .await?;
    Ok(())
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

fn unix_timestamp_ms() -> Result<i64> {
    let milliseconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system clock is before the Unix epoch")?
        .as_millis();
    i64::try_from(milliseconds).context("system timestamp exceeds the supported range")
}
