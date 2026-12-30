//! Bounded, non-streaming model/tool/model orchestration.
//!
//! The service exposes only policy-approved read-only tools to the model,
//! validates every returned function call, and dispatches it through ToolEngine.
//! Tool calls are sequential and bounded. Side-effecting tools are intentionally
//! excluded until a durable execution ledger can make crash recovery safe.

use crate::{
    AgentEngine, AgentRunHistoryRequest, AgentRunResult, FinishReason, ModelMessage,
    ModelStreamEvent, ModelToolCall, ModelToolCallDelta, ModelToolDefinition, ModelToolExchange,
    ModelToolResult, SessionId, TokenUsage, ToolCallId, ToolEngine, ToolErrorCode,
    ToolExecutionContext, ToolExecutionRequest, ToolId,
};
use anyhow::{anyhow, bail, Context, Result};
use futures_core::Stream;
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashSet},
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};

const MAX_TOOL_ROUNDS: u32 = 8;
const MAX_TOOL_CALLS: u32 = 32;
const MAX_TOOL_CALLS_PER_ROUND: u32 = 8;
const MAX_EXPOSED_TOOLS: usize = 32;

/// Bounds applied to one model/tool/model execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentToolUseConfig {
    /// Maximum assistant responses that may request tool execution.
    pub max_tool_rounds: u32,
    /// Maximum individual tool calls across all rounds.
    pub max_tool_calls: u32,
    /// Maximum calls accepted from one assistant response.
    pub max_tool_calls_per_round: u32,
}

impl Default for AgentToolUseConfig {
    fn default() -> Self {
        Self {
            max_tool_rounds: 4,
            max_tool_calls: 8,
            max_tool_calls_per_round: 4,
        }
    }
}

impl AgentToolUseConfig {
    pub fn validate(&self) -> Result<()> {
        if !(1..=MAX_TOOL_ROUNDS).contains(&self.max_tool_rounds) {
            bail!("max_tool_rounds must be between 1 and {MAX_TOOL_ROUNDS}");
        }
        if !(1..=MAX_TOOL_CALLS).contains(&self.max_tool_calls) {
            bail!("max_tool_calls must be between 1 and {MAX_TOOL_CALLS}");
        }
        if !(1..=MAX_TOOL_CALLS_PER_ROUND).contains(&self.max_tool_calls_per_round) {
            bail!("max_tool_calls_per_round must be between 1 and {MAX_TOOL_CALLS_PER_ROUND}");
        }
        if self.max_tool_calls_per_round > self.max_tool_calls {
            bail!("max_tool_calls_per_round cannot exceed max_tool_calls");
        }
        Ok(())
    }
}

/// Input for one bounded tool-use execution.
#[derive(Debug, Clone)]
pub struct AgentToolUseRequest {
    pub agent_id: String,
    /// Globally unique and stable for retries of one logical execution.
    /// ConversationService supplies the durable TurnId.
    pub execution_scope: String,
    pub history: Vec<ModelMessage>,
    pub input: String,
    pub session_id: Option<SessionId>,
}

impl AgentToolUseRequest {
    fn validate(&self) -> Result<()> {
        if self.execution_scope.trim().is_empty() {
            bail!("agent tool-use execution_scope must not be empty");
        }
        // Reserve enough room for the highest bounded tool-call ordinal.
        ToolCallId::new(format!("{}-tool-32", self.execution_scope))?;
        Ok(())
    }

    fn to_history_request(&self) -> AgentRunHistoryRequest {
        AgentRunHistoryRequest {
            agent_id: self.agent_id.clone(),
            history: self.history.clone(),
            input: self.input.clone(),
        }
    }
}

/// Final assistant result plus bounded tool-use accounting.
#[derive(Debug, Clone)]
pub struct AgentToolUseResponse {
    pub execution: AgentRunResult,
    pub tool_rounds: u32,
    pub tool_calls_requested: u32,
    pub tool_calls_executed: u32,
}

/// Event emitted by bounded streaming tool orchestration.
#[derive(Debug, Clone)]
pub enum AgentToolUseStreamEvent {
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
    Completed(Box<AgentToolUseResponse>),
}

/// Owned stream returned by AgentToolUseService::run_stream.
pub type AgentToolUseEventStream =
    Pin<Box<dyn Stream<Item = Result<AgentToolUseStreamEvent>> + Send + 'static>>;

const MAX_STREAM_TOOL_ARGUMENT_BYTES: usize = 1_048_576;

#[derive(Default)]
struct PendingStreamToolCall {
    id: Option<String>,
    name: Option<String>,
    arguments: String,
}

impl PendingStreamToolCall {
    fn append(&mut self, delta: ModelToolCallDelta) -> Result<()> {
        if let Some(id) = delta.id {
            set_consistent_fragment(&mut self.id, id, "tool-call ID")?;
        }
        if let Some(name) = delta.name {
            set_consistent_fragment(&mut self.name, name, "tool function name")?;
        }
        let new_len = self
            .arguments
            .len()
            .checked_add(delta.arguments_delta.len())
            .context("streamed tool arguments length overflowed")?;
        if new_len > MAX_STREAM_TOOL_ARGUMENT_BYTES {
            bail!("streamed tool arguments exceeded the maximum size");
        }
        self.arguments.push_str(&delta.arguments_delta);
        Ok(())
    }

    fn finish(self) -> Result<ModelToolCall> {
        let id = self.id.context("streamed tool call is missing its ID")?;
        ToolCallId::new(id.clone())
            .context("provider returned an invalid streamed tool-call ID")?;
        let name = self
            .name
            .filter(|name| !name.trim().is_empty())
            .context("streamed tool call is missing its function name")?;
        let arguments: Value = serde_json::from_str(&self.arguments)
            .context("provider returned incomplete or invalid streamed tool arguments")?;
        if !arguments.is_object() {
            bail!("streamed tool-call arguments must be a JSON object");
        }
        Ok(ModelToolCall {
            id,
            name,
            arguments,
        })
    }
}

fn set_consistent_fragment(target: &mut Option<String>, value: String, field: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("streamed {field} must not be empty");
    }
    match target {
        Some(existing) if existing != &value => {
            bail!("provider changed the streamed {field} during one tool call");
        }
        Some(_) => {}
        None => *target = Some(value),
    }
    Ok(())
}

fn finish_stream_tool_calls(
    pending: std::collections::BTreeMap<u32, PendingStreamToolCall>,
) -> Result<Vec<ModelToolCall>> {
    let count = pending.len();
    let mut calls = Vec::with_capacity(count);
    for (expected_index, (index, call)) in pending.into_iter().enumerate() {
        if index != expected_index as u32 {
            bail!("provider streamed non-contiguous tool-call indexes");
        }
        calls.push(call.finish()?);
    }
    Ok(calls)
}

/// Coordinates AgentEngine with the governed ToolEngine.
///
/// The service has no provider-specific behavior. The selected ModelProvider
/// maps the neutral tool-call contracts to its own protocol.
#[derive(Clone)]
pub struct AgentToolUseService {
    engine: Arc<AgentEngine>,
    tools: Arc<ToolEngine>,
    config: AgentToolUseConfig,
}

impl AgentToolUseService {
    pub fn new(engine: Arc<AgentEngine>, tools: Arc<ToolEngine>) -> Self {
        Self::with_config(engine, tools, AgentToolUseConfig::default())
            .expect("default agent tool-use configuration is valid")
    }

    pub fn with_config(
        engine: Arc<AgentEngine>,
        tools: Arc<ToolEngine>,
        config: AgentToolUseConfig,
    ) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            engine,
            tools,
            config,
        })
    }

    pub async fn run(&self, request: AgentToolUseRequest) -> Result<AgentToolUseResponse> {
        request.validate()?;
        let history_request = request.to_history_request();
        history_request.validate()?;
        let timeout_agent_id = history_request.agent_id.clone();
        let timeout_seconds = self
            .engine
            .agent_timeout_seconds(&request.agent_id)
            .await
            .context("failed to resolve agent execution timeout")?;

        tokio::time::timeout(
            Duration::from_secs(timeout_seconds),
            self.run_inner(request, history_request),
        )
        .await
        .with_context(|| {
            format!(
                "agent '{}' exceeded its {} second total tool-use timeout",
                timeout_agent_id, timeout_seconds
            )
        })?
    }

    /// Check that a pending conversation turn has no previous tool executions.
    ///
    /// Tool-use outcomes are not checkpointed into the conversation store yet.
    /// A pending turn with any durable tool call must therefore fail closed rather
    /// than replaying work whose result may have been lost.
    pub async fn ensure_stream_execution_scope_unused(&self, execution_scope: &str) -> Result<()> {
        self.tools
            .ensure_execution_scope_unused(execution_scope, self.config.max_tool_calls)
            .await
            .context("streaming tool-use turn contains previous execution records and cannot be replayed")
    }

    /// Run the bounded model/tool/model loop while forwarding text and tool status.
    ///
    /// Tool calls are assembled only from complete provider events. No native
    /// handler is dispatched until the provider emits its terminal completion.
    pub async fn run_stream(
        &self,
        request: AgentToolUseRequest,
    ) -> Result<AgentToolUseEventStream> {
        request.validate()?;
        let history_request = request.to_history_request();
        history_request.validate()?;
        let timeout_seconds = self
            .engine
            .agent_timeout_seconds(&request.agent_id)
            .await
            .context("failed to resolve agent streaming timeout")?;

        self.ensure_stream_execution_scope_unused(&request.execution_scope)
            .await?;

        let definitions = self
            .tools
            .available_read_only_definitions(&request.agent_id, request.session_id.clone())
            .await
            .into_iter()
            .take(MAX_EXPOSED_TOOLS)
            .collect::<Vec<_>>();

        let mut alias_to_definition = BTreeMap::new();
        let mut model_tools = Vec::with_capacity(definitions.len());
        for (index, definition) in definitions.iter().enumerate() {
            let alias = format!("astra_tool_{index}");
            alias_to_definition.insert(alias.clone(), definition.clone());
            model_tools.push(ModelToolDefinition {
                name: alias,
                description: format!("{}: {}", definition.name, definition.description),
                parameters: definition.input_schema.clone(),
            });
        }

        let service = self.clone();
        let request_for_stream = request.clone();
        let history_for_stream = history_request;
        let tools_for_stream = model_tools;
        let aliases_for_stream = alias_to_definition;
        let route = self.engine.agent_model_route(&request.agent_id).await?;
        let started = Instant::now();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_seconds);
        let stream = async_stream::stream! {
            let mut exchanges = Vec::new();
            let mut seen_call_ids = HashSet::new();
            let mut tool_rounds = 0_u32;
            let mut tool_calls_requested = 0_u32;
            let mut tool_calls_executed = 0_u32;
            let mut total_usage = TokenUsage::default();
            let mut has_usage = false;
            let mut complete_output = String::new();

            loop {
                let step_stream = tokio::time::timeout_at(
                    deadline,
                    service.engine.run_tool_model_stream_step(
                        history_for_stream.clone(),
                        tools_for_stream.clone(),
                        exchanges.clone(),
                    ),
                )
                .await;
                let mut step_stream = match step_stream {
                    Ok(Ok(stream)) => stream,
                    Ok(Err(error)) => {
                        yield Err(error.context("streaming model generation failed during tool orchestration"));
                        return;
                    }
                    Err(_) => {
                        yield Err(anyhow!("agent exceeded its total streaming tool-use timeout"));
                        return;
                    }
                };

                let mut step_text = String::new();
                let mut pending_calls = std::collections::BTreeMap::new();
                let mut finish_reason = FinishReason::Other;
                let mut step_usage = None;
                let mut received_terminal = false;

                loop {
                    let next = tokio::time::timeout_at(deadline, step_stream.next()).await;
                    let next = match next {
                        Ok(next) => next,
                        Err(_) => {
                            yield Err(anyhow!("agent exceeded its total streaming tool-use timeout"));
                            return;
                        }
                    };
                    match next {
                        Some(Ok(ModelStreamEvent::TextDelta(delta))) => {
                            if !delta.is_empty() {
                                step_text.push_str(&delta);
                                complete_output.push_str(&delta);
                                yield Ok(AgentToolUseStreamEvent::TextDelta(delta));
                            }
                        }
                        Some(Ok(ModelStreamEvent::ToolCallDelta(delta))) => {
                            if delta.index >= service.config.max_tool_calls_per_round {
                                yield Err(anyhow!("provider exceeded the configured per-round tool-call limit"));
                                return;
                            }
                            if !pending_calls.contains_key(&delta.index)
                                && pending_calls.len() >= service.config.max_tool_calls_per_round as usize
                            {
                                yield Err(anyhow!("provider exceeded the configured per-round tool-call limit"));
                                return;
                            }
                            if let Err(error) = pending_calls
                                .entry(delta.index)
                                .or_insert_with(PendingStreamToolCall::default)
                                .append(delta)
                            {
                                yield Err(error);
                                return;
                            }
                        }
                        Some(Ok(ModelStreamEvent::Completed { finish_reason: reason, usage })) => {
                            finish_reason = reason;
                            step_usage = usage;
                            received_terminal = true;
                            break;
                        }
                        Some(Err(error)) => {
                            yield Err(error.context("provider streaming tool-use step failed"));
                            return;
                        }
                        None => break,
                    }
                }

                if !received_terminal {
                    yield Err(anyhow!("provider tool-use stream ended without terminal completion"));
                    return;
                }

                if let Some(usage) = step_usage {
                    has_usage = true;
                    total_usage.input_tokens =
                        total_usage.input_tokens.saturating_add(usage.input_tokens);
                    total_usage.output_tokens =
                        total_usage.output_tokens.saturating_add(usage.output_tokens);
                }

                let tool_calls = match finish_stream_tool_calls(pending_calls) {
                    Ok(calls) => calls,
                    Err(error) => {
                        yield Err(error);
                        return;
                    }
                };

                if tool_calls.is_empty() {
                    if step_text.trim().is_empty() {
                        yield Err(anyhow!("agent returned an empty final streamed response"));
                        return;
                    }
                    let execution = AgentRunResult {
                        agent_id: request_for_stream.agent_id.clone(),
                        provider: route.provider.clone(),
                        model: route.model.clone(),
                        output: complete_output,
                        finish_reason,
                        usage: has_usage.then_some(total_usage),
                        duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
                    };
                    yield Ok(AgentToolUseStreamEvent::Completed(Box::new(
                        AgentToolUseResponse {
                            execution,
                            tool_rounds,
                            tool_calls_requested,
                            tool_calls_executed,
                        },
                    )));
                    return;
                }

                if tool_rounds >= service.config.max_tool_rounds {
                    yield Err(anyhow!("agent exceeded the configured maximum tool-use rounds"));
                    return;
                }
                let requested_this_round = match u32::try_from(tool_calls.len()) {
                    Ok(count) => count,
                    Err(_) => {
                        yield Err(anyhow!("provider returned too many tool calls"));
                        return;
                    }
                };
                if requested_this_round > service.config.max_tool_calls_per_round
                    || tool_calls_requested.saturating_add(requested_this_round)
                        > service.config.max_tool_calls
                {
                    yield Err(anyhow!("agent exceeded the configured maximum tool-call count"));
                    return;
                }

                // Validate the entire completed batch before executing its first call.
                for call in &tool_calls {
                    if ToolCallId::new(call.id.clone()).is_err() {
                        yield Err(anyhow!("provider returned an invalid streamed tool-call ID"));
                        return;
                    }
                    if !seen_call_ids.insert(call.id.clone()) {
                        yield Err(anyhow!("provider returned a duplicate streamed tool-call ID"));
                        return;
                    }
                    if !aliases_for_stream.contains_key(&call.name) {
                        yield Err(anyhow!("model requested a tool that was not advertised to this agent"));
                        return;
                    }
                    if !call.arguments.is_object() {
                        yield Err(anyhow!("model streamed non-object tool arguments"));
                        return;
                    }
                }

                let mut results = Vec::with_capacity(tool_calls.len());
                for (call_index, call) in tool_calls.iter().enumerate() {
                    let Some(definition) = aliases_for_stream.get(&call.name) else {
                        yield Err(anyhow!("model requested an unavailable tool"));
                        return;
                    };
                    let ordinal = tool_calls_requested.saturating_add(call_index as u32 + 1);
                    let call_id = match ToolCallId::new(format!(
                        "{}-tool-{ordinal}",
                        request_for_stream.execution_scope
                    )) {
                        Ok(call_id) => call_id,
                        Err(error) => {
                            yield Err(error.context("could not construct stable streamed tool-call ID"));
                            return;
                        }
                    };
                    let context = ToolExecutionContext {
                        call_id,
                        agent_id: request_for_stream.agent_id.clone(),
                        session_id: request_for_stream.session_id.clone(),
                    };
                    yield Ok(AgentToolUseStreamEvent::ToolExecutionStarted {
                        tool_id: definition.id.clone(),
                        tool_name: definition.name.clone(),
                    });

                    let execution = tokio::time::timeout_at(
                        deadline,
                        service.tools.execute(ToolExecutionRequest {
                            tool_id: definition.id.clone(),
                            context,
                            input: call.arguments.clone(),
                        }),
                    )
                    .await;
                    let execution = match execution {
                        Ok(result) => result,
                        Err(_) => {
                            yield Err(anyhow!("agent exceeded its total streaming tool-use timeout during native tool execution"));
                            return;
                        }
                    };

                    let content = match execution {
                        Ok(result) => {
                            tool_calls_executed = tool_calls_executed.saturating_add(1);
                            yield Ok(AgentToolUseStreamEvent::ToolExecutionCompleted {
                                tool_id: definition.id.clone(),
                                tool_name: definition.name.clone(),
                                duration_ms: result.duration_ms,
                            });
                            match serde_json::to_string(&result.output) {
                                Ok(content) => content,
                                Err(error) => {
                                    yield Err(error.into());
                                    return;
                                }
                            }
                        }
                        Err(error) => {
                            yield Ok(AgentToolUseStreamEvent::ToolExecutionFailed {
                                tool_id: definition.id.clone(),
                                tool_name: definition.name.clone(),
                                code: error.code(),
                                execution_started: error.execution_started(),
                            });
                            if error.execution_started()
                                || matches!(
                                    error.code(),
                                    ToolErrorCode::PolicyUnavailable
                                        | ToolErrorCode::AuditUnavailable
                                        | ToolErrorCode::DeadlineExceeded
                                )
                            {
                                yield Err(anyhow!(
                                    "streamed tool orchestration stopped safely ({:?}, execution_started={})",
                                    error.code(),
                                    error.execution_started()
                                ));
                                return;
                            }
                            match serde_json::to_string(&json!({
                                "error": {
                                    "code": error.code(),
                                    "execution_started": false
                                }
                            })) {
                                Ok(content) => content,
                                Err(encode_error) => {
                                    yield Err(encode_error.into());
                                    return;
                                }
                            }
                        }
                    };

                    results.push(ModelToolResult {
                        tool_call_id: call.id.clone(),
                        name: call.name.clone(),
                        content,
                    });
                }

                exchanges.push(ModelToolExchange {
                    assistant_content: step_text,
                    tool_calls,
                    results,
                });
                tool_rounds = tool_rounds.saturating_add(1);
                tool_calls_requested =
                    tool_calls_requested.saturating_add(requested_this_round);
            }
        };
        Ok(Box::pin(stream))
    }

    async fn run_inner(
        &self,
        request: AgentToolUseRequest,
        history_request: AgentRunHistoryRequest,
    ) -> Result<AgentToolUseResponse> {
        let started = Instant::now();

        // This is a discovery filter, not an execution grant. ToolEngine checks
        // authorization again for each actual invocation.
        let definitions = self
            .tools
            .available_read_only_definitions(&request.agent_id, request.session_id.clone())
            .await
            .into_iter()
            .take(MAX_EXPOSED_TOOLS)
            .collect::<Vec<_>>();

        // Provider-facing aliases avoid leaking provider-specific function-name
        // restrictions into the provider-neutral ToolId contract.
        let mut alias_to_tool = BTreeMap::new();
        let mut model_tools = Vec::with_capacity(definitions.len());
        for (index, definition) in definitions.iter().enumerate() {
            let alias = format!("astra_tool_{index}");
            alias_to_tool.insert(alias.clone(), definition.id.clone());
            model_tools.push(ModelToolDefinition {
                name: alias,
                description: format!("{}: {}", definition.name, definition.description),
                parameters: definition.input_schema.clone(),
            });
        }

        let mut exchanges = Vec::new();
        let mut seen_call_ids = HashSet::new();
        let mut tool_rounds = 0_u32;
        let mut tool_calls_requested = 0_u32;
        let mut tool_calls_executed = 0_u32;
        let mut total_usage = TokenUsage::default();
        let mut has_usage = false;

        let mut execution = loop {
            let step = self
                .engine
                .run_tool_model_step(
                    history_request.clone(),
                    model_tools.clone(),
                    exchanges.clone(),
                )
                .await
                .context("agent model generation failed during tool orchestration")?;

            if let Some(usage) = step.execution.usage {
                has_usage = true;
                total_usage.input_tokens =
                    total_usage.input_tokens.saturating_add(usage.input_tokens);
                total_usage.output_tokens = total_usage
                    .output_tokens
                    .saturating_add(usage.output_tokens);
            }

            if step.tool_calls.is_empty() {
                if step.execution.output.trim().is_empty() {
                    bail!("agent returned an empty final response after tool orchestration");
                }
                break step.execution;
            }

            if tool_rounds >= self.config.max_tool_rounds {
                bail!("agent exceeded the configured maximum tool-use rounds");
            }
            let requested_this_round = u32::try_from(step.tool_calls.len())
                .context("model returned too many tool calls")?;
            if requested_this_round > self.config.max_tool_calls_per_round
                || tool_calls_requested.saturating_add(requested_this_round)
                    > self.config.max_tool_calls
            {
                bail!("agent exceeded the configured maximum tool-call count");
            }

            // Validate the complete batch before dispatching the first call so a
            // malformed or duplicated ID cannot partially execute a model batch.
            for call in &step.tool_calls {
                ToolCallId::new(call.id.clone())
                    .context("model returned an invalid tool-call identifier")?;
                if !seen_call_ids.insert(call.id.clone()) {
                    bail!("model returned a duplicate tool-call identifier");
                }
                if !alias_to_tool.contains_key(&call.name) {
                    bail!("model requested a tool that was not advertised to this agent");
                }
                if !call.arguments.is_object() {
                    bail!("model tool-call arguments must be a JSON object");
                }
            }

            let mut results = Vec::with_capacity(step.tool_calls.len());
            for (call_index, call) in step.tool_calls.iter().enumerate() {
                let tool_id = alias_to_tool
                    .get(&call.name)
                    .cloned()
                    .ok_or_else(|| anyhow!("model requested an unavailable tool"))?;
                let ordinal = tool_calls_requested.saturating_add(call_index as u32 + 1);
                let call_id =
                    ToolCallId::new(format!("{}-tool-{ordinal}", request.execution_scope))
                        .context("could not construct a stable scoped tool-call identifier")?;
                let context = ToolExecutionContext {
                    call_id: call_id.clone(),
                    agent_id: request.agent_id.clone(),
                    session_id: request.session_id.clone(),
                };

                let result = self
                    .tools
                    .execute(ToolExecutionRequest {
                        tool_id: tool_id.clone(),
                        context,
                        input: call.arguments.clone(),
                    })
                    .await;

                let content = match result {
                    Ok(result) => {
                        tool_calls_executed = tool_calls_executed.saturating_add(1);
                        serde_json::to_string(&result.output)
                            .context("tool output could not be encoded for the model")?
                    }
                    Err(error) => {
                        // Do not continue after a started operation with an uncertain
                        // outcome, or when policy/audit infrastructure is unavailable.
                        if error.execution_started()
                            || matches!(
                                error.code(),
                                ToolErrorCode::PolicyUnavailable
                                    | ToolErrorCode::AuditUnavailable
                                    | ToolErrorCode::DeadlineExceeded
                            )
                        {
                            bail!(
                                "tool orchestration stopped safely ({:?}, execution_started={})",
                                error.code(),
                                error.execution_started()
                            );
                        }

                        serde_json::to_string(&json!({
                            "error": {
                                "code": error.code(),
                                "execution_started": false
                            }
                        }))
                        .context("safe tool error could not be encoded for the model")?
                    }
                };

                results.push(ModelToolResult {
                    tool_call_id: call.id.clone(),
                    name: call.name.clone(),
                    content,
                });
            }

            exchanges.push(ModelToolExchange {
                assistant_content: step.execution.output,
                tool_calls: step.tool_calls.clone(),
                results,
            });
            tool_rounds = tool_rounds.saturating_add(1);
            tool_calls_requested = tool_calls_requested.saturating_add(requested_this_round);
        };
        execution.duration_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
        execution.usage = has_usage.then_some(total_usage);

        Ok(AgentToolUseResponse {
            execution,
            tool_rounds,
            tool_calls_requested,
            tool_calls_executed,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AgentProfile, FinishReason, GenerationConfig, InMemoryToolAuditSink, ModelProvider,
        ModelEventStream, ModelRequest, ModelResponse, ModelRoute, ModelStreamEvent,
        ModelToolCall, ModelToolCallDelta, ToolAllowlistPolicy, ToolAuditSink,
        ToolDefinition, ToolEngine, ToolExecutionClass, ToolHandler, ToolId, ToolPolicy,
        ToolRegistry,
    };
    use anyhow::Result;
    use async_trait::async_trait;
    use serde_json::{json, Value};
    use std::collections::VecDeque;
    use tokio::sync::Mutex;

    struct ScriptedProvider {
        responses: Mutex<VecDeque<ModelResponse>>,
        requests: Mutex<Vec<ModelRequest>>,
    }

    #[async_trait]
    impl ModelProvider for ScriptedProvider {
        fn provider_id(&self) -> &str {
            "tool-loop-mock"
        }

        async fn generate(&self, request: ModelRequest) -> Result<ModelResponse> {
            self.requests.lock().await.push(request);
            self.responses
                .lock()
                .await
                .pop_front()
                .ok_or_else(|| anyhow!("no scripted model response remains"))
        }
    }

    struct ScriptedStreamingProvider {
        steps: Mutex<VecDeque<Vec<ModelStreamEvent>>>,
        requests: Mutex<Vec<ModelRequest>>,
    }

    #[async_trait]
    impl ModelProvider for ScriptedStreamingProvider {
        fn provider_id(&self) -> &str {
            "streaming-tool-loop-mock"
        }

        async fn generate(&self, _request: ModelRequest) -> Result<ModelResponse> {
            bail!("streaming tool-use tests must call stream")
        }

        async fn stream(&self, request: ModelRequest) -> Result<ModelEventStream> {
            self.requests.lock().await.push(request);
            let events = self
                .steps
                .lock()
                .await
                .pop_front()
                .ok_or_else(|| anyhow!("no scripted streaming step remains"))?;
            Ok(Box::pin(futures_util::stream::iter(
                events.into_iter().map(Ok),
            )))
        }
    }

    struct MockTool {
        definition: ToolDefinition,
        calls: Arc<tokio::sync::Mutex<Vec<Value>>>,
    }

    #[async_trait]
    impl ToolHandler for MockTool {
        fn definition(&self) -> &ToolDefinition {
            &self.definition
        }

        async fn execute(&self, _context: ToolExecutionContext, input: Value) -> Result<Value> {
            self.calls.lock().await.push(input);
            Ok(json!({"matches": ["Astra Core"]}))
        }
    }

    fn profile() -> AgentProfile {
        AgentProfile {
            id: "assistant".into(),
            name: "Assistant".into(),
            description: "Tool-use test agent".into(),
            system_prompt: "Use only the tools offered to you.".into(),
            model: ModelRoute {
                provider: "tool-loop-mock".into(),
                model: "mock-model".into(),
            },
            generation: GenerationConfig {
                temperature: Some(0.0),
                max_output_tokens: 128,
            },
            timeout_seconds: 5,
        }
    }

    fn definition(id: &str, class: ToolExecutionClass) -> ToolDefinition {
        ToolDefinition {
            id: ToolId::new(id).expect("valid tool ID"),
            name: "Knowledge lookup".into(),
            description: "Find a read-only knowledge entry.".into(),
            input_schema: json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": { "query": { "type": "string", "minLength": 1 } },
                "required": ["query"],
                "additionalProperties": false
            }),
            execution_class: class,
            timeout_ms: 1_000,
            max_input_bytes: 1_024,
            max_output_bytes: 1_024,
            max_concurrent_calls: 1,
        }
    }

    fn tool_handler(
        id: &str,
        class: ToolExecutionClass,
        calls: Arc<tokio::sync::Mutex<Vec<Value>>>,
    ) -> Arc<dyn ToolHandler> {
        Arc::new(MockTool {
            definition: definition(id, class),
            calls,
        })
    }

    fn tool_call(id: &str, name: &str) -> ModelToolCall {
        ModelToolCall {
            id: id.into(),
            name: name.into(),
            arguments: json!({"query": "Astra"}),
        }
    }

    fn tool_response(calls: Vec<ModelToolCall>) -> ModelResponse {
        ModelResponse {
            content: String::new(),
            finish_reason: FinishReason::Other,
            usage: Some(TokenUsage {
                input_tokens: 10,
                output_tokens: 3,
            }),
            tool_calls: calls,
        }
    }

    fn final_response(content: &str) -> ModelResponse {
        ModelResponse {
            content: content.into(),
            finish_reason: FinishReason::Stop,
            usage: Some(TokenUsage {
                input_tokens: 14,
                output_tokens: 5,
            }),
            tool_calls: Vec::new(),
        }
    }

    async fn setup(
        responses: Vec<ModelResponse>,
        allowed: bool,
        class: ToolExecutionClass,
    ) -> (
        AgentToolUseService,
        Arc<ScriptedProvider>,
        Arc<tokio::sync::Mutex<Vec<Value>>>,
    ) {
        let provider = Arc::new(ScriptedProvider {
            responses: Mutex::new(responses.into()),
            requests: Mutex::new(Vec::new()),
        });
        let engine = Arc::new(AgentEngine::new());
        engine
            .register_provider(provider.clone())
            .await
            .expect("register mock provider");
        engine
            .register_agent(profile())
            .await
            .expect("register agent");

        let calls = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let registry = ToolRegistry::new();
        registry
            .register(tool_handler("knowledge.lookup", class, calls.clone()))
            .await
            .expect("register mock tool");

        let policy: Arc<dyn ToolPolicy> = if allowed {
            Arc::new(ToolAllowlistPolicy::new([(
                "assistant".into(),
                ToolId::new("knowledge.lookup").expect("tool ID"),
            )]))
        } else {
            Arc::new(crate::DefaultDenyToolPolicy)
        };
        let audit: Arc<dyn ToolAuditSink> = Arc::new(InMemoryToolAuditSink::new());
        let tool_engine = Arc::new(ToolEngine::new(registry, policy, audit));
        (
            AgentToolUseService::new(engine, tool_engine),
            provider,
            calls,
        )
    }

    async fn setup_streaming(
        steps: Vec<Vec<ModelStreamEvent>>,
        allowed: bool,
        class: ToolExecutionClass,
    ) -> (
        AgentToolUseService,
        Arc<ScriptedStreamingProvider>,
        Arc<tokio::sync::Mutex<Vec<Value>>>,
    ) {
        let provider = Arc::new(ScriptedStreamingProvider {
            steps: Mutex::new(steps.into()),
            requests: Mutex::new(Vec::new()),
        });
        let engine = Arc::new(AgentEngine::new());
        let mut streaming_profile = profile();
        streaming_profile.model.provider = "streaming-tool-loop-mock".into();
        engine
            .register_provider(provider.clone())
            .await
            .expect("register streaming mock provider");
        engine
            .register_agent(streaming_profile)
            .await
            .expect("register streaming agent");

        let calls = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let registry = ToolRegistry::new();
        registry
            .register(tool_handler("knowledge.lookup", class, calls.clone()))
            .await
            .expect("register streaming mock tool");

        let policy: Arc<dyn ToolPolicy> = if allowed {
            Arc::new(ToolAllowlistPolicy::new([(
                "assistant".into(),
                ToolId::new("knowledge.lookup").expect("tool ID"),
            )]))
        } else {
            Arc::new(crate::DefaultDenyToolPolicy)
        };
        let audit: Arc<dyn ToolAuditSink> = Arc::new(InMemoryToolAuditSink::new());
        let tool_engine = Arc::new(ToolEngine::new(registry, policy, audit));
        (
            AgentToolUseService::new(engine, tool_engine),
            provider,
            calls,
        )
    }

    fn streamed_call_start(index: u32, id: &str, name: &str, arguments: &str) -> ModelStreamEvent {
        ModelStreamEvent::ToolCallDelta(ModelToolCallDelta {
            index,
            id: Some(id.into()),
            name: Some(name.into()),
            arguments_delta: arguments.into(),
        })
    }

    fn streamed_call_arguments(index: u32, arguments: &str) -> ModelStreamEvent {
        ModelStreamEvent::ToolCallDelta(ModelToolCallDelta {
            index,
            id: None,
            name: None,
            arguments_delta: arguments.into(),
        })
    }

    fn stream_completed(finish_reason: FinishReason) -> ModelStreamEvent {
        ModelStreamEvent::Completed {
            finish_reason,
            usage: Some(TokenUsage {
                input_tokens: 10,
                output_tokens: 3,
            }),
        }
    }

    fn request() -> AgentToolUseRequest {
        AgentToolUseRequest {
            agent_id: "assistant".into(),
            execution_scope: "test-turn-1".into(),
            history: Vec::new(),
            input: "Find Astra".into(),
            session_id: None,
        }
    }

    #[tokio::test]
    async fn executes_read_only_tool_and_returns_final_model_response() {
        let (service, provider, calls) = setup(
            vec![
                tool_response(vec![tool_call("call-1", "astra_tool_0")]),
                final_response("Astra Core is the platform."),
            ],
            true,
            ToolExecutionClass::ReadOnly,
        )
        .await;

        let result = service.run(request()).await.expect("tool-use run");
        assert_eq!(result.execution.output, "Astra Core is the platform.");
        assert_eq!(result.tool_rounds, 1);
        assert_eq!(result.tool_calls_requested, 1);
        assert_eq!(result.tool_calls_executed, 1);
        assert_eq!(calls.lock().await.len(), 1);

        let requests = provider.requests.lock().await;
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].tools.len(), 1);
        assert_eq!(requests[0].tools[0].name, "astra_tool_0");
        assert_eq!(requests[1].tool_exchanges.len(), 1);
        assert_eq!(requests[1].tool_exchanges[0].results.len(), 1);
        let tool_output: Value =
            serde_json::from_str(&requests[1].tool_exchanges[0].results[0].content).unwrap();
        assert_eq!(tool_output["matches"][0], "Astra Core");
    }

    #[tokio::test]
    async fn streamed_tool_calls_are_assembled_and_returned_to_the_next_model_step() {
        let (service, provider, calls) = setup_streaming(
            vec![
                vec![
                    streamed_call_start(0, "provider-call-1", "astra_tool_0", "{\"query\":"),
                    streamed_call_arguments(0, "\"Astra\"}"),
                    stream_completed(FinishReason::ToolCalls),
                ],
                vec![
                    ModelStreamEvent::TextDelta("Found Astra Core.".into()),
                    stream_completed(FinishReason::Stop),
                ],
            ],
            true,
            ToolExecutionClass::ReadOnly,
        )
        .await;

        let mut stream = service.run_stream(request()).await.unwrap();
        let mut started = 0;
        let mut completed_tools = 0;
        let mut final_output = None;
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                AgentToolUseStreamEvent::ToolExecutionStarted { tool_name, .. } => {
                    assert_eq!(tool_name, "Knowledge lookup");
                    started += 1;
                }
                AgentToolUseStreamEvent::ToolExecutionCompleted { .. } => {
                    completed_tools += 1;
                }
                AgentToolUseStreamEvent::Completed(response) => {
                    final_output = Some(response);
                }
                AgentToolUseStreamEvent::TextDelta(_) => {}
                AgentToolUseStreamEvent::ToolExecutionFailed { code, .. } => {
                    panic!("unexpected tool failure: {code:?}");
                }
            }
        }

        let response = final_output.expect("final model completion");
        assert_eq!(response.execution.output, "Found Astra Core.");
        assert_eq!(response.execution.finish_reason, FinishReason::Stop);
        assert_eq!(response.tool_rounds, 1);
        assert_eq!(response.tool_calls_requested, 1);
        assert_eq!(response.tool_calls_executed, 1);
        assert_eq!(started, 1);
        assert_eq!(completed_tools, 1);
        assert_eq!(calls.lock().await.as_slice(), &[json!({"query": "Astra"})]);

        let requests = provider.requests.lock().await;
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].tools.len(), 1);
        assert_eq!(requests[0].tools[0].name, "astra_tool_0");
        assert_eq!(requests[1].tool_exchanges.len(), 1);
        assert_eq!(
            requests[1].tool_exchanges[0].tool_calls[0].arguments,
            json!({"query": "Astra"})
        );
        let tool_result: Value =
            serde_json::from_str(&requests[1].tool_exchanges[0].results[0].content).unwrap();
        assert_eq!(tool_result["matches"][0], "Astra Core");
    }

    #[tokio::test]
    async fn streamed_tool_call_without_terminal_completion_is_never_dispatched() {
        let (service, _provider, calls) = setup_streaming(
            vec![vec![
                streamed_call_start(0, "provider-call-incomplete", "astra_tool_0", "{\"query\":"),
                streamed_call_arguments(0, "\"Astra\"}"),
                // EOF without Completed: the provider did not confirm a complete batch.
            ]],
            true,
            ToolExecutionClass::ReadOnly,
        )
        .await;

        let mut stream = service.run_stream(request()).await.unwrap();
        let first = stream.next().await.expect("stream failure event");
        assert!(first.is_err());
        assert!(calls.lock().await.is_empty());
    }

    #[tokio::test]
    async fn cancelled_streamed_turn_with_a_completed_tool_call_cannot_be_replayed() {
        let (service, provider, calls) = setup_streaming(
            vec![
                vec![
                    streamed_call_start(0, "provider-call-cancel", "astra_tool_0", "{\"query\":"),
                    streamed_call_arguments(0, "\"Astra\"}"),
                    stream_completed(FinishReason::ToolCalls),
                ],
                vec![
                    ModelStreamEvent::TextDelta("This response must not be reached.".into()),
                    stream_completed(FinishReason::Stop),
                ],
            ],
            true,
            ToolExecutionClass::ReadOnly,
        )
        .await;

        let mut stream = service.run_stream(request()).await.unwrap();
        assert!(matches!(
            stream.next().await.unwrap().unwrap(),
            AgentToolUseStreamEvent::ToolExecutionStarted { .. }
        ));
        assert!(matches!(
            stream.next().await.unwrap().unwrap(),
            AgentToolUseStreamEvent::ToolExecutionCompleted { .. }
        ));
        drop(stream);

        assert_eq!(calls.lock().await.len(), 1);
        let replay = service.run_stream(request()).await;
        assert!(replay
            .err()
            .unwrap()
            .to_string()
            .contains("cannot be replayed"));
        assert_eq!(calls.lock().await.len(), 1);
        assert_eq!(provider.requests.lock().await.len(), 1);
    }

    #[tokio::test]
    async fn default_deny_hides_tool_definitions_from_model() {
        let (service, provider, calls) = setup(
            vec![final_response("No tools are available.")],
            false,
            ToolExecutionClass::ReadOnly,
        )
        .await;

        let result = service.run(request()).await.expect("plain model response");
        assert_eq!(result.execution.output, "No tools are available.");
        assert_eq!(provider.requests.lock().await[0].tools.len(), 0);
        assert!(calls.lock().await.is_empty());
    }

    #[tokio::test]
    async fn side_effecting_tools_are_not_exposed_to_agent_loop() {
        let (service, provider, calls) = setup(
            vec![final_response("I cannot perform that action here.")],
            true,
            ToolExecutionClass::SideEffecting,
        )
        .await;

        let result = service.run(request()).await.expect("plain model response");
        assert_eq!(
            result.execution.output,
            "I cannot perform that action here."
        );
        assert_eq!(provider.requests.lock().await[0].tools.len(), 0);
        assert!(calls.lock().await.is_empty());
    }

    #[tokio::test]
    async fn rejects_duplicate_call_ids_before_dispatching_batch() {
        let (service, _provider, calls) = setup(
            vec![tool_response(vec![
                tool_call("call-duplicate", "astra_tool_0"),
                tool_call("call-duplicate", "astra_tool_0"),
            ])],
            true,
            ToolExecutionClass::ReadOnly,
        )
        .await;
        let config = AgentToolUseConfig {
            max_tool_rounds: 2,
            max_tool_calls: 4,
            max_tool_calls_per_round: 4,
        };
        let service =
            AgentToolUseService::with_config(service.engine.clone(), service.tools.clone(), config)
                .expect("valid config");
        assert!(service.run(request()).await.is_err());
        assert!(calls.lock().await.is_empty());
    }

    #[tokio::test]
    async fn enforces_total_tool_call_limit_before_dispatch() {
        let (service, _provider, calls) = setup(
            vec![tool_response(vec![
                tool_call("call-1", "astra_tool_0"),
                tool_call("call-2", "astra_tool_0"),
            ])],
            true,
            ToolExecutionClass::ReadOnly,
        )
        .await;
        let config = AgentToolUseConfig {
            max_tool_rounds: 2,
            max_tool_calls: 1,
            max_tool_calls_per_round: 1,
        };
        let service =
            AgentToolUseService::with_config(service.engine.clone(), service.tools.clone(), config)
                .expect("valid config");
        assert!(service.run(request()).await.is_err());
        assert!(calls.lock().await.is_empty());
    }
}
