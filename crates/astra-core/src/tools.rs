//! Provider-neutral tool contracts and process-local registration.
//!
//! This module deliberately does not execute registered handlers yet. Dispatch,
//! policy evaluation, execution deadlines, and auditing are introduced by the
//! next Tool Engine slice.

use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use boon::{Compiler, Draft, SchemaIndex, Schemas, SchemeUrlLoader};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    fmt,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex, RwLock, Semaphore};

use crate::{
    AgentId, ConversationTurnLease, FinishReason, ModelToolCall, ModelToolResult, SessionId,
    TokenUsage, TurnId,
};

const MAX_TOOL_IDENTIFIER_BYTES: usize = 128;
const MAX_TOOL_TIMEOUT_MS: u64 = 300_000;
const MAX_TOOL_INPUT_BYTES: usize = 1_048_576;
const MAX_TOOL_OUTPUT_BYTES: usize = 4_194_304;
const MAX_TOOL_CONCURRENT_CALLS: usize = 128;
const AUDIT_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const TOOL_SCHEMA_RESOURCE: &str = "https://astra.invalid/tool-input-schema.json";

/// Stable identifier for a registered native tool.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ToolId(String);

impl ToolId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_tool_identifier(&value, "tool_id")?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ToolId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Stable identifier for one logical tool invocation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ToolCallId(String);

impl ToolCallId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_tool_identifier(&value, "tool_call_id")?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ToolCallId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

fn validate_tool_identifier(value: &str, field: &str) -> Result<()> {
    if value.is_empty() {
        bail!("{field} must not be empty");
    }
    if value.len() > MAX_TOOL_IDENTIFIER_BYTES {
        bail!("{field} must not exceed {MAX_TOOL_IDENTIFIER_BYTES} bytes");
    }
    if !value.is_ascii()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.:".contains(&byte))
    {
        bail!("{field} contains unsupported characters");
    }

    Ok(())
}

/// Broad execution classification used by future authorization policies.
///
/// This is descriptive metadata, not a security boundary or proof of safety.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolExecutionClass {
    ReadOnly,
    SideEffecting,
}

/// Immutable metadata and JSON Schema contract for one native tool.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolDefinition {
    pub id: ToolId,
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    pub execution_class: ToolExecutionClass,
    pub timeout_ms: u64,
    pub max_input_bytes: usize,
    pub max_output_bytes: usize,
    pub max_concurrent_calls: usize,
}

impl ToolDefinition {
    /// Validate metadata and compile the input schema without permitting external
    /// file or network schema references.
    pub fn validate(&self) -> Result<()> {
        self.validate_metadata()?;
        self.compile_input_schema().map(|_| ())
    }

    fn validate_metadata(&self) -> Result<()> {
        validate_tool_identifier(self.id.as_str(), "tool_id")?;

        if self.name.trim().is_empty() {
            bail!("tool.name must not be empty");
        }
        if self.name.chars().any(char::is_control) {
            bail!("tool.name must not contain control characters");
        }
        if self.description.trim().is_empty() {
            bail!("tool.description must not be empty");
        }
        if self.timeout_ms == 0 || self.timeout_ms > MAX_TOOL_TIMEOUT_MS {
            bail!("tool.timeout_ms must be between 1 and {MAX_TOOL_TIMEOUT_MS}");
        }
        if self.max_input_bytes == 0 || self.max_input_bytes > MAX_TOOL_INPUT_BYTES {
            bail!("tool.max_input_bytes must be between 1 and {MAX_TOOL_INPUT_BYTES}");
        }
        if self.max_output_bytes == 0 || self.max_output_bytes > MAX_TOOL_OUTPUT_BYTES {
            bail!("tool.max_output_bytes must be between 1 and {MAX_TOOL_OUTPUT_BYTES}");
        }
        if self.max_concurrent_calls == 0 || self.max_concurrent_calls > MAX_TOOL_CONCURRENT_CALLS {
            bail!("tool.max_concurrent_calls must be between 1 and {MAX_TOOL_CONCURRENT_CALLS}");
        }
        if self.input_schema.get("type").and_then(Value::as_str) != Some("object") {
            bail!("tool.input_schema root type must be object");
        }

        Ok(())
    }

    fn compile_input_schema(&self) -> Result<CompiledInputSchema> {
        let mut compiler = Compiler::new();
        compiler.set_default_draft(Draft::V2020_12);

        // Do not allow JSON Schema references to read local files or fetch remote
        // resources. In-document references such as #/$defs/... remain supported.
        compiler.use_loader(Box::new(SchemeUrlLoader::new()));
        compiler
            .add_resource(TOOL_SCHEMA_RESOURCE, self.input_schema.clone())
            .map_err(|_| anyhow!("tool input schema could not be registered"))?;

        let mut schemas = Schemas::new();
        let schema_index = compiler
            .compile(TOOL_SCHEMA_RESOURCE, &mut schemas)
            .map_err(|_| anyhow!("tool input schema is invalid"))?;

        if !schemas.contains(schema_index) {
            bail!("tool input schema compilation returned an invalid handle");
        }

        Ok(CompiledInputSchema {
            schemas,
            schema_index,
        })
    }
}

struct CompiledInputSchema {
    schemas: Schemas,
    schema_index: SchemaIndex,
}

impl CompiledInputSchema {
    fn validate(&self, input: &Value) -> Result<()> {
        self.schemas
            .validate(input, self.schema_index)
            .map_err(|_| anyhow!("tool input does not match the declared JSON Schema"))
    }
}

/// Context passed to a handler when the governed dispatcher is introduced.
#[derive(Debug, Clone)]
pub struct ToolExecutionContext {
    pub call_id: ToolCallId,
    pub agent_id: AgentId,
    pub session_id: Option<SessionId>,
    /// Durable conversation identity, present only for conversation-owned calls.
    pub turn_id: Option<TurnId>,
    /// Current conversation worker fence. Must be paired with turn_id.
    pub fencing_token: Option<u64>,
}

impl ToolExecutionContext {
    fn validate(&self) -> Result<()> {
        ToolCallId::new(self.call_id.as_str())?;
        validate_tool_identifier(&self.agent_id, "agent_id")?;
        if let Some(session_id) = &self.session_id {
            SessionId::new(session_id.as_str())?;
        }
        match (&self.turn_id, self.fencing_token) {
            (None, None) => Ok(()),
            (Some(turn_id), Some(token)) => {
                TurnId::new(turn_id.as_str())?;
                let expected_prefix = format!("{}-tool-", turn_id.as_str());
                if !self.call_id.as_str().starts_with(&expected_prefix) {
                    bail!("tool call ID is not bound to the supplied conversation turn");
                }
                if token == 0 || token > i64::MAX as u64 {
                    bail!("conversation worker fencing token is invalid");
                }
                Ok(())
            }
            _ => bail!("conversation turn ID and worker fencing token must be provided together"),
        }
    }
}

/// Implemented by trusted Astra-native tool handlers.
///
/// The handler contract is defined here so tool implementations can be built
/// independently of a provider protocol. Only the future ToolEngine dispatcher
/// should invoke handlers after policy authorization.
#[async_trait]
pub trait ToolHandler: Send + Sync {
    fn definition(&self) -> &ToolDefinition;

    /// Produce a redacted, human-readable summary for an approval screen.
    ///
    /// Only trusted native handler code supplies this summary; it must not
    /// serialize secrets or accept a model-authored summary. Side-effecting
    /// handlers should override this method. The default fails closed.
    fn approval_summary(&self, _input: &Value) -> Result<String> {
        bail!("tool does not provide a safe human approval summary")
    }

    async fn execute(&self, context: ToolExecutionContext, input: Value) -> Result<Value>;
}

#[derive(Clone)]
struct RegisteredTool {
    definition: Arc<ToolDefinition>,
    input_schema: Arc<CompiledInputSchema>,
    handler: Arc<dyn ToolHandler>,
    semaphore: Arc<Semaphore>,
}

/// In-memory registry for immutable native tool registrations.
///
/// This registry provides discovery and input validation only. It does not
/// expose registered handlers for direct invocation and therefore cannot be
/// used as an authorization bypass.
#[derive(Clone, Default)]
pub struct ToolRegistry {
    tools: Arc<RwLock<BTreeMap<ToolId, RegisteredTool>>>,
}

impl ToolRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a validated definition and its handler as one immutable unit.
    pub async fn register(&self, handler: Arc<dyn ToolHandler>) -> Result<()> {
        let definition = handler.definition().clone();
        definition.validate_metadata()?;
        let input_schema = Arc::new(definition.compile_input_schema()?);
        let tool_id = definition.id.clone();

        let mut tools = self.tools.write().await;
        if tools.contains_key(&tool_id) {
            bail!("tool '{tool_id}' is already registered");
        }

        let semaphore = Arc::new(Semaphore::new(definition.max_concurrent_calls));
        tools.insert(
            tool_id,
            RegisteredTool {
                definition: Arc::new(definition),
                input_schema,
                handler,
                semaphore,
            },
        );

        Ok(())
    }

    /// Retrieve a definition without exposing or invoking its handler.
    pub async fn get_definition(&self, tool_id: &ToolId) -> Option<ToolDefinition> {
        self.tools
            .read()
            .await
            .get(tool_id)
            .map(|tool| tool.definition.as_ref().clone())
    }

    /// Return registered definitions in stable ToolId order.
    pub async fn list_definitions(&self) -> Vec<ToolDefinition> {
        self.tools
            .read()
            .await
            .values()
            .map(|tool| tool.definition.as_ref().clone())
            .collect()
    }

    /// Validate an input payload using the schema compiled at registration.
    pub async fn validate_input(&self, tool_id: &ToolId, input: &Value) -> Result<()> {
        let tool = self
            .resolve(tool_id)
            .await
            .ok_or_else(|| anyhow!("tool '{tool_id}' is not registered"))?;
        validate_registered_input(&tool, input)
    }

    async fn resolve(&self, tool_id: &ToolId) -> Option<RegisteredTool> {
        self.tools.read().await.get(tool_id).cloned()
    }

    pub async fn len(&self) -> usize {
        self.tools.read().await.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.tools.read().await.is_empty()
    }
}

fn validate_registered_input(tool: &RegisteredTool, input: &Value) -> Result<()> {
    if !input.is_object() {
        bail!("tool input must be a JSON object");
    }

    let input_bytes = serde_json::to_vec(input)
        .context("tool input could not be serialized for size validation")?;
    if input_bytes.len() > tool.definition.max_input_bytes {
        bail!("tool input exceeds the configured size limit");
    }

    tool.input_schema.validate(input)
}

/// Explicit result of evaluating a tool invocation's authorization policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolPolicyDecision {
    Allow,
    Deny,
    RequireApproval,
}

/// Minimum context provided to an authorization policy. Input payloads are
/// intentionally excluded so policy decisions do not need to inspect secrets.
#[derive(Debug, Clone)]
pub struct ToolPolicyRequest {
    pub call_id: ToolCallId,
    pub tool_id: ToolId,
    pub agent_id: AgentId,
    pub session_id: Option<SessionId>,
    pub execution_class: ToolExecutionClass,
}

/// Request to discover a tool before its definition is sent to a model.
#[derive(Debug, Clone)]
pub struct ToolDiscoveryRequest {
    pub tool_id: ToolId,
    pub agent_id: AgentId,
    pub session_id: Option<SessionId>,
    pub execution_class: ToolExecutionClass,
}

#[async_trait]
pub trait ToolPolicy: Send + Sync {
    async fn authorize(&self, request: &ToolPolicyRequest) -> Result<ToolPolicyDecision>;

    /// Tool definitions are hidden unless a policy explicitly permits discovery.
    /// This default keeps existing custom policies deny-by-default for discovery.
    async fn discover(&self, _request: &ToolDiscoveryRequest) -> Result<bool> {
        Ok(false)
    }
}

/// A safe policy for initial deployments: every invocation is denied.
#[derive(Debug, Default, Clone, Copy)]
pub struct DefaultDenyToolPolicy;

#[async_trait]
impl ToolPolicy for DefaultDenyToolPolicy {
    async fn authorize(&self, _request: &ToolPolicyRequest) -> Result<ToolPolicyDecision> {
        Ok(ToolPolicyDecision::Deny)
    }
}

/// Immutable allowlist keyed by the requesting agent and tool ID.
#[derive(Debug, Clone, Default)]
pub struct ToolAllowlistPolicy {
    allowed: BTreeSet<(AgentId, ToolId)>,
}

impl ToolAllowlistPolicy {
    pub fn new(allowed: impl IntoIterator<Item = (AgentId, ToolId)>) -> Self {
        Self {
            allowed: allowed.into_iter().collect(),
        }
    }
}

#[async_trait]
impl ToolPolicy for ToolAllowlistPolicy {
    async fn authorize(&self, request: &ToolPolicyRequest) -> Result<ToolPolicyDecision> {
        if self
            .allowed
            .contains(&(request.agent_id.clone(), request.tool_id.clone()))
        {
            Ok(ToolPolicyDecision::Allow)
        } else {
            Ok(ToolPolicyDecision::Deny)
        }
    }

    async fn discover(&self, request: &ToolDiscoveryRequest) -> Result<bool> {
        Ok(self
            .allowed
            .contains(&(request.agent_id.clone(), request.tool_id.clone())))
    }
}

/// Stable, non-secret failure categories exposed by the Tool Engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolErrorCode {
    ToolNotFound,
    InvalidInvocation,
    PolicyDenied,
    ApprovalRequired,
    PolicyUnavailable,
    AuditUnavailable,
    DeadlineExceeded,
    ConcurrencyUnavailable,
    ExecutionFailed,
    OutputTooLarge,
    ApprovalExpired,
    ApprovalRejected,
    ApprovalMismatch,
    ApprovalAlreadyConsumed,
    ApprovalUnavailable,
}

/// Sanitized execution error. It deliberately carries no handler or policy
/// diagnostics; execution_started tells callers whether a side effect may exist.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolExecutionError {
    code: ToolErrorCode,
    execution_started: bool,
}

impl ToolExecutionError {
    fn new(code: ToolErrorCode, execution_started: bool) -> Self {
        Self {
            code,
            execution_started,
        }
    }

    pub fn code(&self) -> ToolErrorCode {
        self.code
    }

    pub fn execution_started(&self) -> bool {
        self.execution_started
    }
}

impl fmt::Display for ToolExecutionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "tool execution failed ({:?})", self.code)
    }
}

impl Error for ToolExecutionError {}

/// One governed invocation request.
#[derive(Debug, Clone)]
pub struct ToolExecutionRequest {
    pub tool_id: ToolId,
    pub context: ToolExecutionContext,
    pub input: Value,
}

/// Normalized result returned after successful execution and audit recording.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolExecutionResult {
    pub call_id: ToolCallId,
    pub tool_id: ToolId,
    pub output: Value,
    pub duration_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolAuditEventKind {
    Started,
    Completed,
    Denied,
    Failed,
    Interrupted,
}

const MAX_CHECKPOINT_ARGUMENT_BYTES: usize = 1_048_576;
const MAX_CHECKPOINT_CONTENT_BYTES: usize = 4_194_304;
const MAX_CHECKPOINT_ASSISTANT_BYTES: usize = 1_048_576;
const MAX_CHECKPOINT_CALLS_PER_BATCH: usize = 8;

/// One fully validated model call and its deterministic Astra execution identity.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCheckpointCall {
    pub ordinal: u32,
    pub execution_call_id: ToolCallId,
    pub tool_id: ToolId,
    pub model_call: ModelToolCall,
}

impl ToolCheckpointCall {
    fn validate(&self, turn_id: &TurnId) -> Result<()> {
        if self.ordinal == 0 {
            bail!("tool checkpoint call ordinal must be positive");
        }
        let expected_id = format!("{}-tool-{}", turn_id.as_str(), self.ordinal);
        if self.execution_call_id.as_str() != expected_id {
            bail!("tool checkpoint execution ID does not match its turn and ordinal");
        }
        ToolCallId::new(self.execution_call_id.as_str())?;
        ToolId::new(self.tool_id.as_str())?;
        ToolCallId::new(self.model_call.id.clone())?;
        if self.model_call.name.trim().is_empty()
            || self.model_call.name.len() > MAX_TOOL_IDENTIFIER_BYTES
            || !self.model_call.name.is_ascii()
        {
            bail!("tool checkpoint model function name is invalid");
        }
        if !self.model_call.arguments.is_object()
            || serde_json::to_vec(&self.model_call.arguments)?.len() > MAX_CHECKPOINT_ARGUMENT_BYTES
        {
            bail!("tool checkpoint arguments are invalid or too large");
        }
        Ok(())
    }
}

/// Immutable, validated tool-call batch persisted before the first handler dispatch.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolBatchCheckpoint {
    pub turn_id: TurnId,
    pub agent_id: AgentId,
    pub session_id: Option<SessionId>,
    pub round_index: u32,
    pub assistant_content: String,
    pub finish_reason: FinishReason,
    pub usage: Option<TokenUsage>,
    pub calls: Vec<ToolCheckpointCall>,
    pub fencing_token: Option<u64>,
    pub created_at_ms: u64,
}

impl ToolBatchCheckpoint {
    pub fn validate(&self) -> Result<()> {
        TurnId::new(self.turn_id.as_str())?;
        validate_tool_identifier(&self.agent_id, "agent_id")?;
        if let Some(session_id) = &self.session_id {
            SessionId::new(session_id.as_str())?;
        }
        if self.round_index == 0
            || self.calls.is_empty()
            || self.calls.len() > MAX_CHECKPOINT_CALLS_PER_BATCH
        {
            bail!("tool checkpoint batch round or call count is invalid");
        }
        if self.assistant_content.len() > MAX_CHECKPOINT_ASSISTANT_BYTES {
            bail!("tool checkpoint assistant content is too large");
        }
        if self
            .fencing_token
            .is_some_and(|token| token == 0 || token > i64::MAX as u64)
        {
            bail!("tool checkpoint fencing token is invalid");
        }
        if self.created_at_ms > i64::MAX as u64 {
            bail!("tool checkpoint timestamp exceeds SQLite integer range");
        }
        let mut expected_ordinal = self.calls[0].ordinal;
        let mut model_ids = BTreeSet::new();
        let mut execution_ids = BTreeSet::new();
        for call in &self.calls {
            call.validate(&self.turn_id)?;
            if call.ordinal != expected_ordinal {
                bail!("tool checkpoint ordinals must be contiguous");
            }
            expected_ordinal = expected_ordinal
                .checked_add(1)
                .context("tool checkpoint ordinal overflowed")?;
            if !model_ids.insert(call.model_call.id.clone())
                || !execution_ids.insert(call.execution_call_id.clone())
            {
                bail!("tool checkpoint contains duplicate call IDs");
            }
        }
        Ok(())
    }
}

/// Result durably committed in the same transaction as its ledger Completed state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolResultCheckpoint {
    pub turn_id: TurnId,
    pub round_index: u32,
    pub ordinal: u32,
    pub execution_call_id: ToolCallId,
    pub result: ModelToolResult,
    pub fencing_token: Option<u64>,
    pub checkpointed_at_ms: u64,
}

impl ToolResultCheckpoint {
    pub fn validate_against(&self, batch: &ToolBatchCheckpoint) -> Result<()> {
        if self.turn_id != batch.turn_id || self.round_index != batch.round_index {
            bail!("tool result checkpoint does not belong to its batch");
        }
        let call = batch
            .calls
            .iter()
            .find(|call| call.ordinal == self.ordinal)
            .context("tool result checkpoint references an unknown call ordinal")?;
        if call.execution_call_id != self.execution_call_id
            || call.model_call.id != self.result.tool_call_id
            || call.model_call.name != self.result.name
        {
            bail!("tool result checkpoint identity does not match its model call");
        }
        if self
            .fencing_token
            .is_some_and(|token| token == 0 || token > i64::MAX as u64)
            || self.result.content.len() > MAX_CHECKPOINT_CONTENT_BYTES
            || self.checkpointed_at_ms > i64::MAX as u64
        {
            bail!("tool result checkpoint content or timestamp is invalid");
        }
        serde_json::from_str::<serde_json::Value>(&self.result.content)
            .context("tool result checkpoint content must be valid JSON")?;
        Ok(())
    }
}

/// A stored batch and every result checkpoint committed so far.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolBatchCheckpointState {
    pub batch: ToolBatchCheckpoint,
    pub results: Vec<ToolResultCheckpoint>,
}

impl ToolBatchCheckpointState {
    pub fn validate(&self) -> Result<()> {
        self.batch.validate()?;
        let mut ordinals = BTreeSet::new();
        let mut call_ids = BTreeSet::new();
        for result in &self.results {
            result.validate_against(&self.batch)?;
            if !ordinals.insert(result.ordinal)
                || !call_ids.insert(result.execution_call_id.clone())
            {
                bail!("tool checkpoint batch contains duplicate results");
            }
        }
        Ok(())
    }

    pub fn result_for(&self, ordinal: u32) -> Option<&ToolResultCheckpoint> {
        self.results.iter().find(|result| result.ordinal == ordinal)
    }
}

/// Context attached to one ToolEngine invocation so completion and output can
/// be checkpointed atomically by the audit/storage adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolExecutionCheckpointContext {
    pub turn_id: TurnId,
    pub round_index: u32,
    pub ordinal: u32,
    pub model_tool_call_id: String,
    pub model_tool_name: String,
    pub fencing_token: Option<u64>,
}

/// Sanitized event. Input and output payloads, credentials, and raw diagnostics
/// are deliberately excluded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolAuditEvent {
    pub call_id: ToolCallId,
    pub tool_id: ToolId,
    pub agent_id: AgentId,
    pub session_id: Option<SessionId>,
    /// Durable conversation identity for turn-owned tool calls.
    pub turn_id: Option<TurnId>,
    /// Fencing token carried by the worker that initiated the invocation.
    pub fencing_token: Option<u64>,
    pub kind: ToolAuditEventKind,
    pub occurred_at_ms: u64,
    pub duration_ms: Option<u64>,
    pub failure_code: Option<ToolErrorCode>,
    /// True after the durable execution boundary has been crossed. A process
    /// crash after this point leaves an outcome that must be reconciled.
    pub execution_started: bool,
}

impl ToolAuditEvent {
    pub fn validate_fence(&self) -> Result<()> {
        match (&self.turn_id, self.fencing_token) {
            (None, None) => Ok(()),
            (Some(turn_id), Some(token)) => {
                TurnId::new(turn_id.as_str())?;
                let expected_prefix = format!("{}-tool-", turn_id.as_str());
                if !self.call_id.as_str().starts_with(&expected_prefix) {
                    bail!("tool audit call ID is not bound to its conversation turn");
                }
                if token == 0 || token > i64::MAX as u64 {
                    bail!("tool audit conversation fencing token is invalid");
                }
                Ok(())
            }
            _ => bail!("tool audit turn ID and fencing token must be provided together"),
        }
    }
}

#[async_trait]
pub trait ToolAuditSink: Send + Sync {
    /// Persist a sanitized lifecycle event. Durable sinks must reject a second
    /// Started event for the same ToolCallId rather than invoking a handler twice.
    async fn record(&self, event: ToolAuditEvent) -> Result<()>;

    /// Read an existing execution record by its stable identity.
    ///
    /// Streaming orchestration uses this before resuming a pending turn. Sinks
    /// without durable/queryable execution state fail closed by keeping the
    /// default implementation.
    async fn lookup_execution(
        &self,
        _call_id: ToolCallId,
    ) -> Result<Option<ToolExecutionLedgerRecord>> {
        bail!("tool audit sink does not support execution lookup");
    }

    /// Persist a validated call batch before dispatch. Repeating the identical
    /// batch is idempotent; changing an existing batch is rejected.
    async fn save_tool_batch_checkpoint(&self, _batch: ToolBatchCheckpoint) -> Result<()> {
        bail!("tool audit sink does not support durable batch checkpoints");
    }

    /// Load durable batches and the results atomically committed for a turn.
    async fn list_tool_batch_checkpoints(
        &self,
        _turn_id: TurnId,
    ) -> Result<Vec<ToolBatchCheckpointState>> {
        bail!("tool audit sink does not support durable checkpoint lookup");
    }

    /// Atomically record ledger completion and the matching tool result.
    async fn record_completed_with_checkpoint(
        &self,
        _event: ToolAuditEvent,
        _checkpoint: ToolResultCheckpoint,
    ) -> Result<()> {
        bail!("tool audit sink does not support atomic tool result checkpoints");
    }
}

/// Durable status of one logical native-tool execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolExecutionLedgerStatus {
    Started,
    Completed,
    Failed,
    Denied,
    Unknown,
    ReconciledCompleted,
    ReconciledFailed,
    ReconciledNotExecuted,
}

/// Operator-provided outcome after an interrupted execution is investigated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolExecutionResolution {
    ConfirmedCompleted,
    ConfirmedFailed,
    ConfirmedNotExecuted,
}

/// Sanitized durable record. Raw tool input, output, credentials, and diagnostics
/// are deliberately excluded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolExecutionLedgerRecord {
    pub call_id: ToolCallId,
    pub tool_id: ToolId,
    pub agent_id: AgentId,
    pub session_id: Option<SessionId>,
    pub status: ToolExecutionLedgerStatus,
    pub first_seen_at_ms: u64,
    pub updated_at_ms: u64,
    pub duration_ms: Option<u64>,
    pub failure_code: Option<ToolErrorCode>,
    pub execution_started: bool,
    pub resolution: Option<ToolExecutionResolution>,
}

impl ToolExecutionLedgerRecord {
    pub fn validate(&self) -> Result<()> {
        ToolId::new(self.tool_id.as_str())?;
        ToolCallId::new(self.call_id.as_str())?;
        validate_tool_identifier(&self.agent_id, "agent_id")?;
        if let Some(session_id) = &self.session_id {
            validate_tool_identifier(session_id.as_str(), "session_id")?;
        }
        if self.updated_at_ms < self.first_seen_at_ms {
            bail!("tool execution ledger timestamps are invalid");
        }

        let valid = match self.status {
            ToolExecutionLedgerStatus::Started => {
                self.execution_started && self.failure_code.is_none() && self.resolution.is_none()
            }
            ToolExecutionLedgerStatus::Completed => {
                self.execution_started
                    && self.duration_ms.is_some()
                    && self.failure_code.is_none()
                    && self.resolution.is_none()
            }
            ToolExecutionLedgerStatus::Failed => {
                self.failure_code.is_some() && self.resolution.is_none()
            }
            ToolExecutionLedgerStatus::Denied => {
                !self.execution_started && self.failure_code.is_some() && self.resolution.is_none()
            }
            ToolExecutionLedgerStatus::Unknown => {
                self.execution_started && self.failure_code.is_none() && self.resolution.is_none()
            }
            ToolExecutionLedgerStatus::ReconciledCompleted => {
                self.execution_started
                    && self.resolution == Some(ToolExecutionResolution::ConfirmedCompleted)
            }
            ToolExecutionLedgerStatus::ReconciledFailed => {
                self.execution_started
                    && self.resolution == Some(ToolExecutionResolution::ConfirmedFailed)
            }
            ToolExecutionLedgerStatus::ReconciledNotExecuted => {
                self.execution_started
                    && self.resolution == Some(ToolExecutionResolution::ConfirmedNotExecuted)
            }
        };
        if !valid {
            bail!("tool execution ledger fields do not match its lifecycle status");
        }
        Ok(())
    }
}

/// Query and recovery operations for a durable execution ledger.
///
/// mark_interrupted is deliberately explicit. The caller must first ensure the
/// worker that owned the Started record is no longer active; opening a database
/// must never automatically classify live executions as interrupted.
#[async_trait]
pub trait ToolExecutionLedger: ToolAuditSink {
    async fn get_execution(&self, call_id: ToolCallId)
        -> Result<Option<ToolExecutionLedgerRecord>>;

    async fn list_unresolved_executions(
        &self,
        limit: u32,
    ) -> Result<Vec<ToolExecutionLedgerRecord>>;

    async fn mark_interrupted(
        &self,
        call_id: ToolCallId,
        interrupted_at_ms: u64,
    ) -> Result<ToolExecutionLedgerRecord>;

    /// Atomically mark an interrupted call Unknown only while the supplied
    /// conversation lease fence is still current. Durable adapters must override
    /// this; the default rejects recovery rather than performing an unfenced write.
    async fn mark_interrupted_with_lease(
        &self,
        _call_id: ToolCallId,
        _interrupted_at_ms: u64,
        _lease: ConversationTurnLease,
    ) -> Result<ToolExecutionLedgerRecord> {
        bail!("execution ledger does not support lease-fenced interruption")
    }

    async fn reconcile_unknown(
        &self,
        call_id: ToolCallId,
        resolution: ToolExecutionResolution,
        reconciled_at_ms: u64,
    ) -> Result<ToolExecutionLedgerRecord>;
}

const MAX_TOOL_APPROVAL_TTL_MS: u64 = 15 * 60 * 1_000;

/// Stable identifier for one human approval request.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ToolApprovalId(String);

impl ToolApprovalId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_tool_identifier(&value, "approval_id")?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ToolApprovalId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Lifecycle state of one approval bound to one immutable tool invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolApprovalStatus {
    Pending,
    Approved,
    Rejected,
    Expired,
    Consumed,
}

/// Human decision attached to a pending approval request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolApprovalDecision {
    Approve,
    Reject,
}

/// Durable approval metadata. Raw tool arguments are not stored; only a SHA-256
/// digest binds the approval to the exact argument object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolApprovalRecord {
    pub id: ToolApprovalId,
    pub call_id: ToolCallId,
    pub tool_id: ToolId,
    /// Snapshot of the registered display name at request time.
    pub tool_name: String,
    /// Human-readable, redacted summary supplied by the trusted host.
    pub summary: String,
    pub agent_id: AgentId,
    pub session_id: Option<SessionId>,
    pub input_sha256: String,
    pub status: ToolApprovalStatus,
    pub requested_at_ms: u64,
    pub expires_at_ms: u64,
    pub updated_at_ms: u64,
    pub decision: Option<ToolApprovalDecision>,
    pub approver_id: Option<String>,
    pub decided_at_ms: Option<u64>,
    pub consumed_at_ms: Option<u64>,
}

impl ToolApprovalRecord {
    pub fn validate(&self) -> Result<()> {
        ToolApprovalId::new(self.id.as_str())?;
        ToolCallId::new(self.call_id.as_str())?;
        ToolId::new(self.tool_id.as_str())?;
        if self.tool_name.trim().is_empty()
            || self.tool_name.len() > 128
            || self.tool_name.chars().any(char::is_control)
        {
            bail!("tool approval tool_name is invalid");
        }
        if self.summary.trim().is_empty()
            || self.summary.len() > 512
            || self.summary.chars().any(char::is_control)
        {
            bail!("tool approval summary must contain 1 to 512 printable characters");
        }
        validate_tool_identifier(&self.agent_id, "agent_id")?;
        if let Some(session_id) = &self.session_id {
            validate_tool_identifier(session_id.as_str(), "session_id")?;
        }
        validate_input_digest(&self.input_sha256)?;
        if self.expires_at_ms <= self.requested_at_ms
            || self.expires_at_ms - self.requested_at_ms > MAX_TOOL_APPROVAL_TTL_MS
            || self.updated_at_ms < self.requested_at_ms
        {
            bail!("tool approval timestamps or expiry are invalid");
        }
        if let Some(approver_id) = &self.approver_id {
            validate_tool_identifier(approver_id, "approver_id")?;
        }

        let decision_pair_valid =
            match (self.decision, self.approver_id.as_ref(), self.decided_at_ms) {
                (None, None, None) => true,
                (Some(_), Some(_), Some(decided_at_ms)) => {
                    decided_at_ms >= self.requested_at_ms && decided_at_ms <= self.updated_at_ms
                }
                _ => false,
            };
        if !decision_pair_valid {
            bail!("tool approval decision metadata is inconsistent");
        }

        let valid = match self.status {
            ToolApprovalStatus::Pending => self.decision.is_none() && self.consumed_at_ms.is_none(),
            ToolApprovalStatus::Approved => {
                self.decision == Some(ToolApprovalDecision::Approve)
                    && self.consumed_at_ms.is_none()
            }
            ToolApprovalStatus::Rejected => {
                self.decision == Some(ToolApprovalDecision::Reject) && self.consumed_at_ms.is_none()
            }
            ToolApprovalStatus::Expired => {
                self.consumed_at_ms.is_none() && self.decision != Some(ToolApprovalDecision::Reject)
            }
            ToolApprovalStatus::Consumed => {
                self.decision == Some(ToolApprovalDecision::Approve)
                    && self.consumed_at_ms.is_some_and(|consumed_at_ms| {
                        Some(consumed_at_ms) >= self.decided_at_ms
                            && consumed_at_ms < self.expires_at_ms
                            && consumed_at_ms <= self.updated_at_ms
                    })
            }
        };
        if !valid {
            bail!("tool approval fields do not match its lifecycle status");
        }
        Ok(())
    }
}

fn current_unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

fn validate_input_digest(digest: &str) -> Result<()> {
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        bail!("tool approval input digest must be 64 lowercase hexadecimal characters");
    }
    Ok(())
}

/// Recursively sort object keys before hashing so semantically identical JSON
/// objects produce the same digest regardless of insertion order.
fn canonicalize_json(value: &Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(items.iter().map(canonicalize_json).collect()),
        Value::Object(object) => {
            let mut keys = object.keys().collect::<Vec<_>>();
            keys.sort_unstable();
            let mut canonical = Map::new();
            for key in keys {
                canonical.insert(key.clone(), canonicalize_json(&object[key]));
            }
            Value::Object(canonical)
        }
        other => other.clone(),
    }
}

/// Bind an approval to the exact validated JSON argument object.
pub fn tool_input_sha256(input: &Value) -> Result<String> {
    if !input.is_object() {
        bail!("tool approval input must be a JSON object");
    }
    let canonical = canonicalize_json(input);
    let bytes =
        serde_json::to_vec(&canonical).context("tool approval input could not be serialized")?;
    let digest = Sha256::digest(bytes);
    let mut encoded = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        write!(&mut encoded, "{byte:02x}").expect("writing to String cannot fail");
    }
    Ok(encoded)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolApprovalDecisionRequest {
    pub approval_id: ToolApprovalId,
    pub approver_id: String,
    pub decision: ToolApprovalDecision,
    pub decided_at_ms: u64,
}

impl ToolApprovalDecisionRequest {
    pub fn validate(&self) -> Result<()> {
        ToolApprovalId::new(self.approval_id.as_str())?;
        validate_tool_identifier(&self.approver_id, "approver_id")?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumeToolApprovalRequest {
    pub approval_id: ToolApprovalId,
    pub call_id: ToolCallId,
    pub tool_id: ToolId,
    pub agent_id: AgentId,
    pub session_id: Option<SessionId>,
    pub input_sha256: String,
    pub consumed_at_ms: u64,
}

impl ConsumeToolApprovalRequest {
    pub fn validate(&self) -> Result<()> {
        ToolApprovalId::new(self.approval_id.as_str())?;
        ToolCallId::new(self.call_id.as_str())?;
        ToolId::new(self.tool_id.as_str())?;
        validate_tool_identifier(&self.agent_id, "agent_id")?;
        if let Some(session_id) = &self.session_id {
            validate_tool_identifier(session_id.as_str(), "session_id")?;
        }
        validate_input_digest(&self.input_sha256)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolApprovalStoreErrorCode {
    NotFound,
    Expired,
    Rejected,
    NotApproved,
    AlreadyConsumed,
    BindingMismatch,
    InvalidTransition,
    StorageUnavailable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolApprovalStoreError {
    code: ToolApprovalStoreErrorCode,
}

impl ToolApprovalStoreError {
    pub fn new(code: ToolApprovalStoreErrorCode) -> Self {
        Self { code }
    }

    pub fn code(&self) -> ToolApprovalStoreErrorCode {
        self.code
    }
}

impl fmt::Display for ToolApprovalStoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "tool approval operation failed ({:?})",
            self.code
        )
    }
}

impl Error for ToolApprovalStoreError {}

#[async_trait]
pub trait ToolApprovalStore: Send + Sync {
    async fn create_approval(&self, record: ToolApprovalRecord) -> Result<ToolApprovalRecord>;

    async fn get_approval(&self, approval_id: ToolApprovalId)
        -> Result<Option<ToolApprovalRecord>>;

    /// Return unexpired pending requests in creation order.
    async fn list_pending_approvals(
        &self,
        now_ms: u64,
        limit: u32,
    ) -> Result<Vec<ToolApprovalRecord>>;

    /// Decide a pending request. An identical decision retry is idempotent.
    async fn decide_approval(
        &self,
        request: ToolApprovalDecisionRequest,
    ) -> std::result::Result<ToolApprovalRecord, ToolApprovalStoreError>;

    /// Atomically consume an approved request after matching every bound field.
    async fn consume_approval(
        &self,
        request: ConsumeToolApprovalRequest,
    ) -> std::result::Result<ToolApprovalRecord, ToolApprovalStoreError>;
}

/// Bounded-purpose in-memory audit sink for tests and local development.
#[derive(Default)]
struct InMemoryToolAuditState {
    events: Vec<ToolAuditEvent>,
    batches: BTreeMap<(TurnId, u32), ToolBatchCheckpoint>,
    results: BTreeMap<ToolCallId, ToolResultCheckpoint>,
}

pub struct InMemoryToolAuditSink {
    state: Mutex<InMemoryToolAuditState>,
}

impl Default for InMemoryToolAuditSink {
    fn default() -> Self {
        Self {
            state: Mutex::new(InMemoryToolAuditState::default()),
        }
    }
}

impl InMemoryToolAuditSink {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn events(&self) -> Vec<ToolAuditEvent> {
        self.state.lock().await.events.clone()
    }
}

#[async_trait]
impl ToolAuditSink for InMemoryToolAuditSink {
    async fn record(&self, event: ToolAuditEvent) -> Result<()> {
        self.state.lock().await.events.push(event);
        Ok(())
    }

    async fn lookup_execution(
        &self,
        call_id: ToolCallId,
    ) -> Result<Option<ToolExecutionLedgerRecord>> {
        let state = self.state.lock().await;
        let mut record: Option<ToolExecutionLedgerRecord> = None;
        for event in state.events.iter().filter(|event| event.call_id == call_id) {
            match event.kind {
                ToolAuditEventKind::Started => {
                    record = Some(ToolExecutionLedgerRecord {
                        call_id: event.call_id.clone(),
                        tool_id: event.tool_id.clone(),
                        agent_id: event.agent_id.clone(),
                        session_id: event.session_id.clone(),
                        status: ToolExecutionLedgerStatus::Started,
                        first_seen_at_ms: event.occurred_at_ms,
                        updated_at_ms: event.occurred_at_ms,
                        duration_ms: None,
                        failure_code: None,
                        execution_started: true,
                        resolution: None,
                    });
                }
                ToolAuditEventKind::Denied | ToolAuditEventKind::Failed if record.is_none() => {
                    record = Some(ToolExecutionLedgerRecord {
                        call_id: event.call_id.clone(),
                        tool_id: event.tool_id.clone(),
                        agent_id: event.agent_id.clone(),
                        session_id: event.session_id.clone(),
                        status: if event.kind == ToolAuditEventKind::Denied {
                            ToolExecutionLedgerStatus::Denied
                        } else {
                            ToolExecutionLedgerStatus::Failed
                        },
                        first_seen_at_ms: event.occurred_at_ms,
                        updated_at_ms: event.occurred_at_ms,
                        duration_ms: event.duration_ms,
                        failure_code: event.failure_code,
                        execution_started: event.execution_started,
                        resolution: None,
                    });
                }
                ToolAuditEventKind::Completed
                | ToolAuditEventKind::Failed
                | ToolAuditEventKind::Interrupted => {
                    if let Some(record) = record.as_mut() {
                        record.status = match event.kind {
                            ToolAuditEventKind::Completed => ToolExecutionLedgerStatus::Completed,
                            ToolAuditEventKind::Failed => ToolExecutionLedgerStatus::Failed,
                            ToolAuditEventKind::Interrupted => ToolExecutionLedgerStatus::Unknown,
                            _ => unreachable!(),
                        };
                        record.updated_at_ms = event.occurred_at_ms;
                        record.duration_ms = event.duration_ms;
                        record.failure_code = event.failure_code;
                    }
                }
                ToolAuditEventKind::Denied => {}
            }
        }
        if let Some(record) = &record {
            record.validate()?;
        }
        Ok(record)
    }

    async fn save_tool_batch_checkpoint(&self, batch: ToolBatchCheckpoint) -> Result<()> {
        batch.validate()?;
        let mut state = self.state.lock().await;
        let key = (batch.turn_id.clone(), batch.round_index);
        match state.batches.get(&key) {
            Some(existing) if existing == &batch => Ok(()),
            Some(_) => bail!("tool checkpoint batch already exists with different content"),
            None => {
                state.batches.insert(key, batch);
                Ok(())
            }
        }
    }

    async fn list_tool_batch_checkpoints(
        &self,
        turn_id: TurnId,
    ) -> Result<Vec<ToolBatchCheckpointState>> {
        let state = self.state.lock().await;
        let mut batches = Vec::new();
        for batch in state
            .batches
            .values()
            .filter(|batch| batch.turn_id == turn_id)
        {
            let results = state
                .results
                .values()
                .filter(|result| {
                    result.turn_id == batch.turn_id && result.round_index == batch.round_index
                })
                .cloned()
                .collect::<Vec<_>>();
            let checkpoint = ToolBatchCheckpointState {
                batch: batch.clone(),
                results,
            };
            checkpoint.validate()?;
            batches.push(checkpoint);
        }
        Ok(batches)
    }

    async fn record_completed_with_checkpoint(
        &self,
        event: ToolAuditEvent,
        checkpoint: ToolResultCheckpoint,
    ) -> Result<()> {
        if event.kind != ToolAuditEventKind::Completed || !event.execution_started {
            bail!("atomic result checkpoint requires a Completed execution event");
        }
        let mut state = self.state.lock().await;
        let batch = state
            .batches
            .get(&(checkpoint.turn_id.clone(), checkpoint.round_index))
            .context("tool result checkpoint batch does not exist")?;
        checkpoint.validate_against(batch)?;
        if event.call_id != checkpoint.execution_call_id
            || event.tool_id
                != batch
                    .calls
                    .iter()
                    .find(|call| call.ordinal == checkpoint.ordinal)
                    .context("tool checkpoint ordinal is missing")?
                    .tool_id
        {
            bail!("completed audit event does not match the result checkpoint");
        }
        if !state.events.iter().any(|existing| {
            existing.call_id == event.call_id && existing.kind == ToolAuditEventKind::Started
        }) {
            bail!("tool result checkpoint has no matching Started audit event");
        }
        if let Some(existing) = state.results.get(&checkpoint.execution_call_id) {
            if existing == &checkpoint
                && state.events.iter().any(|event| {
                    event.call_id == checkpoint.execution_call_id
                        && event.kind == ToolAuditEventKind::Completed
                        && event.occurred_at_ms == checkpoint.checkpointed_at_ms
                })
            {
                return Ok(());
            }
            bail!("tool result checkpoint already exists with different content");
        }
        state
            .results
            .insert(checkpoint.execution_call_id.clone(), checkpoint);
        state.events.push(event);
        Ok(())
    }
}

/// Native, provider-neutral executor. Every invocation is schema-validated,
/// policy-authorized, concurrency-bounded, deadline-limited, and audited.
pub struct ToolEngine {
    registry: ToolRegistry,
    policy: Arc<dyn ToolPolicy>,
    audit: Arc<dyn ToolAuditSink>,
    approvals: Option<Arc<dyn ToolApprovalStore>>,
}

impl ToolEngine {
    pub fn new(
        registry: ToolRegistry,
        policy: Arc<dyn ToolPolicy>,
        audit: Arc<dyn ToolAuditSink>,
    ) -> Self {
        Self {
            registry,
            policy,
            audit,
            approvals: None,
        }
    }

    /// Install a durable approval store. Required before side-effecting tools
    /// can receive approval requests or execute after approval.
    pub fn with_approval_store(mut self, approvals: Arc<dyn ToolApprovalStore>) -> Self {
        self.approvals = Some(approvals);
        self
    }

    /// Return only read-only tool definitions explicitly approved for discovery.
    ///
    /// Execution authorization is checked again by execute(); discovery is not
    /// an execution grant.
    pub async fn available_read_only_definitions(
        &self,
        agent_id: &str,
        session_id: Option<SessionId>,
    ) -> Vec<ToolDefinition> {
        if validate_tool_identifier(agent_id, "agent_id").is_err() {
            return Vec::new();
        }

        let definitions = self.registry.list_definitions().await;
        let mut available = Vec::new();
        for definition in definitions {
            if definition.execution_class != ToolExecutionClass::ReadOnly {
                continue;
            }

            let request = ToolDiscoveryRequest {
                tool_id: definition.id.clone(),
                agent_id: agent_id.to_owned(),
                session_id: session_id.clone(),
                execution_class: definition.execution_class,
            };
            if matches!(self.policy.discover(&request).await, Ok(true)) {
                available.push(definition);
            }
        }
        available
    }

    /// Fail closed when a pending orchestration scope already has any tool
    /// execution record. Tool results are not checkpointed yet, so replaying
    /// such a turn could duplicate a previously admitted operation.
    pub async fn ensure_execution_scope_unused(
        &self,
        execution_scope: &str,
        max_tool_calls: u32,
    ) -> Result<()> {
        if execution_scope.trim().is_empty() || max_tool_calls == 0 || max_tool_calls > 32 {
            bail!("tool execution scope or call limit is invalid");
        }
        for ordinal in 1..=max_tool_calls {
            let call_id = ToolCallId::new(format!("{execution_scope}-tool-{ordinal}"))?;
            if self
                .audit
                .lookup_execution(call_id.clone())
                .await?
                .is_some()
            {
                bail!(
                    "tool execution scope '{execution_scope}' already contains call '{call_id}'; automatic replay is blocked"
                );
            }
        }
        Ok(())
    }

    /// Store a complete validated model tool-call batch before any handler runs.
    pub async fn save_tool_batch_checkpoint(&self, batch: ToolBatchCheckpoint) -> Result<()> {
        batch.validate()?;
        self.audit.save_tool_batch_checkpoint(batch).await
    }

    /// Load the checkpointed batches for a pending turn in deterministic order.
    pub async fn list_tool_batch_checkpoints(
        &self,
        turn_id: TurnId,
    ) -> Result<Vec<ToolBatchCheckpointState>> {
        let batches = self.audit.list_tool_batch_checkpoints(turn_id).await?;
        let mut previous_round = 0;
        for batch in &batches {
            batch.validate()?;
            if batch.batch.round_index <= previous_round {
                bail!("tool checkpoint rounds are not strictly increasing");
            }
            previous_round = batch.batch.round_index;
        }
        Ok(batches)
    }

    /// Look up the sanitized execution record for one stable invocation identity.
    pub async fn lookup_execution(
        &self,
        call_id: ToolCallId,
    ) -> Result<Option<ToolExecutionLedgerRecord>> {
        self.audit.lookup_execution(call_id).await
    }

    /// Create a durable approval request for one side-effecting invocation.
    ///
    /// The host must authenticate the eventual approver before calling
    /// decide_approval. A model-generated identity is never an approver identity.
    pub async fn request_approval(
        &self,
        request: ToolExecutionRequest,
        approval_id: ToolApprovalId,
        ttl: Duration,
    ) -> std::result::Result<ToolApprovalRecord, ToolExecutionError> {
        let requested_at_ms = current_unix_time_ms();
        let ttl_ms = ttl.as_millis().min(u64::MAX as u128) as u64;
        let Some(expires_at_ms) = requested_at_ms.checked_add(ttl_ms) else {
            return Err(ToolExecutionError::new(
                ToolErrorCode::InvalidInvocation,
                false,
            ));
        };
        if ToolId::new(request.tool_id.as_str()).is_err()
            || request.context.validate().is_err()
            || ToolApprovalId::new(approval_id.as_str()).is_err()
            || ttl_ms == 0
            || ttl_ms > MAX_TOOL_APPROVAL_TTL_MS
        {
            return Err(ToolExecutionError::new(
                ToolErrorCode::InvalidInvocation,
                false,
            ));
        }

        let tool = self
            .registry
            .resolve(&request.tool_id)
            .await
            .ok_or_else(|| ToolExecutionError::new(ToolErrorCode::ToolNotFound, false))?;
        if tool.definition.execution_class != ToolExecutionClass::SideEffecting {
            return Err(ToolExecutionError::new(
                ToolErrorCode::InvalidInvocation,
                false,
            ));
        }
        validate_registered_input(&tool, &request.input)
            .map_err(|_| ToolExecutionError::new(ToolErrorCode::InvalidInvocation, false))?;
        let summary = tool
            .handler
            .approval_summary(&request.input)
            .map_err(|_| ToolExecutionError::new(ToolErrorCode::ApprovalUnavailable, false))?;

        let approvals = self
            .approvals
            .as_ref()
            .ok_or_else(|| ToolExecutionError::new(ToolErrorCode::ApprovalUnavailable, false))?;

        let policy_request = ToolPolicyRequest {
            call_id: request.context.call_id.clone(),
            tool_id: request.tool_id.clone(),
            agent_id: request.context.agent_id.clone(),
            session_id: request.context.session_id.clone(),
            execution_class: tool.definition.execution_class,
        };
        let deadline =
            tokio::time::Instant::now() + Duration::from_millis(tool.definition.timeout_ms);
        let decision =
            match tokio::time::timeout_at(deadline, self.policy.authorize(&policy_request)).await {
                Ok(Ok(decision)) => decision,
                Ok(Err(_)) => {
                    return Err(ToolExecutionError::new(
                        ToolErrorCode::PolicyUnavailable,
                        false,
                    ))
                }
                Err(_) => {
                    return Err(ToolExecutionError::new(
                        ToolErrorCode::DeadlineExceeded,
                        false,
                    ))
                }
            };
        if decision == ToolPolicyDecision::Deny {
            return Err(ToolExecutionError::new(ToolErrorCode::PolicyDenied, false));
        }

        let input_sha256 = tool_input_sha256(&request.input)
            .map_err(|_| ToolExecutionError::new(ToolErrorCode::InvalidInvocation, false))?;
        let record = ToolApprovalRecord {
            id: approval_id,
            call_id: request.context.call_id,
            tool_id: request.tool_id,
            tool_name: tool.definition.name.clone(),
            summary,
            agent_id: request.context.agent_id,
            session_id: request.context.session_id,
            input_sha256,
            status: ToolApprovalStatus::Pending,
            requested_at_ms,
            expires_at_ms,
            updated_at_ms: requested_at_ms,
            decision: None,
            approver_id: None,
            decided_at_ms: None,
            consumed_at_ms: None,
        };
        if record.validate().is_err() {
            return Err(ToolExecutionError::new(
                ToolErrorCode::InvalidInvocation,
                false,
            ));
        }
        approvals
            .create_approval(record)
            .await
            .map_err(|_| ToolExecutionError::new(ToolErrorCode::ApprovalUnavailable, false))
    }

    /// Record the decision supplied by a trusted host after authenticating the
    /// human approver. This method does not authenticate the supplied identity.
    pub async fn decide_approval(
        &self,
        approval_id: ToolApprovalId,
        approver_id: String,
        decision: ToolApprovalDecision,
    ) -> std::result::Result<ToolApprovalRecord, ToolApprovalStoreError> {
        let store = self.approvals.as_ref().ok_or_else(|| {
            ToolApprovalStoreError::new(ToolApprovalStoreErrorCode::StorageUnavailable)
        })?;
        store
            .decide_approval(ToolApprovalDecisionRequest {
                approval_id,
                approver_id,
                decision,
                decided_at_ms: current_unix_time_ms(),
            })
            .await
    }

    pub async fn get_approval(
        &self,
        approval_id: ToolApprovalId,
    ) -> Result<Option<ToolApprovalRecord>> {
        let store = self
            .approvals
            .as_ref()
            .ok_or_else(|| anyhow!("tool approval store is unavailable"))?;
        store.get_approval(approval_id).await
    }

    pub async fn list_pending_approvals(&self, limit: u32) -> Result<Vec<ToolApprovalRecord>> {
        let store = self
            .approvals
            .as_ref()
            .ok_or_else(|| anyhow!("tool approval store is unavailable"))?;
        store
            .list_pending_approvals(current_unix_time_ms(), limit)
            .await
    }

    pub async fn execute(
        &self,
        request: ToolExecutionRequest,
    ) -> std::result::Result<ToolExecutionResult, ToolExecutionError> {
        self.execute_internal(request, None, None).await
    }

    /// Execute a tool whose successful output must be committed atomically with
    /// its Completed audit transition.
    pub async fn execute_with_checkpoint(
        &self,
        request: ToolExecutionRequest,
        checkpoint: ToolExecutionCheckpointContext,
    ) -> std::result::Result<ToolExecutionResult, ToolExecutionError> {
        self.execute_internal(request, None, Some(checkpoint)).await
    }

    /// Execute a side-effecting tool after consuming one matching, unexpired,
    /// human-approved request. The approval is consumed before Started is written;
    /// any interruption between those writes fails closed without calling a handler.
    pub async fn execute_approved(
        &self,
        request: ToolExecutionRequest,
        approval_id: ToolApprovalId,
    ) -> std::result::Result<ToolExecutionResult, ToolExecutionError> {
        self.execute_internal(request, Some((approval_id, current_unix_time_ms())), None)
            .await
    }

    async fn execute_internal(
        &self,
        request: ToolExecutionRequest,
        approval: Option<(ToolApprovalId, u64)>,
        checkpoint_context: Option<ToolExecutionCheckpointContext>,
    ) -> std::result::Result<ToolExecutionResult, ToolExecutionError> {
        if ToolId::new(request.tool_id.as_str()).is_err()
            || ToolCallId::new(request.context.call_id.as_str()).is_err()
            || validate_tool_identifier(&request.context.agent_id, "agent_id").is_err()
        {
            return Err(ToolExecutionError::new(
                ToolErrorCode::InvalidInvocation,
                false,
            ));
        }

        let tool = self
            .registry
            .resolve(&request.tool_id)
            .await
            .ok_or_else(|| ToolExecutionError::new(ToolErrorCode::ToolNotFound, false))?;

        validate_registered_input(&tool, &request.input)
            .map_err(|_| ToolExecutionError::new(ToolErrorCode::InvalidInvocation, false))?;

        let approval_context = match (tool.definition.execution_class, approval) {
            (ToolExecutionClass::ReadOnly, None) => None,
            (ToolExecutionClass::ReadOnly, Some(_)) => {
                return Err(ToolExecutionError::new(
                    ToolErrorCode::InvalidInvocation,
                    false,
                ));
            }
            (ToolExecutionClass::SideEffecting, None) => {
                return Err(ToolExecutionError::new(
                    ToolErrorCode::ApprovalRequired,
                    false,
                ));
            }
            (ToolExecutionClass::SideEffecting, Some((approval_id, consumed_at_ms))) => {
                let store = self.approvals.as_ref().ok_or_else(|| {
                    ToolExecutionError::new(ToolErrorCode::ApprovalUnavailable, false)
                })?;
                let input_sha256 = tool_input_sha256(&request.input).map_err(|_| {
                    ToolExecutionError::new(ToolErrorCode::InvalidInvocation, false)
                })?;
                Some((Arc::clone(store), approval_id, consumed_at_ms, input_sha256))
            }
        };

        let started = Instant::now();
        let deadline =
            tokio::time::Instant::now() + Duration::from_millis(tool.definition.timeout_ms);

        let policy_request = ToolPolicyRequest {
            call_id: request.context.call_id.clone(),
            tool_id: request.tool_id.clone(),
            agent_id: request.context.agent_id.clone(),
            session_id: request.context.session_id.clone(),
            execution_class: tool.definition.execution_class,
        };

        let decision =
            match tokio::time::timeout_at(deadline, self.policy.authorize(&policy_request)).await {
                Ok(Ok(decision)) => decision,
                Ok(Err(_)) => {
                    let error = ToolExecutionError::new(ToolErrorCode::PolicyUnavailable, false);
                    self.record_failure(
                        &request.context,
                        &request.tool_id,
                        error.code(),
                        None,
                        false,
                    )
                    .await?;
                    return Err(error);
                }
                Err(_) => {
                    let error = ToolExecutionError::new(ToolErrorCode::DeadlineExceeded, false);
                    self.record_failure(
                        &request.context,
                        &request.tool_id,
                        error.code(),
                        Some(elapsed_ms(started)),
                        false,
                    )
                    .await?;
                    return Err(error);
                }
            };

        match decision {
            ToolPolicyDecision::Allow => {}
            ToolPolicyDecision::Deny => {
                let error = ToolExecutionError::new(ToolErrorCode::PolicyDenied, false);
                self.record_event(
                    audit_event(
                        &request.context,
                        &request.tool_id,
                        ToolAuditEventKind::Denied,
                        None,
                        Some(error.code()),
                        false,
                    ),
                    false,
                )
                .await?;
                return Err(error);
            }
            ToolPolicyDecision::RequireApproval if approval_context.is_none() => {
                let error = ToolExecutionError::new(ToolErrorCode::ApprovalRequired, false);
                self.record_event(
                    audit_event(
                        &request.context,
                        &request.tool_id,
                        ToolAuditEventKind::Denied,
                        None,
                        Some(error.code()),
                        false,
                    ),
                    false,
                )
                .await?;
                return Err(error);
            }
            ToolPolicyDecision::RequireApproval => {}
        }

        let _permit =
            match tokio::time::timeout_at(deadline, Arc::clone(&tool.semaphore).acquire_owned())
                .await
            {
                Ok(Ok(permit)) => permit,
                Ok(Err(_)) => {
                    let error =
                        ToolExecutionError::new(ToolErrorCode::ConcurrencyUnavailable, false);
                    self.record_failure(
                        &request.context,
                        &request.tool_id,
                        error.code(),
                        Some(elapsed_ms(started)),
                        false,
                    )
                    .await?;
                    return Err(error);
                }
                Err(_) => {
                    let error = ToolExecutionError::new(ToolErrorCode::DeadlineExceeded, false);
                    self.record_failure(
                        &request.context,
                        &request.tool_id,
                        error.code(),
                        Some(elapsed_ms(started)),
                        false,
                    )
                    .await?;
                    return Err(error);
                }
            };

        if let Some((store, approval_id, consumed_at_ms, input_sha256)) = approval_context {
            let consume = ConsumeToolApprovalRequest {
                approval_id,
                call_id: request.context.call_id.clone(),
                tool_id: request.tool_id.clone(),
                agent_id: request.context.agent_id.clone(),
                session_id: request.context.session_id.clone(),
                input_sha256,
                consumed_at_ms,
            };
            if consume.validate().is_err() {
                return Err(ToolExecutionError::new(
                    ToolErrorCode::InvalidInvocation,
                    false,
                ));
            }
            if let Err(error) = store.consume_approval(consume).await {
                let code = match error.code() {
                    ToolApprovalStoreErrorCode::Expired => ToolErrorCode::ApprovalExpired,
                    ToolApprovalStoreErrorCode::Rejected => ToolErrorCode::ApprovalRejected,
                    ToolApprovalStoreErrorCode::AlreadyConsumed => {
                        ToolErrorCode::ApprovalAlreadyConsumed
                    }
                    ToolApprovalStoreErrorCode::NotFound
                    | ToolApprovalStoreErrorCode::NotApproved
                    | ToolApprovalStoreErrorCode::BindingMismatch
                    | ToolApprovalStoreErrorCode::InvalidTransition => {
                        ToolErrorCode::ApprovalMismatch
                    }
                    ToolApprovalStoreErrorCode::StorageUnavailable => {
                        ToolErrorCode::ApprovalUnavailable
                    }
                };
                return Err(ToolExecutionError::new(code, false));
            }
        }

        self.record_event(
            audit_event(
                &request.context,
                &request.tool_id,
                ToolAuditEventKind::Started,
                Some(elapsed_ms(started)),
                None,
                true,
            ),
            false,
        )
        .await?;

        let mut in_flight = InFlightExecutionGuard::new(
            Arc::clone(&self.audit),
            audit_event(
                &request.context,
                &request.tool_id,
                ToolAuditEventKind::Interrupted,
                None,
                None,
                true,
            ),
        );

        let handler_result = tokio::time::timeout_at(
            deadline,
            tool.handler.execute(request.context.clone(), request.input),
        )
        .await;

        let output = match handler_result {
            Ok(Ok(output)) => output,
            Ok(Err(_)) => {
                let error = ToolExecutionError::new(ToolErrorCode::ExecutionFailed, true);
                self.record_failure(
                    &request.context,
                    &request.tool_id,
                    error.code(),
                    Some(elapsed_ms(started)),
                    true,
                )
                .await?;
                in_flight.complete();
                return Err(error);
            }
            Err(_) => {
                let error = ToolExecutionError::new(ToolErrorCode::DeadlineExceeded, true);
                // The handler future was cancelled by the deadline. Its external
                // effect may be uncertain, so Drop records Unknown rather than Failed.
                return Err(error);
            }
        };

        let output_bytes = serde_json::to_vec(&output)
            .map_err(|_| ToolExecutionError::new(ToolErrorCode::ExecutionFailed, true))?;
        if output_bytes.len() > tool.definition.max_output_bytes {
            let error = ToolExecutionError::new(ToolErrorCode::OutputTooLarge, true);
            // The handler returned, but its result cannot be safely retained.
            // Preserve an Unknown ledger state instead of allowing a blind replay.
            return Err(error);
        }

        let duration_ms = elapsed_ms(started);
        let completed_event = audit_event(
            &request.context,
            &request.tool_id,
            ToolAuditEventKind::Completed,
            Some(duration_ms),
            None,
            true,
        );
        if let Some(context) = checkpoint_context {
            let checkpointed_at_ms = completed_event.occurred_at_ms;
            let checkpoint = ToolResultCheckpoint {
                turn_id: context.turn_id,
                round_index: context.round_index,
                ordinal: context.ordinal,
                execution_call_id: request.context.call_id.clone(),
                result: ModelToolResult {
                    tool_call_id: context.model_tool_call_id,
                    name: context.model_tool_name,
                    content: String::from_utf8(output_bytes).map_err(|_| {
                        ToolExecutionError::new(ToolErrorCode::ExecutionFailed, true)
                    })?,
                },
                fencing_token: context.fencing_token,
                checkpointed_at_ms,
            };
            self.record_completed_with_checkpoint(completed_event, checkpoint)
                .await?;
        } else {
            self.record_event(completed_event, true).await?;
        }
        in_flight.complete();

        Ok(ToolExecutionResult {
            call_id: request.context.call_id,
            tool_id: request.tool_id,
            output,
            duration_ms,
        })
    }

    async fn record_completed_with_checkpoint(
        &self,
        event: ToolAuditEvent,
        checkpoint: ToolResultCheckpoint,
    ) -> std::result::Result<(), ToolExecutionError> {
        match tokio::time::timeout(
            AUDIT_WRITE_TIMEOUT,
            self.audit
                .record_completed_with_checkpoint(event, checkpoint),
        )
        .await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) | Err(_) => Err(ToolExecutionError::new(
                ToolErrorCode::AuditUnavailable,
                true,
            )),
        }
    }

    async fn record_failure(
        &self,
        context: &ToolExecutionContext,
        tool_id: &ToolId,
        code: ToolErrorCode,
        duration_ms: Option<u64>,
        execution_started: bool,
    ) -> std::result::Result<(), ToolExecutionError> {
        self.record_event(
            audit_event(
                context,
                tool_id,
                ToolAuditEventKind::Failed,
                duration_ms,
                Some(code),
                execution_started,
            ),
            execution_started,
        )
        .await
    }

    async fn record_event(
        &self,
        event: ToolAuditEvent,
        execution_started: bool,
    ) -> std::result::Result<(), ToolExecutionError> {
        event.validate_fence().map_err(|_| {
            ToolExecutionError::new(ToolErrorCode::InvalidInvocation, execution_started)
        })?;
        match tokio::time::timeout(AUDIT_WRITE_TIMEOUT, self.audit.record(event)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) | Err(_) => Err(ToolExecutionError::new(
                ToolErrorCode::AuditUnavailable,
                execution_started,
            )),
        }
    }
}

fn audit_event(
    context: &ToolExecutionContext,
    tool_id: &ToolId,
    kind: ToolAuditEventKind,
    duration_ms: Option<u64>,
    failure_code: Option<ToolErrorCode>,
    execution_started: bool,
) -> ToolAuditEvent {
    ToolAuditEvent {
        call_id: context.call_id.clone(),
        tool_id: tool_id.clone(),
        agent_id: context.agent_id.clone(),
        session_id: context.session_id.clone(),
        turn_id: context.turn_id.clone(),
        fencing_token: context.fencing_token,
        kind,
        occurred_at_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(u64::MAX as u128) as u64,
        duration_ms,
        failure_code,
        execution_started,
    }
}

/// Marks a durably Started handler as Unknown when its execution future
/// is dropped before a terminal audit event is persisted.
struct InFlightExecutionGuard {
    audit: Arc<dyn ToolAuditSink>,
    interrupted_event: Option<ToolAuditEvent>,
}

impl InFlightExecutionGuard {
    fn new(audit: Arc<dyn ToolAuditSink>, mut event: ToolAuditEvent) -> Self {
        event.kind = ToolAuditEventKind::Interrupted;
        Self {
            audit,
            interrupted_event: Some(event),
        }
    }

    fn complete(&mut self) {
        self.interrupted_event = None;
    }
}

impl Drop for InFlightExecutionGuard {
    fn drop(&mut self) {
        let Some(mut event) = self.interrupted_event.take() else {
            return;
        };
        event.occurred_at_ms = current_unix_time_ms();
        event.duration_ms = None;
        event.failure_code = None;
        event.execution_started = true;

        let audit = Arc::clone(&self.audit);
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = tokio::time::timeout(AUDIT_WRITE_TIMEOUT, audit.record(event)).await;
            });
        }
    }
}

fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().min(u64::MAX as u128) as u64
}

#[cfg(test)]
mod dispatcher_tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct ControlledTool {
        definition: ToolDefinition,
        calls: Arc<AtomicUsize>,
        active: Arc<AtomicUsize>,
        peak_active: Arc<AtomicUsize>,
        delay: Duration,
        output: Value,
        fail: bool,
    }

    struct ActiveGuard(Arc<AtomicUsize>);

    impl Drop for ActiveGuard {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl ToolHandler for ControlledTool {
        fn definition(&self) -> &ToolDefinition {
            &self.definition
        }

        async fn execute(&self, _context: ToolExecutionContext, _input: Value) -> Result<Value> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak_active.fetch_max(active, Ordering::SeqCst);
            let _guard = ActiveGuard(Arc::clone(&self.active));

            tokio::time::sleep(self.delay).await;
            if self.fail {
                bail!("private handler diagnostic must not escape");
            }
            Ok(self.output.clone())
        }
    }

    fn definition(id: &str) -> ToolDefinition {
        ToolDefinition {
            id: ToolId::new(id).expect("tool ID"),
            name: format!("{id} tool"),
            description: "Dispatcher test tool.".into(),
            input_schema: json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": { "query": { "type": "string" } },
                "required": ["query"],
                "additionalProperties": false
            }),
            execution_class: ToolExecutionClass::ReadOnly,
            timeout_ms: 2_000,
            max_input_bytes: 1_024,
            max_output_bytes: 1_024,
            max_concurrent_calls: 2,
        }
    }

    fn controlled_tool(
        definition: ToolDefinition,
        delay: Duration,
        output: Value,
        fail: bool,
    ) -> (Arc<dyn ToolHandler>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let active = Arc::new(AtomicUsize::new(0));
        let peak_active = Arc::new(AtomicUsize::new(0));
        let tool = ControlledTool {
            definition,
            calls: Arc::clone(&calls),
            active: Arc::clone(&active),
            peak_active: Arc::clone(&peak_active),
            delay,
            output,
            fail,
        };
        (Arc::new(tool), calls, peak_active)
    }

    fn context(call_id: &str) -> ToolExecutionContext {
        ToolExecutionContext {
            call_id: ToolCallId::new(call_id).expect("call ID"),
            agent_id: "agent-a".into(),
            session_id: None,
            turn_id: None,
            fencing_token: None,
        }
    }

    async fn wait_for_unknown_execution(
        audit: &InMemoryToolAuditSink,
        call_id: &str,
    ) -> ToolExecutionLedgerRecord {
        let call_id = ToolCallId::new(call_id).expect("valid call ID");
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if let Some(record) = audit
                    .lookup_execution(call_id.clone())
                    .await
                    .expect("lookup execution")
                {
                    if record.status == ToolExecutionLedgerStatus::Unknown {
                        return record;
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("interruption guard should persist an Unknown outcome")
    }

    fn request(tool_id: &str, call_id: &str) -> ToolExecutionRequest {
        ToolExecutionRequest {
            tool_id: ToolId::new(tool_id).expect("tool ID"),
            context: context(call_id),
            input: json!({"query": "Astra"}),
        }
    }

    struct StaticPolicy(ToolPolicyDecision);

    #[async_trait]
    impl ToolPolicy for StaticPolicy {
        async fn authorize(&self, _request: &ToolPolicyRequest) -> Result<ToolPolicyDecision> {
            Ok(self.0)
        }
    }

    struct FailingPolicy;

    #[async_trait]
    impl ToolPolicy for FailingPolicy {
        async fn authorize(&self, _request: &ToolPolicyRequest) -> Result<ToolPolicyDecision> {
            bail!("private policy diagnostic");
        }
    }

    struct FailingAudit;

    #[async_trait]
    impl ToolAuditSink for FailingAudit {
        async fn record(&self, _event: ToolAuditEvent) -> Result<()> {
            bail!("private audit diagnostic");
        }
    }

    struct FailOnCompletedAudit {
        events: Mutex<Vec<ToolAuditEvent>>,
    }

    #[async_trait]
    impl ToolAuditSink for FailOnCompletedAudit {
        async fn record(&self, event: ToolAuditEvent) -> Result<()> {
            if event.kind == ToolAuditEventKind::Completed {
                bail!("private audit completion diagnostic");
            }
            self.events.lock().await.push(event);
            Ok(())
        }
    }

    #[tokio::test]
    async fn default_deny_policy_never_invokes_handler() {
        let registry = ToolRegistry::new();
        let (handler, calls, _) = controlled_tool(
            definition("lookup"),
            Duration::ZERO,
            json!({"ok": true}),
            false,
        );
        registry.register(handler).await.expect("register tool");
        let audit = Arc::new(InMemoryToolAuditSink::new());
        let engine = ToolEngine::new(registry, Arc::new(DefaultDenyToolPolicy), audit.clone());

        let error = engine
            .execute(request("lookup", "call-deny"))
            .await
            .unwrap_err();
        assert_eq!(error.code(), ToolErrorCode::PolicyDenied);
        assert!(!error.execution_started());
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        let events = audit.events().await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, ToolAuditEventKind::Denied);
    }

    #[tokio::test]
    async fn allowlist_policy_executes_and_audits_successful_call() {
        let registry = ToolRegistry::new();
        let (handler, calls, _) = controlled_tool(
            definition("lookup"),
            Duration::ZERO,
            json!({"answer": 42}),
            false,
        );
        registry.register(handler).await.expect("register tool");
        let policy = ToolAllowlistPolicy::new([(
            "agent-a".to_owned(),
            ToolId::new("lookup").expect("tool ID"),
        )]);
        let audit = Arc::new(InMemoryToolAuditSink::new());
        let engine = ToolEngine::new(registry, Arc::new(policy), audit.clone());

        let result = engine
            .execute(request("lookup", "call-allow"))
            .await
            .unwrap();
        assert_eq!(result.output, json!({"answer": 42}));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(result.call_id.as_str(), "call-allow");

        let events = audit.events().await;
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].kind, ToolAuditEventKind::Started);
        assert_eq!(events[1].kind, ToolAuditEventKind::Completed);
        assert!(events.iter().all(|event| event.failure_code.is_none()));
    }

    #[tokio::test]
    async fn approval_required_never_executes_handler() {
        let registry = ToolRegistry::new();
        let (handler, calls, _) = controlled_tool(
            definition("write"),
            Duration::ZERO,
            json!({"done": true}),
            false,
        );
        registry.register(handler).await.expect("register tool");
        let audit = Arc::new(InMemoryToolAuditSink::new());
        let engine = ToolEngine::new(
            registry,
            Arc::new(StaticPolicy(ToolPolicyDecision::RequireApproval)),
            audit.clone(),
        );

        let error = engine
            .execute(request("write", "call-approval"))
            .await
            .unwrap_err();
        assert_eq!(error.code(), ToolErrorCode::ApprovalRequired);
        assert!(!error.execution_started());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            audit.events().await[0].failure_code,
            Some(ToolErrorCode::ApprovalRequired)
        );
    }

    #[tokio::test]
    async fn policy_errors_fail_closed_without_leaking_diagnostics() {
        let registry = ToolRegistry::new();
        let (handler, calls, _) = controlled_tool(
            definition("lookup"),
            Duration::ZERO,
            json!({"ok": true}),
            false,
        );
        registry.register(handler).await.expect("register tool");
        let audit = Arc::new(InMemoryToolAuditSink::new());
        let engine = ToolEngine::new(registry, Arc::new(FailingPolicy), audit.clone());

        let error = engine
            .execute(request("lookup", "call-policy-error"))
            .await
            .unwrap_err();
        assert_eq!(error.code(), ToolErrorCode::PolicyUnavailable);
        assert!(!error.execution_started());
        assert!(!error.to_string().contains("private"));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            audit.events().await[0].failure_code,
            Some(ToolErrorCode::PolicyUnavailable)
        );
    }

    #[tokio::test]
    async fn audit_start_failure_prevents_handler_execution() {
        let registry = ToolRegistry::new();
        let (handler, calls, _) = controlled_tool(
            definition("lookup"),
            Duration::ZERO,
            json!({"ok": true}),
            false,
        );
        registry.register(handler).await.expect("register tool");
        let policy = ToolAllowlistPolicy::new([(
            "agent-a".to_owned(),
            ToolId::new("lookup").expect("tool ID"),
        )]);
        let engine = ToolEngine::new(registry, Arc::new(policy), Arc::new(FailingAudit));

        let error = engine
            .execute(request("lookup", "call-audit-start"))
            .await
            .unwrap_err();
        assert_eq!(error.code(), ToolErrorCode::AuditUnavailable);
        assert!(!error.execution_started());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn output_limit_rejects_oversized_handler_result_and_marks_execution_unknown() {
        let registry = ToolRegistry::new();
        let mut tool_definition = definition("lookup");
        tool_definition.max_output_bytes = 16;
        let (handler, calls, _) = controlled_tool(
            tool_definition,
            Duration::ZERO,
            json!({"long": "this output is too large"}),
            false,
        );
        registry.register(handler).await.expect("register tool");
        let policy = ToolAllowlistPolicy::new([(
            "agent-a".to_owned(),
            ToolId::new("lookup").expect("tool ID"),
        )]);
        let audit = Arc::new(InMemoryToolAuditSink::new());
        let engine = ToolEngine::new(registry, Arc::new(policy), audit.clone());

        let error = engine
            .execute(request("lookup", "call-output-limit"))
            .await
            .unwrap_err();
        assert_eq!(error.code(), ToolErrorCode::OutputTooLarge);
        assert!(error.execution_started());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let record = wait_for_unknown_execution(&audit, "call-output-limit").await;
        assert_eq!(record.status, ToolExecutionLedgerStatus::Unknown);
        assert!(record.failure_code.is_none());
    }

    #[tokio::test]
    async fn handler_timeout_marks_execution_unknown_and_reports_possible_side_effect() {
        let registry = ToolRegistry::new();
        let mut tool_definition = definition("slow");
        tool_definition.timeout_ms = 20;
        let (handler, calls, _) = controlled_tool(
            tool_definition,
            Duration::from_millis(100),
            json!({"ok": true}),
            false,
        );
        registry.register(handler).await.expect("register tool");
        let policy = ToolAllowlistPolicy::new([(
            "agent-a".to_owned(),
            ToolId::new("slow").expect("tool ID"),
        )]);
        let audit = Arc::new(InMemoryToolAuditSink::new());
        let engine = ToolEngine::new(registry, Arc::new(policy), audit.clone());

        let error = engine
            .execute(request("slow", "call-timeout"))
            .await
            .unwrap_err();
        assert_eq!(error.code(), ToolErrorCode::DeadlineExceeded);
        assert!(error.execution_started());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let record = wait_for_unknown_execution(&audit, "call-timeout").await;
        assert_eq!(record.status, ToolExecutionLedgerStatus::Unknown);
        assert!(record.failure_code.is_none());
    }

    #[tokio::test]
    async fn caller_cancellation_marks_started_execution_unknown_without_false_completion() {
        let registry = ToolRegistry::new();
        let (handler, calls, _) = controlled_tool(
            definition("slow"),
            Duration::from_secs(5),
            json!({"ok": true}),
            false,
        );
        registry.register(handler).await.expect("register tool");
        let policy = ToolAllowlistPolicy::new([(
            "agent-a".to_owned(),
            ToolId::new("slow").expect("tool ID"),
        )]);
        let audit = Arc::new(InMemoryToolAuditSink::new());
        let engine = Arc::new(ToolEngine::new(registry, Arc::new(policy), audit.clone()));

        let task_engine = Arc::clone(&engine);
        let task =
            tokio::spawn(async move { task_engine.execute(request("slow", "call-cancel")).await });

        tokio::time::timeout(Duration::from_secs(1), async {
            while calls.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("handler should start before cancellation");

        task.abort();
        assert!(task
            .await
            .expect_err("task should be cancelled")
            .is_cancelled());

        let record = wait_for_unknown_execution(&audit, "call-cancel").await;
        assert_eq!(record.status, ToolExecutionLedgerStatus::Unknown);

        let events = audit.events().await;
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].kind, ToolAuditEventKind::Started);
        assert_eq!(events[1].kind, ToolAuditEventKind::Interrupted);
        assert!(events[1].failure_code.is_none());
    }

    #[tokio::test]
    async fn handler_errors_are_normalized_and_not_exposed() {
        let registry = ToolRegistry::new();
        let (handler, calls, _) =
            controlled_tool(definition("broken"), Duration::ZERO, json!(null), true);
        registry.register(handler).await.expect("register tool");
        let policy = ToolAllowlistPolicy::new([(
            "agent-a".to_owned(),
            ToolId::new("broken").expect("tool ID"),
        )]);
        let audit = Arc::new(InMemoryToolAuditSink::new());
        let engine = ToolEngine::new(registry, Arc::new(policy), audit.clone());

        let error = engine
            .execute(request("broken", "call-handler-error"))
            .await
            .unwrap_err();
        assert_eq!(error.code(), ToolErrorCode::ExecutionFailed);
        assert!(error.execution_started());
        assert!(!error.to_string().contains("private handler diagnostic"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            audit.events().await.last().unwrap().failure_code,
            Some(ToolErrorCode::ExecutionFailed)
        );
    }

    #[tokio::test]
    async fn concurrency_permit_limits_parallel_handler_execution() {
        let registry = ToolRegistry::new();
        let mut tool_definition = definition("serial");
        tool_definition.max_concurrent_calls = 1;
        let (handler, calls, peak) = controlled_tool(
            tool_definition,
            Duration::from_millis(30),
            json!({"ok": true}),
            false,
        );
        registry.register(handler).await.expect("register tool");
        let policy = Arc::new(ToolAllowlistPolicy::new([(
            "agent-a".to_owned(),
            ToolId::new("serial").expect("tool ID"),
        )]));
        let engine = Arc::new(ToolEngine::new(
            registry,
            policy,
            Arc::new(InMemoryToolAuditSink::new()),
        ));

        let first_engine = Arc::clone(&engine);
        let second_engine = Arc::clone(&engine);
        let (first, second) = tokio::join!(
            async move { first_engine.execute(request("serial", "call-one")).await },
            async move { second_engine.execute(request("serial", "call-two")).await }
        );

        assert!(first.is_ok());
        assert!(second.is_ok());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(peak.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn audit_completion_failure_marks_execution_as_started() {
        let registry = ToolRegistry::new();
        let (handler, calls, _) = controlled_tool(
            definition("write"),
            Duration::ZERO,
            json!({"done": true}),
            false,
        );
        registry.register(handler).await.expect("register tool");
        let policy = ToolAllowlistPolicy::new([(
            "agent-a".to_owned(),
            ToolId::new("write").expect("tool ID"),
        )]);
        let audit = Arc::new(FailOnCompletedAudit {
            events: Mutex::new(Vec::new()),
        });
        let engine = ToolEngine::new(registry, Arc::new(policy), audit.clone());

        let error = engine
            .execute(request("write", "call-audit-complete"))
            .await
            .unwrap_err();
        assert_eq!(error.code(), ToolErrorCode::AuditUnavailable);
        assert!(error.execution_started());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let events = audit.events.lock().await.clone();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, ToolAuditEventKind::Started);
    }

    #[tokio::test]
    async fn unknown_tool_is_rejected_before_policy_or_handler_execution() {
        let registry = ToolRegistry::new();
        let audit = Arc::new(InMemoryToolAuditSink::new());
        let engine = ToolEngine::new(registry, Arc::new(DefaultDenyToolPolicy), audit.clone());

        let error = engine
            .execute(request("missing", "call-missing"))
            .await
            .unwrap_err();
        assert_eq!(error.code(), ToolErrorCode::ToolNotFound);
        assert!(!error.execution_started());
        assert!(audit.events().await.is_empty());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct MockTool {
        definition: ToolDefinition,
    }

    #[async_trait]
    impl ToolHandler for MockTool {
        fn definition(&self) -> &ToolDefinition {
            &self.definition
        }

        async fn execute(&self, _context: ToolExecutionContext, input: Value) -> Result<Value> {
            Ok(input)
        }
    }

    fn definition(id: &str) -> ToolDefinition {
        ToolDefinition {
            id: ToolId::new(id).expect("valid tool ID"),
            name: format!("{id} tool"),
            description: "A test-only tool.".into(),
            input_schema: json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": {
                    "query": { "type": "string", "minLength": 1 }
                },
                "required": ["query"],
                "additionalProperties": false
            }),
            execution_class: ToolExecutionClass::ReadOnly,
            timeout_ms: 5_000,
            max_input_bytes: 1_024,
            max_output_bytes: 1_024,
            max_concurrent_calls: 2,
        }
    }

    fn handler(id: &str) -> Arc<dyn ToolHandler> {
        Arc::new(MockTool {
            definition: definition(id),
        })
    }

    #[test]
    fn approval_input_hash_is_canonical_and_binds_exact_arguments() {
        let first = json!({
            "amount": 25,
            "metadata": {
                "invoice": "INV-42",
                "currency": "USD"
            }
        });
        let reordered = json!({
            "metadata": {
                "currency": "USD",
                "invoice": "INV-42"
            },
            "amount": 25
        });
        let changed = json!({
            "metadata": {
                "invoice": "INV-42",
                "currency": "USD"
            },
            "amount": 26
        });

        let first_hash = tool_input_sha256(&first).unwrap();
        assert_eq!(first_hash, tool_input_sha256(&reordered).unwrap());
        assert_ne!(first_hash, tool_input_sha256(&changed).unwrap());
        assert_eq!(first_hash.len(), 64);
        assert!(tool_input_sha256(&json!([25])).is_err());
    }

    #[test]
    fn validates_tool_and_call_identifiers() {
        assert!(ToolId::new("web.search").is_ok());
        assert!(ToolCallId::new("call_01-abc").is_ok());
        assert!(ToolId::new("").is_err());
        assert!(ToolId::new("two words").is_err());
        assert!(ToolId::new("tool\nname").is_err());
        assert!(ToolCallId::new("a".repeat(MAX_TOOL_IDENTIFIER_BYTES + 1)).is_err());
    }

    #[test]
    fn validates_tool_definition_and_schema() {
        assert!(definition("search").validate().is_ok());

        let mut invalid = definition("invalid");
        invalid.name = "  ".into();
        assert!(invalid.validate().is_err());

        let mut invalid = definition("invalid");
        invalid.timeout_ms = 0;
        assert!(invalid.validate().is_err());

        let mut invalid = definition("invalid");
        invalid.max_concurrent_calls = 0;
        assert!(invalid.validate().is_err());

        let mut invalid = definition("invalid");
        invalid.input_schema = json!({ "type": "array" });
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn rejects_invalid_json_schema_documents() {
        let mut invalid = definition("invalid");
        invalid.input_schema = json!({
            "type": "object",
            "required": "query"
        });
        assert!(invalid.validate().is_err());

        let mut invalid = definition("invalid");
        invalid.input_schema = json!({
            "type": "object",
            "properties": {
                "query": { "type": "not-a-json-type" }
            }
        });
        assert!(invalid.validate().is_err());
    }

    #[tokio::test]
    async fn supports_local_json_schema_definitions() {
        let mut tool = definition("search");
        tool.input_schema = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "properties": {
                "count": { "$ref": "#/$defs/positiveInteger" }
            },
            "required": ["count"],
            "additionalProperties": false,
            "$defs": {
                "positiveInteger": {
                    "type": "integer",
                    "minimum": 1
                }
            }
        });

        let registry = ToolRegistry::new();
        registry
            .register(Arc::new(MockTool { definition: tool }))
            .await
            .expect("register schema with local reference");

        let id = ToolId::new("search").expect("tool ID");
        assert!(registry
            .validate_input(&id, &json!({"count": 3}))
            .await
            .is_ok());
        assert!(registry
            .validate_input(&id, &json!({"count": 0}))
            .await
            .is_err());
    }

    #[test]
    fn rejects_external_schema_references() {
        let mut tool = definition("unsafe");
        tool.input_schema = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "$ref": "file:///etc/passwd"
        });
        assert!(tool.validate().is_err());

        tool.input_schema = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "$ref": "https://example.invalid/remote-schema.json"
        });
        assert!(tool.validate().is_err());
    }

    #[tokio::test]
    async fn registers_and_lists_tool_definitions_in_stable_order() {
        let registry = ToolRegistry::new();
        registry
            .register(handler("zeta"))
            .await
            .expect("register zeta");
        registry
            .register(handler("alpha"))
            .await
            .expect("register alpha");

        let definitions = registry.list_definitions().await;
        assert_eq!(definitions.len(), 2);
        assert_eq!(definitions[0].id.as_str(), "alpha");
        assert_eq!(definitions[1].id.as_str(), "zeta");
        assert_eq!(registry.len().await, 2);
        assert!(!registry.is_empty().await);
    }

    #[tokio::test]
    async fn rejects_duplicate_tool_registration_without_overwriting() {
        let registry = ToolRegistry::new();
        registry
            .register(handler("search"))
            .await
            .expect("first registration");

        let mut replacement = definition("search");
        replacement.description = "Replacement definition.".into();
        assert!(registry
            .register(Arc::new(MockTool {
                definition: replacement
            }))
            .await
            .is_err());

        let registered = registry
            .get_definition(&ToolId::new("search").expect("tool ID"))
            .await
            .expect("registered definition");
        assert_eq!(registered.description, "A test-only tool.");
        assert_eq!(registry.len().await, 1);
    }

    #[tokio::test]
    async fn validates_input_before_any_handler_execution_path() {
        let registry = ToolRegistry::new();
        registry
            .register(handler("search"))
            .await
            .expect("register tool");
        let id = ToolId::new("search").expect("tool ID");

        assert!(registry
            .validate_input(&id, &json!({"query": "Astra"}))
            .await
            .is_ok());
        assert!(registry
            .validate_input(&id, &json!({"query": ""}))
            .await
            .is_err());
        assert!(registry.validate_input(&id, &json!({})).await.is_err());
        assert!(registry
            .validate_input(&id, &json!({"query": "Astra", "extra": true}))
            .await
            .is_err());
        assert!(registry
            .validate_input(&id, &json!(["not", "an", "object"]))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn enforces_input_byte_limit() {
        let registry = ToolRegistry::new();
        let mut tool = definition("search");
        tool.max_input_bytes = 16;
        registry
            .register(Arc::new(MockTool { definition: tool }))
            .await
            .expect("register tool");

        let id = ToolId::new("search").expect("tool ID");
        assert!(registry
            .validate_input(&id, &json!({"query": "x"}))
            .await
            .is_ok());
        assert!(registry
            .validate_input(&id, &json!({"query": "this is too long"}))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn rejects_unknown_tool_input_validation() {
        let registry = ToolRegistry::new();
        let unknown = ToolId::new("missing").expect("tool ID");
        assert!(registry
            .validate_input(&unknown, &json!({"query": "Astra"}))
            .await
            .is_err());
        assert!(registry.get_definition(&unknown).await.is_none());
    }

    #[tokio::test]
    async fn concurrent_duplicate_registration_allows_only_one_handler() {
        let registry = ToolRegistry::new();
        let (left, right) = tokio::join!(
            registry.register(handler("search")),
            registry.register(handler("search"))
        );

        assert_ne!(left.is_ok(), right.is_ok());
        assert_eq!(registry.len().await, 1);
    }
}
