//! Native single-agent execution foundation.
//!
//! This module owns agent profiles, provider contracts, registration, and the
//! first execution path. It deliberately does not implement tool execution,
//! durable sessions, memory, or multi-agent orchestration yet.

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use futures_core::Stream;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;

/// Stable identifier for an agent profile.
pub type AgentId = String;

/// Provider and model selection for an agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelRoute {
    pub provider: String,
    pub model: String,
}

/// Generation settings shared across providers.
///
/// Provider adapters are responsible for mapping these neutral settings to
/// provider-specific request fields and validating provider-specific limits.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GenerationConfig {
    pub temperature: Option<f32>,
    pub max_output_tokens: u32,
}

impl Default for GenerationConfig {
    fn default() -> Self {
        Self {
            temperature: None,
            max_output_tokens: 1024,
        }
    }
}

/// Declarative identity and execution policy for one agent.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentProfile {
    pub id: AgentId,
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub system_prompt: String,
    pub model: ModelRoute,
    #[serde(default)]
    pub generation: GenerationConfig,
    #[serde(default = "default_timeout_seconds")]
    pub timeout_seconds: u64,
}

fn default_timeout_seconds() -> u64 {
    120
}

impl AgentProfile {
    /// Load and validate a profile from a TOML file.
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let display_path = path.display();
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read agent profile {display_path}"))?;
        let profile: Self = toml::from_str(&raw)
            .with_context(|| format!("failed to parse agent profile {display_path}"))?;
        profile.validate()?;
        Ok(profile)
    }

    /// Validate fields that are independent of a concrete model provider.
    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty() {
            bail!("agent.id must not be empty");
        }
        if self.name.trim().is_empty() {
            bail!("agent.name must not be empty");
        }
        if self.system_prompt.trim().is_empty() {
            bail!("agent.system_prompt must not be empty");
        }
        if self.model.provider.trim().is_empty() {
            bail!("agent.model.provider must not be empty");
        }
        if self.model.model.trim().is_empty() {
            bail!("agent.model.model must not be empty");
        }
        if self.timeout_seconds == 0 {
            bail!("agent.timeout_seconds must be greater than zero");
        }
        if self.generation.max_output_tokens == 0 {
            bail!("agent.generation.max_output_tokens must be greater than zero");
        }
        if self
            .generation
            .temperature
            .is_some_and(|temperature| !temperature.is_finite())
        {
            bail!("agent.generation.temperature must be a finite number");
        }

        Ok(())
    }
}

/// Conversation role passed through the provider-neutral interface.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageRole {
    System,
    User,
    Assistant,
}

/// One provider-neutral chat message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelMessage {
    pub role: MessageRole,
    pub content: String,
}

/// One provider-neutral function definition exposed to a model.
#[derive(Debug, Clone, PartialEq)]
pub struct ModelToolDefinition {
    /// Provider-facing function name. The Tool Use service creates stable,
    /// protocol-safe aliases and maps them back to registered ToolIds.
    pub name: String,
    pub description: String,
    pub parameters: Value,
}

/// One function call returned by a model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelToolCall {
    pub id: String,
    pub name: String,
    pub arguments: Value,
}

/// One normalized result sent back to the model for a previous tool call.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelToolResult {
    pub tool_call_id: String,
    pub name: String,
    pub content: String,
}

/// Assistant tool-call message and its corresponding tool results.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelToolExchange {
    pub assistant_content: String,
    pub tool_calls: Vec<ModelToolCall>,
    pub results: Vec<ModelToolResult>,
}

/// One non-streaming generation request.
#[derive(Debug, Clone)]
pub struct ModelRequest {
    pub model: String,
    pub messages: Vec<ModelMessage>,
    pub temperature: Option<f32>,
    pub max_output_tokens: u32,
    /// Tools offered to the model for this generation.
    pub tools: Vec<ModelToolDefinition>,
    /// Completed assistant-tool-result exchanges from earlier loop iterations.
    pub tool_exchanges: Vec<ModelToolExchange>,
}

/// Why a model stopped generating.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinishReason {
    Stop,
    Length,
    ContentFilter,
    Other,
}

/// Optional token accounting returned by a provider.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
}

/// Provider-neutral generation response.
#[derive(Debug, Clone)]
pub struct ModelResponse {
    /// Assistant text. It may be empty when the response contains tool calls.
    pub content: String,
    pub finish_reason: FinishReason,
    pub usage: Option<TokenUsage>,
    pub tool_calls: Vec<ModelToolCall>,
}

/// One incremental function-call fragment emitted during a model stream.
///
/// Providers may split the call ID, function name, and JSON arguments across
/// multiple events. The orchestrator must assemble and validate the complete
/// call before dispatching any native tool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelToolCallDelta {
    pub index: u32,
    pub id: Option<String>,
    pub name: Option<String>,
    pub arguments_delta: String,
}

/// One normalized event emitted during a streaming model generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelStreamEvent {
    /// A new piece of assistant text.
    TextDelta(String),
    /// One fragment of a provider function call; never dispatch this fragment directly.
    ToolCallDelta(ModelToolCallDelta),
    /// The provider has completed the generation.
    Completed {
        finish_reason: FinishReason,
        usage: Option<TokenUsage>,
    },
}

/// Owned, provider-neutral stream of generation events.
pub type ModelEventStream = Pin<Box<dyn Stream<Item = Result<ModelStreamEvent>> + Send + 'static>>;

/// Contract implemented by Astra-owned provider adapters.
///
/// Implementations must not retain request content longer than required and
/// must avoid logging prompts, credentials, or model responses by default.
#[async_trait]
pub trait ModelProvider: Send + Sync {
    /// Stable provider key used by ModelRoute.provider.
    fn provider_id(&self) -> &str;

    /// Generate one assistant response.
    ///
    /// Dropping this future (for example, when the engine timeout expires)
    /// cancels the caller's wait. Adapters should propagate cancellation to
    /// their underlying HTTP request where their transport permits it.
    async fn generate(&self, request: ModelRequest) -> Result<ModelResponse>;

    /// Start a streaming generation.
    ///
    /// Providers that do not support streaming may keep this default method.
    /// The returned stream owns its transport state and can be cancelled by
    /// dropping it.
    async fn stream(&self, _request: ModelRequest) -> Result<ModelEventStream> {
        bail!(
            "provider '{}' does not support streaming",
            self.provider_id()
        );
    }
}

/// Input to one agent execution.
#[derive(Debug, Clone)]
pub struct AgentRunRequest {
    pub agent_id: AgentId,
    pub input: String,
}

/// Input to one execution with a bounded, already-completed conversation history.
/// History must contain complete user/assistant pairs; the engine always supplies
/// the registered profile's system prompt and appends the current user input last.
#[derive(Debug, Clone)]
pub struct AgentRunHistoryRequest {
    pub agent_id: AgentId,
    pub history: Vec<ModelMessage>,
    pub input: String,
}

impl AgentRunHistoryRequest {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.input.trim().is_empty() {
            bail!("agent input must not be empty");
        }
        if self.history.len() % 2 != 0 {
            bail!("agent history must contain complete user/assistant pairs");
        }
        for pair in self.history.chunks_exact(2) {
            if pair[0].role != MessageRole::User || pair[1].role != MessageRole::Assistant {
                bail!("agent history must alternate user and assistant messages");
            }
            if pair.iter().any(|message| message.content.trim().is_empty()) {
                bail!("agent history messages must not be empty");
            }
        }
        Ok(())
    }
}

/// Result of one agent execution cycle.
#[derive(Debug, Clone)]
pub struct AgentRunResult {
    pub agent_id: AgentId,
    pub provider: String,
    pub model: String,
    pub output: String,
    pub finish_reason: FinishReason,
    pub usage: Option<TokenUsage>,
    pub duration_ms: u64,
}

pub(crate) struct AgentToolModelStep {
    pub execution: AgentRunResult,
    pub tool_calls: Vec<ModelToolCall>,
}

/// In-memory registry and execution engine.
///
/// Registry locks are held only while cloning the selected profile/provider;
/// no registry lock is held across a provider network call.
#[derive(Clone, Default)]
pub struct AgentEngine {
    profiles: Arc<RwLock<BTreeMap<AgentId, Arc<AgentProfile>>>>,
    providers: Arc<RwLock<BTreeMap<String, Arc<dyn ModelProvider>>>>,
}

impl AgentEngine {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a provider adapter. Duplicate provider IDs are rejected.
    pub async fn register_provider(&self, provider: Arc<dyn ModelProvider>) -> Result<()> {
        let provider_id = provider.provider_id().trim().to_owned();
        if provider_id.is_empty() {
            bail!("provider_id must not be empty");
        }

        let mut providers = self.providers.write().await;
        if providers.contains_key(&provider_id) {
            bail!("provider '{provider_id}' is already registered");
        }

        providers.insert(provider_id, provider);
        Ok(())
    }

    /// Register an immutable profile. Duplicate agent IDs are rejected.
    pub async fn register_agent(&self, profile: AgentProfile) -> Result<()> {
        profile.validate()?;
        let agent_id = profile.id.clone();

        let mut profiles = self.profiles.write().await;
        if profiles.contains_key(&agent_id) {
            bail!("agent '{agent_id}' is already registered");
        }

        profiles.insert(agent_id, Arc::new(profile));
        Ok(())
    }

    async fn resolve_agent(
        &self,
        agent_id: &str,
    ) -> Result<(Arc<AgentProfile>, Arc<dyn ModelProvider>)> {
        let profile = {
            let profiles = self.profiles.read().await;
            profiles
                .get(agent_id)
                .cloned()
                .with_context(|| format!("agent '{agent_id}' is not registered"))?
        };

        let provider = {
            let providers = self.providers.read().await;
            providers
                .get(&profile.model.provider)
                .cloned()
                .with_context(|| {
                    format!(
                        "provider '{}' required by agent '{}' is not registered",
                        profile.model.provider, profile.id
                    )
                })?
        };

        Ok((profile, provider))
    }

    /// Return the provider-neutral model route for a registered, ready agent.
    pub async fn agent_model_route(&self, agent_id: &str) -> Result<ModelRoute> {
        self.resolve_agent(agent_id)
            .await
            .map(|(profile, _)| profile.model.clone())
    }

    /// Verify that both the agent profile and its configured provider are registered.
    pub async fn ensure_agent_ready(&self, agent_id: &str) -> Result<()> {
        self.resolve_agent(agent_id).await.map(|_| ())
    }

    /// Return the registered profile's execution timeout.
    pub async fn agent_timeout_seconds(&self, agent_id: &str) -> Result<u64> {
        self.resolve_agent(agent_id)
            .await
            .map(|(profile, _)| profile.timeout_seconds)
    }

    /// Execute one non-streaming model step with provider-neutral tool context.
    ///
    /// This is crate-visible so the bounded Tool Use orchestrator can own the
    /// model/tool/model loop while AgentEngine remains the provider boundary.
    pub(crate) async fn run_tool_model_step(
        &self,
        request: AgentRunHistoryRequest,
        tools: Vec<ModelToolDefinition>,
        tool_exchanges: Vec<ModelToolExchange>,
        system_context: Option<&str>,
    ) -> Result<AgentToolModelStep> {
        request.validate()?;
        let (profile, provider) = self.resolve_agent(&request.agent_id).await?;
        let provider_id = provider.provider_id().to_owned();
        let model = profile.model.model.clone();
        let mut model_request = Self::build_model_request(&profile, request.input);
        Self::append_system_context(&mut model_request, system_context.as_deref());
        if !request.history.is_empty() {
            let current_input = model_request
                .messages
                .pop()
                .context("agent request is missing its current user message")?;
            model_request.messages.extend(request.history);
            model_request.messages.push(current_input);
        }
        model_request.tools = tools;
        model_request.tool_exchanges = tool_exchanges;

        let started = Instant::now();
        let response = tokio::time::timeout(
            Duration::from_secs(profile.timeout_seconds),
            provider.generate(model_request),
        )
        .await
        .with_context(|| {
            format!(
                "agent '{}' exceeded its {} second execution timeout",
                profile.id, profile.timeout_seconds
            )
        })??;
        let duration_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;

        Ok(AgentToolModelStep {
            execution: AgentRunResult {
                agent_id: profile.id.clone(),
                provider: provider_id,
                model,
                output: response.content,
                finish_reason: response.finish_reason,
                usage: response.usage,
                duration_ms,
            },
            tool_calls: response.tool_calls,
        })
    }

    fn build_model_request(profile: &AgentProfile, input: String) -> ModelRequest {
        ModelRequest {
            model: profile.model.model.clone(),
            messages: vec![
                ModelMessage {
                    role: MessageRole::System,
                    content: profile.system_prompt.clone(),
                },
                ModelMessage {
                    role: MessageRole::User,
                    content: input,
                },
            ],
            temperature: profile.generation.temperature,
            max_output_tokens: profile.generation.max_output_tokens,
            tools: Vec::new(),
            tool_exchanges: Vec::new(),
        }
    }

    fn append_system_context(model_request: &mut ModelRequest, system_context: Option<&str>) {
        let Some(context) = system_context.filter(|value| !value.trim().is_empty()) else {
            return;
        };
        model_request.messages.insert(
            1,
            ModelMessage {
                role: MessageRole::System,
                content: context.to_owned(),
            },
        );
    }

    /// Execute one user input and collect the complete assistant response.
    pub async fn run(&self, request: AgentRunRequest) -> Result<AgentRunResult> {
        self.run_with_history(AgentRunHistoryRequest {
            agent_id: request.agent_id,
            history: Vec::new(),
            input: request.input,
        })
        .await
    }

    /// Execute with completed conversation history and collect the full response.
    pub async fn run_with_history(
        &self,
        request: AgentRunHistoryRequest,
    ) -> Result<AgentRunResult> {
        self.run_with_history_and_system_context(request, None)
            .await
    }

    /// Execute with an optional trusted host-supplied system context.
    pub async fn run_with_history_and_system_context(
        &self,
        request: AgentRunHistoryRequest,
        system_context: Option<String>,
    ) -> Result<AgentRunResult> {
        request.validate()?;

        let (profile, provider) = self.resolve_agent(&request.agent_id).await?;
        let provider_id = provider.provider_id().to_owned();
        let model = profile.model.model.clone();
        let mut model_request = Self::build_model_request(&profile, request.input);
        Self::append_system_context(&mut model_request, system_context.as_deref());
        if !request.history.is_empty() {
            let current_input = model_request
                .messages
                .pop()
                .context("agent request is missing its current user message")?;
            model_request.messages.extend(request.history);
            model_request.messages.push(current_input);
        }

        let started = Instant::now();
        let response = tokio::time::timeout(
            Duration::from_secs(profile.timeout_seconds),
            provider.generate(model_request),
        )
        .await
        .with_context(|| {
            format!(
                "agent '{}' exceeded its {} second execution timeout",
                profile.id, profile.timeout_seconds
            )
        })??;

        let duration_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;

        Ok(AgentRunResult {
            agent_id: profile.id.clone(),
            provider: provider_id,
            model,
            output: response.content,
            finish_reason: response.finish_reason,
            usage: response.usage,
            duration_ms,
        })
    }

    /// Start a streaming execution for an agent.
    ///
    /// The profile timeout covers both connection setup and consumption of the
    /// complete stream. Dropping the returned stream cancels the provider stream.
    pub async fn run_stream(&self, request: AgentRunRequest) -> Result<ModelEventStream> {
        self.run_stream_with_history(AgentRunHistoryRequest {
            agent_id: request.agent_id,
            history: Vec::new(),
            input: request.input,
        })
        .await
    }

    /// Start a streaming execution with completed conversation history.
    ///
    /// The registered system prompt is first, followed by historical user/assistant
    /// pairs and the current user input exactly once.
    pub async fn run_stream_with_history(
        &self,
        request: AgentRunHistoryRequest,
    ) -> Result<ModelEventStream> {
        self.run_stream_with_history_and_system_context(request, None)
            .await
    }

    /// Stream an execution with an optional trusted host-supplied system context.
    pub async fn run_stream_with_history_and_system_context(
        &self,
        request: AgentRunHistoryRequest,
        system_context: Option<String>,
    ) -> Result<ModelEventStream> {
        request.validate()?;

        let (profile, provider) = self.resolve_agent(&request.agent_id).await?;
        let timeout_seconds = profile.timeout_seconds;
        let timeout_message = format!(
            "agent '{}' exceeded its {} second execution timeout",
            profile.id, timeout_seconds
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_seconds);
        let mut model_request = Self::build_model_request(&profile, request.input);
        Self::append_system_context(&mut model_request, system_context.as_deref());
        if !request.history.is_empty() {
            let current_input = model_request
                .messages
                .pop()
                .context("agent request is missing its current user message")?;
            model_request.messages.extend(request.history);
            model_request.messages.push(current_input);
        }

        let provider_stream = tokio::time::timeout_at(deadline, provider.stream(model_request))
            .await
            .with_context(|| timeout_message.clone())??;

        let timed_stream = async_stream::try_stream! {
            let mut events = provider_stream;
            loop {
                let next = tokio::time::timeout_at(deadline, events.next())
                    .await
                    .with_context(|| timeout_message.clone())?;

                match next {
                    Some(event) => {
                        yield event?;
                    }
                    None => break,
                }
            }
        };

        Ok(Box::pin(timed_stream))
    }

    /// Start one streaming model step with bounded-tool orchestration context.
    ///
    /// Tool-call fragments are emitted by the provider stream but are not
    /// executed here. The orchestrator must wait for Completed and validate
    /// the fully assembled calls before dispatch.
    pub(crate) async fn run_tool_model_stream_step(
        &self,
        request: AgentRunHistoryRequest,
        tools: Vec<ModelToolDefinition>,
        tool_exchanges: Vec<ModelToolExchange>,
        system_context: Option<&str>,
    ) -> Result<ModelEventStream> {
        request.validate()?;
        let (profile, provider) = self.resolve_agent(&request.agent_id).await?;
        let timeout_seconds = profile.timeout_seconds;
        let timeout_message = format!(
            "agent '{}' exceeded its {} second execution timeout",
            profile.id, timeout_seconds
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_seconds);
        let mut model_request = Self::build_model_request(&profile, request.input);
        Self::append_system_context(&mut model_request, system_context.as_deref());
        if !request.history.is_empty() {
            let current_input = model_request
                .messages
                .pop()
                .context("agent request is missing its current user message")?;
            model_request.messages.extend(request.history);
            model_request.messages.push(current_input);
        }
        model_request.tools = tools;
        model_request.tool_exchanges = tool_exchanges;

        let provider_stream = tokio::time::timeout_at(deadline, provider.stream(model_request))
            .await
            .with_context(|| timeout_message.clone())??;
        let timed_stream = async_stream::try_stream! {
            let mut events = provider_stream;
            loop {
                let next = tokio::time::timeout_at(deadline, events.next())
                    .await
                    .with_context(|| timeout_message.clone())?;
                match next {
                    Some(event) => {
                        let event = event?;
                        let terminal = matches!(event, ModelStreamEvent::Completed { .. });
                        yield event;
                        if terminal {
                            break;
                        }
                    }
                    None => break,
                }
            }
        };
        Ok(Box::pin(timed_stream))
    }

    pub async fn agent_count(&self) -> usize {
        self.profiles.read().await.len()
    }

    pub async fn provider_count(&self) -> usize {
        self.providers.read().await.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;
    use tokio::sync::Mutex;

    struct MockProvider {
        requests: Mutex<Vec<ModelRequest>>,
    }

    #[async_trait]
    impl ModelProvider for MockProvider {
        fn provider_id(&self) -> &str {
            "mock"
        }

        async fn generate(&self, request: ModelRequest) -> Result<ModelResponse> {
            self.requests.lock().await.push(request);
            Ok(ModelResponse {
                content: "Astra test response".into(),
                finish_reason: FinishReason::Stop,
                usage: Some(TokenUsage {
                    input_tokens: 12,
                    output_tokens: 5,
                }),
                tool_calls: Vec::new(),
            })
        }
    }

    fn test_profile() -> AgentProfile {
        AgentProfile {
            id: "assistant".into(),
            name: "Assistant".into(),
            description: "Test agent".into(),
            system_prompt: "You are a helpful test agent.".into(),
            model: ModelRoute {
                provider: "mock".into(),
                model: "mock-model".into(),
            },
            generation: GenerationConfig {
                temperature: Some(0.2),
                max_output_tokens: 256,
            },
            timeout_seconds: 5,
        }
    }

    #[tokio::test]
    async fn registers_and_executes_agent_through_provider_contract() {
        let engine = AgentEngine::new();
        let provider = Arc::new(MockProvider {
            requests: Mutex::new(Vec::new()),
        });

        engine.register_provider(provider.clone()).await.unwrap();
        engine.register_agent(test_profile()).await.unwrap();

        let result = engine
            .run(AgentRunRequest {
                agent_id: "assistant".into(),
                input: "Hello Astra".into(),
            })
            .await
            .unwrap();

        assert_eq!(result.output, "Astra test response");
        assert_eq!(result.provider, "mock");
        assert_eq!(result.model, "mock-model");
        assert_eq!(result.finish_reason, FinishReason::Stop);
        assert_eq!(result.usage.unwrap().input_tokens, 12);

        let requests = provider.requests.lock().await;
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].messages.len(), 2);
        assert_eq!(requests[0].messages[0].role, MessageRole::System);
        assert_eq!(requests[0].messages[1].content, "Hello Astra");
    }

    #[tokio::test]
    async fn rejects_unknown_agent() {
        let engine = AgentEngine::new();

        let result = engine
            .run(AgentRunRequest {
                agent_id: "missing".into(),
                input: "Hello".into(),
            })
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn rejects_missing_provider() {
        let engine = AgentEngine::new();
        engine.register_agent(test_profile()).await.unwrap();

        let result = engine
            .run(AgentRunRequest {
                agent_id: "assistant".into(),
                input: "Hello".into(),
            })
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn rejects_duplicate_agent_registration() {
        let engine = AgentEngine::new();

        engine.register_agent(test_profile()).await.unwrap();
        assert!(engine.register_agent(test_profile()).await.is_err());
    }

    #[tokio::test]
    async fn rejects_duplicate_provider_registration() {
        let engine = AgentEngine::new();
        let first = Arc::new(MockProvider {
            requests: Mutex::new(Vec::new()),
        });
        let second = Arc::new(MockProvider {
            requests: Mutex::new(Vec::new()),
        });

        engine.register_provider(first).await.unwrap();
        assert!(engine.register_provider(second).await.is_err());
    }

    #[tokio::test]
    async fn rejects_empty_user_input() {
        let engine = AgentEngine::new();

        let result = engine
            .run(AgentRunRequest {
                agent_id: "assistant".into(),
                input: "   ".into(),
            })
            .await;

        assert!(result.is_err());
    }

    #[test]
    fn profile_validation_rejects_zero_output_tokens() {
        let mut profile = test_profile();
        profile.generation.max_output_tokens = 0;

        assert!(profile.validate().is_err());
    }

    struct StreamingMockProvider;

    #[async_trait]
    impl ModelProvider for StreamingMockProvider {
        fn provider_id(&self) -> &str {
            "streaming-mock"
        }

        async fn generate(&self, _request: ModelRequest) -> Result<ModelResponse> {
            bail!("non-streaming path is not used by this test provider");
        }

        async fn stream(&self, _request: ModelRequest) -> Result<ModelEventStream> {
            let events = vec![
                Ok(ModelStreamEvent::TextDelta("Hello".into())),
                Ok(ModelStreamEvent::TextDelta(" Astra".into())),
                Ok(ModelStreamEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: Some(TokenUsage {
                        input_tokens: 8,
                        output_tokens: 2,
                    }),
                }),
            ];
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    #[tokio::test]
    async fn streams_normalized_events_through_agent_engine() {
        let engine = AgentEngine::new();
        let mut profile = test_profile();
        profile.model.provider = "streaming-mock".into();
        engine
            .register_provider(Arc::new(StreamingMockProvider))
            .await
            .unwrap();
        engine.register_agent(profile).await.unwrap();

        let mut stream = engine
            .run_stream(AgentRunRequest {
                agent_id: "assistant".into(),
                input: "Stream this".into(),
            })
            .await
            .unwrap();

        let mut text = String::new();
        let mut completed = false;
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                ModelStreamEvent::TextDelta(delta) => text.push_str(&delta),
                ModelStreamEvent::ToolCallDelta(_) => {
                    panic!("text-only stream test must not receive tool-call fragments");
                }
                ModelStreamEvent::Completed {
                    finish_reason,
                    usage,
                } => {
                    assert_eq!(finish_reason, FinishReason::Stop);
                    assert_eq!(usage.unwrap().output_tokens, 2);
                    completed = true;
                }
            }
        }

        assert_eq!(text, "Hello Astra");
        assert!(completed);
    }

    #[tokio::test]
    async fn rejects_streaming_when_provider_does_not_support_it() {
        let engine = AgentEngine::new();
        engine
            .register_provider(Arc::new(MockProvider {
                requests: Mutex::new(Vec::new()),
            }))
            .await
            .unwrap();
        engine.register_agent(test_profile()).await.unwrap();

        let result = engine
            .run_stream(AgentRunRequest {
                agent_id: "assistant".into(),
                input: "Stream this".into(),
            })
            .await;

        assert!(result
            .err()
            .unwrap()
            .to_string()
            .contains("does not support streaming"));
    }

    struct SlowStreamingProvider;

    #[async_trait]
    impl ModelProvider for SlowStreamingProvider {
        fn provider_id(&self) -> &str {
            "slow-stream"
        }

        async fn generate(&self, _request: ModelRequest) -> Result<ModelResponse> {
            bail!("non-streaming path is not used by this test provider");
        }

        async fn stream(&self, _request: ModelRequest) -> Result<ModelEventStream> {
            let stream = async_stream::stream! {
                tokio::time::sleep(Duration::from_secs(2)).await;
                yield Ok(ModelStreamEvent::TextDelta("too late".into()));
            };
            Ok(Box::pin(stream))
        }
    }

    #[tokio::test]
    async fn enforces_timeout_while_consuming_agent_stream() {
        let engine = AgentEngine::new();
        let mut profile = test_profile();
        profile.model.provider = "slow-stream".into();
        profile.timeout_seconds = 1;
        engine
            .register_provider(Arc::new(SlowStreamingProvider))
            .await
            .unwrap();
        engine.register_agent(profile).await.unwrap();

        let mut stream = engine
            .run_stream(AgentRunRequest {
                agent_id: "assistant".into(),
                input: "This stream should time out".into(),
            })
            .await
            .unwrap();

        let error = stream.next().await.unwrap().unwrap_err();
        assert!(error.to_string().contains("execution timeout"));
    }

    struct DropSignal(Arc<std::sync::atomic::AtomicBool>);

    impl Drop for DropSignal {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    struct NeverEndingStreamProvider {
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl ModelProvider for NeverEndingStreamProvider {
        fn provider_id(&self) -> &str {
            "never-ending-stream"
        }

        async fn generate(&self, _request: ModelRequest) -> Result<ModelResponse> {
            bail!("non-streaming path is not used by this test provider");
        }

        async fn stream(&self, _request: ModelRequest) -> Result<ModelEventStream> {
            let dropped = self.dropped.clone();
            let stream = async_stream::stream! {
                let _drop_signal = DropSignal(dropped);
                loop {
                    yield Ok(ModelStreamEvent::TextDelta("partial".into()));
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            Ok(Box::pin(stream))
        }
    }

    #[tokio::test]
    async fn dropping_agent_stream_cancels_provider_stream() {
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let engine = AgentEngine::new();
        let mut profile = test_profile();
        profile.model.provider = "never-ending-stream".into();
        engine
            .register_provider(Arc::new(NeverEndingStreamProvider {
                dropped: dropped.clone(),
            }))
            .await
            .unwrap();
        engine.register_agent(profile).await.unwrap();

        let mut stream = engine
            .run_stream(AgentRunRequest {
                agent_id: "assistant".into(),
                input: "Cancel this stream".into(),
            })
            .await
            .unwrap();
        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(first, ModelStreamEvent::TextDelta("partial".into()));

        drop(stream);
        assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
    }

    struct DelayedProvider;

    #[async_trait]
    impl ModelProvider for DelayedProvider {
        fn provider_id(&self) -> &str {
            "delayed"
        }

        async fn generate(&self, _request: ModelRequest) -> Result<ModelResponse> {
            tokio::time::sleep(Duration::from_secs(2)).await;
            Ok(ModelResponse {
                content: "late response".into(),
                finish_reason: FinishReason::Stop,
                usage: None,
                tool_calls: Vec::new(),
            })
        }
    }

    #[tokio::test]
    async fn enforces_agent_execution_timeout() {
        let engine = AgentEngine::new();
        engine
            .register_provider(Arc::new(DelayedProvider))
            .await
            .unwrap();

        let mut profile = test_profile();
        profile.model.provider = "delayed".into();
        profile.timeout_seconds = 1;
        engine.register_agent(profile).await.unwrap();

        let error = engine
            .run(AgentRunRequest {
                agent_id: "assistant".into(),
                input: "This should time out".into(),
            })
            .await
            .unwrap_err();

        assert!(error.to_string().contains("execution timeout"));
    }

    #[tokio::test]
    async fn host_system_context_is_inserted_after_profile_prompt_before_history() {
        let engine = AgentEngine::new();
        let provider = Arc::new(MockProvider {
            requests: Mutex::new(Vec::new()),
        });
        engine.register_provider(provider.clone()).await.unwrap();
        engine.register_agent(test_profile()).await.unwrap();

        engine
            .run_with_history_and_system_context(
                AgentRunHistoryRequest {
                    agent_id: "assistant".into(),
                    history: vec![
                        ModelMessage {
                            role: MessageRole::User,
                            content: "Earlier question".into(),
                        },
                        ModelMessage {
                            role: MessageRole::Assistant,
                            content: "Earlier answer".into(),
                        },
                    ],
                    input: "Current question".into(),
                },
                Some("Bounded memory reference".into()),
            )
            .await
            .unwrap();

        let requests = provider.requests.lock().await;
        let messages = &requests[0].messages;
        assert_eq!(messages.len(), 5);
        assert_eq!(messages[0].role, MessageRole::System);
        assert_eq!(messages[0].content, "You are a helpful test agent.");
        assert_eq!(messages[1].role, MessageRole::System);
        assert_eq!(messages[1].content, "Bounded memory reference");
        assert_eq!(messages[2].content, "Earlier question");
        assert_eq!(messages[3].content, "Earlier answer");
        assert_eq!(messages[4].content, "Current question");
    }
}
