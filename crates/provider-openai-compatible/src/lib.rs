//! OpenAI Chat Completions-compatible HTTP provider adapter.
//!
//! This adapter is intentionally kept outside astra-core. It implements the
//! provider-neutral contract without coupling the core engine to HTTP or a
//! specific API protocol.

use anyhow::{bail, Context, Result};
use astra_core::{
    FinishReason, ModelEventStream, ModelProvider, ModelRequest, ModelResponse, ModelStreamEvent,
    ModelToolCall, ModelToolCallDelta, TokenUsage,
};
use async_trait::async_trait;
use futures_util::StreamExt;
use reqwest::{
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE},
    Client, Url,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{env, fs, net::IpAddr, path::Path, time::Duration};

/// Non-secret configuration for an OpenAI Chat Completions-compatible endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenAiCompatibleConfig {
    /// Key used by AgentProfile.model.provider.
    pub provider_id: String,
    /// API base URL, for example https://api.openai.com/v1.
    pub base_url: String,
    /// Name of the environment variable containing the API key.
    pub api_key_env: String,
    /// Total HTTP request timeout.
    pub request_timeout_seconds: u64,
}

impl OpenAiCompatibleConfig {
    /// Load a provider configuration from TOML and validate it.
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let display_path = path.display();
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read provider config {display_path}"))?;
        let config: Self = toml::from_str(&raw)
            .with_context(|| format!("failed to parse provider config {display_path}"))?;
        config.validate()?;
        Ok(config)
    }

    /// Validate non-secret configuration fields.
    pub fn validate(&self) -> Result<()> {
        if self.provider_id.trim().is_empty() {
            bail!("provider_id must not be empty");
        }
        if self.api_key_env.trim().is_empty() {
            bail!("api_key_env must not be empty");
        }
        if self.request_timeout_seconds == 0 {
            bail!("request_timeout_seconds must be greater than zero");
        }
        endpoint_from_base_url(&self.base_url)?;
        Ok(())
    }
}

/// Adapter implementing Astra Core's provider-neutral ModelProvider contract.
///
/// The API key is deliberately not part of the configuration type and this
/// type does not implement Debug, reducing accidental credential disclosure.
pub struct OpenAiCompatibleProvider {
    provider_id: String,
    endpoint: Url,
    api_key: String,
    client: Client,
}

impl OpenAiCompatibleProvider {
    /// Construct an adapter by reading the configured environment variable.
    pub fn from_env(config: OpenAiCompatibleConfig) -> Result<Self> {
        config.validate()?;
        let api_key = env::var(&config.api_key_env).with_context(|| {
            format!(
                "provider '{}' requires environment variable '{}' to be set",
                config.provider_id, config.api_key_env
            )
        })?;

        Self::with_api_key(config, api_key)
    }

    /// Construct an adapter with a key obtained from an external secret source.
    ///
    /// Production callers should normally use from_env or a future Astra vault
    /// integration. This method also makes isolated adapter tests possible.
    pub fn with_api_key(
        config: OpenAiCompatibleConfig,
        api_key: impl Into<String>,
    ) -> Result<Self> {
        config.validate()?;
        let api_key = api_key.into();
        if api_key.trim().is_empty() {
            bail!("provider API key must not be empty");
        }

        let endpoint = endpoint_from_base_url(&config.base_url)?;
        let timeout = Duration::from_secs(config.request_timeout_seconds);
        let client = Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .context("failed to build provider HTTP client")?;

        Ok(Self {
            provider_id: config.provider_id,
            endpoint,
            api_key,
            client,
        })
    }
}

#[async_trait]
impl ModelProvider for OpenAiCompatibleProvider {
    fn provider_id(&self) -> &str {
        &self.provider_id
    }

    async fn generate(&self, request: ModelRequest) -> Result<ModelResponse> {
        if request.model.trim().is_empty() {
            bail!("model name must not be empty");
        }
        if request.messages.is_empty() {
            bail!("model request must contain at least one message");
        }
        if request.max_output_tokens == 0 {
            bail!("max_output_tokens must be greater than zero");
        }

        let messages = build_chat_messages(&request);
        let tool_definitions = build_chat_tools(&request);
        let body = ChatCompletionRequest {
            model: &request.model,
            messages: &messages,
            temperature: request.temperature,
            max_tokens: request.max_output_tokens,
            stream: false,
            tools: (!tool_definitions.is_empty()).then_some(tool_definitions.as_slice()),
        };

        let response = self
            .client
            .post(self.endpoint.clone())
            .header(AUTHORIZATION, format!("Bearer {}", self.api_key))
            .json(&body)
            .send()
            .await
            .with_context(|| format!("provider '{}' HTTP request failed", self.provider_id))?;

        let status = response.status();
        if !status.is_success() {
            let payload = response.json::<Value>().await.unwrap_or(Value::Null);
            let message = payload
                .get("error")
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
                .map(|message| redact_and_limit(message, &self.api_key))
                .filter(|message| !message.is_empty())
                .unwrap_or_else(|| "provider returned an error response".to_owned());

            bail!(
                "provider '{}' returned HTTP {}: {}",
                self.provider_id,
                status,
                message
            );
        }

        let payload = response
            .json::<ChatCompletionResponse>()
            .await
            .with_context(|| {
                format!(
                    "provider '{}' returned an invalid Chat Completions response",
                    self.provider_id
                )
            })?;

        let choice = payload
            .choices
            .into_iter()
            .next()
            .context("provider response did not contain any choices")?;
        let message = choice
            .message
            .context("provider response did not contain an assistant message")?;
        let tool_calls = message
            .tool_calls
            .unwrap_or_default()
            .into_iter()
            .map(|call| {
                if call.call_type != "function" {
                    bail!("provider returned an unsupported tool-call type");
                }
                let arguments: Value = serde_json::from_str(&call.function.arguments)
                    .context("provider returned invalid JSON tool-call arguments")?;
                if !arguments.is_object() {
                    bail!("provider tool-call arguments must be a JSON object");
                }
                Ok(ModelToolCall {
                    id: call.id,
                    name: call.function.name,
                    arguments,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        if message
            .content
            .as_deref()
            .unwrap_or_default()
            .trim()
            .is_empty()
            && tool_calls.is_empty()
        {
            bail!("provider response did not contain text or tool calls");
        }

        Ok(ModelResponse {
            content: message.content.unwrap_or_default(),
            finish_reason: normalize_finish_reason(choice.finish_reason.as_deref()),
            usage: payload.usage.map(|usage| TokenUsage {
                input_tokens: usage.prompt_tokens,
                output_tokens: usage.completion_tokens,
            }),
            tool_calls,
        })
    }

    async fn stream(&self, request: ModelRequest) -> Result<ModelEventStream> {
        if request.model.trim().is_empty() {
            bail!("model name must not be empty");
        }
        if request.messages.is_empty() {
            bail!("model request must contain at least one message");
        }
        if request.max_output_tokens == 0 {
            bail!("max_output_tokens must be greater than zero");
        }

        let messages = build_chat_messages(&request);
        let tool_definitions = build_chat_tools(&request);
        let body = ChatCompletionRequest {
            model: &request.model,
            messages: &messages,
            temperature: request.temperature,
            max_tokens: request.max_output_tokens,
            stream: true,
            tools: (!tool_definitions.is_empty()).then_some(tool_definitions.as_slice()),
        };

        let response = self
            .client
            .post(self.endpoint.clone())
            .header(AUTHORIZATION, format!("Bearer {}", self.api_key))
            .header(ACCEPT, "text/event-stream")
            .json(&body)
            .send()
            .await
            .with_context(|| format!("provider '{}' streaming request failed", self.provider_id))?;

        let status = response.status();
        if !status.is_success() {
            let payload = response.json::<Value>().await.unwrap_or(Value::Null);
            let message = payload
                .get("error")
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
                .map(|message| redact_and_limit(message, &self.api_key))
                .filter(|message| !message.is_empty())
                .unwrap_or_else(|| "provider returned an error response".to_owned());

            bail!(
                "provider '{}' returned HTTP {}: {}",
                self.provider_id,
                status,
                message
            );
        }

        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        if !content_type
            .to_ascii_lowercase()
            .starts_with("text/event-stream")
        {
            bail!(
                "provider '{}' returned an unexpected streaming content type",
                self.provider_id
            );
        }

        let mut byte_stream = response.bytes_stream();
        let stream = async_stream::try_stream! {
            let mut decoder = SseDecoder::default();
            let mut finish_reason = FinishReason::Other;
            let mut usage = None;
            let mut received_done = false;

            while let Some(chunk) = byte_stream.next().await {
                let chunk = chunk?;
                for frame in decoder.push(&chunk)? {
                    match parse_stream_frame(&frame)? {
                        None => {
                            received_done = true;
                            break;
                        }
                        Some(frame) => {
                            if let Some(delta) = frame.delta {
                                if !delta.is_empty() {
                                    yield ModelStreamEvent::TextDelta(delta);
                                }
                            }
                            for tool_call in frame.tool_call_deltas {
                                yield ModelStreamEvent::ToolCallDelta(tool_call);
                            }
                            if let Some(reason) = frame.finish_reason {
                                finish_reason = reason;
                            }
                            if frame.usage.is_some() {
                                usage = frame.usage;
                            }
                        }
                    }
                }

                if received_done {
                    break;
                }
            }

            if !received_done {
                for frame in decoder.finish()? {
                    match parse_stream_frame(&frame)? {
                        None => break,
                        Some(frame) => {
                            if let Some(delta) = frame.delta {
                                if !delta.is_empty() {
                                    yield ModelStreamEvent::TextDelta(delta);
                                }
                            }
                            if let Some(reason) = frame.finish_reason {
                                finish_reason = reason;
                            }
                            if frame.usage.is_some() {
                                usage = frame.usage;
                            }
                        }
                    }
                }
            }

            yield ModelStreamEvent::Completed {
                finish_reason,
                usage,
            };
        };

        Ok(Box::pin(stream))
    }
}

#[derive(Serialize)]
struct ChatCompletionRequest<'a> {
    model: &'a str,
    messages: &'a [Value],
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f32>,
    max_tokens: u32,
    stream: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<&'a [Value]>,
}

fn build_chat_messages(request: &ModelRequest) -> Vec<Value> {
    let mut messages = request
        .messages
        .iter()
        .map(|message| {
            let role = match message.role {
                astra_core::MessageRole::System => "system",
                astra_core::MessageRole::User => "user",
                astra_core::MessageRole::Assistant => "assistant",
            };
            json!({
                "role": role,
                "content": message.content
            })
        })
        .collect::<Vec<_>>();

    for exchange in &request.tool_exchanges {
        let tool_calls = exchange
            .tool_calls
            .iter()
            .map(|call| {
                json!({
                    "id": call.id,
                    "type": "function",
                    "function": {
                        "name": call.name,
                        "arguments": serde_json::to_string(&call.arguments)
                            .unwrap_or_else(|_| "{}".to_owned())
                    }
                })
            })
            .collect::<Vec<_>>();
        messages.push(json!({
            "role": "assistant",
            "content": if exchange.assistant_content.is_empty() {
                Value::Null
            } else {
                json!(exchange.assistant_content)
            },
            "tool_calls": tool_calls
        }));

        for result in &exchange.results {
            messages.push(json!({
                "role": "tool",
                "tool_call_id": result.tool_call_id,
                "name": result.name,
                "content": result.content
            }));
        }
    }

    messages
}

fn build_chat_tools(request: &ModelRequest) -> Vec<Value> {
    request
        .tools
        .iter()
        .map(|tool| {
            json!({
                "type": "function",
                "function": {
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.parameters
                }
            })
        })
        .collect()
}

#[derive(Deserialize)]
struct ChatCompletionResponse {
    #[serde(default)]
    choices: Vec<ChatCompletionChoice>,
    usage: Option<ChatCompletionUsage>,
}

#[derive(Deserialize)]
struct ChatCompletionChoice {
    message: Option<ChatCompletionMessage>,
    finish_reason: Option<String>,
}

#[derive(Deserialize)]
struct ChatCompletionMessage {
    content: Option<String>,
    #[serde(default)]
    tool_calls: Option<Vec<ChatCompletionToolCall>>,
}

#[derive(Deserialize)]
struct ChatCompletionToolCall {
    id: String,
    #[serde(rename = "type")]
    call_type: String,
    function: ChatCompletionToolFunction,
}

#[derive(Deserialize)]
struct ChatCompletionToolFunction {
    name: String,
    arguments: String,
}

#[derive(Deserialize)]
struct ChatCompletionUsage {
    #[serde(default)]
    prompt_tokens: u64,
    #[serde(default)]
    completion_tokens: u64,
}

const MAX_SSE_EVENT_BYTES: usize = 1024 * 1024;

/// Incremental Server-Sent Events decoder with a per-event size limit.
#[derive(Default)]
struct SseDecoder {
    buffer: Vec<u8>,
    data_lines: Vec<String>,
    data_size: usize,
}

impl SseDecoder {
    fn push(&mut self, chunk: &[u8]) -> Result<Vec<String>> {
        self.buffer.extend_from_slice(chunk);

        let mut frames = Vec::new();
        while let Some(newline) = self.buffer.iter().position(|byte| *byte == b'\n') {
            let mut line: Vec<u8> = self.buffer.drain(..=newline).collect();
            line.pop();
            self.process_line(&line, &mut frames)?;
        }

        if self.data_size + self.buffer.len() > MAX_SSE_EVENT_BYTES {
            bail!("provider SSE event exceeded the maximum event size");
        }

        Ok(frames)
    }

    fn finish(&mut self) -> Result<Vec<String>> {
        let mut frames = Vec::new();
        let remaining = std::mem::take(&mut self.buffer);
        if !remaining.is_empty() {
            self.process_line(&remaining, &mut frames)?;
        }
        self.flush_frame(&mut frames);
        Ok(frames)
    }

    fn process_line(&mut self, bytes: &[u8], frames: &mut Vec<String>) -> Result<()> {
        let mut line =
            std::str::from_utf8(bytes).context("provider SSE stream contained invalid UTF-8")?;
        line = line.strip_suffix('\r').unwrap_or(line);

        if line.is_empty() {
            self.flush_frame(frames);
        } else if line.starts_with(':') {
            // SSE comment / heartbeat.
        } else if let Some(data) = line.strip_prefix("data:") {
            let data = data.strip_prefix(' ').unwrap_or(data);
            self.data_size = self.data_size.saturating_add(data.len() + 1);
            if self.data_size > MAX_SSE_EVENT_BYTES {
                bail!("provider SSE event exceeded the maximum event size");
            }
            self.data_lines.push(data.to_owned());
        }

        Ok(())
    }

    fn flush_frame(&mut self, frames: &mut Vec<String>) {
        if !self.data_lines.is_empty() {
            frames.push(self.data_lines.join("\n"));
            self.data_lines.clear();
            self.data_size = 0;
        }
    }
}

#[derive(Deserialize)]
struct ChatCompletionStreamChunk {
    #[serde(default)]
    choices: Vec<ChatCompletionStreamChoice>,
    usage: Option<ChatCompletionUsage>,
}

#[derive(Deserialize)]
struct ChatCompletionStreamChoice {
    delta: Option<ChatCompletionDelta>,
    finish_reason: Option<String>,
}

#[derive(Deserialize)]
struct ChatCompletionDelta {
    content: Option<String>,
    #[serde(default)]
    tool_calls: Vec<ChatCompletionStreamToolCallDelta>,
}

#[derive(Deserialize)]
struct ChatCompletionStreamToolCallDelta {
    index: u32,
    id: Option<String>,
    #[serde(rename = "type")]
    call_type: Option<String>,
    function: Option<ChatCompletionStreamToolFunctionDelta>,
}

#[derive(Deserialize)]
struct ChatCompletionStreamToolFunctionDelta {
    name: Option<String>,
    arguments: Option<String>,
}

struct ParsedStreamFrame {
    delta: Option<String>,
    tool_call_deltas: Vec<ModelToolCallDelta>,
    finish_reason: Option<FinishReason>,
    usage: Option<TokenUsage>,
}

/// Returns None for the protocol's terminal [DONE] frame.
fn parse_stream_frame(frame: &str) -> Result<Option<ParsedStreamFrame>> {
    if frame.trim() == "[DONE]" {
        return Ok(None);
    }

    let payload: ChatCompletionStreamChunk =
        serde_json::from_str(frame).context("provider returned an invalid SSE JSON frame")?;

    let (delta, tool_call_deltas, finish_reason) = match payload.choices.into_iter().next() {
        Some(choice) => {
            let delta = choice.delta;
            let content = delta.as_ref().and_then(|delta| delta.content.clone());
            let tool_call_deltas = delta
                .map(|delta| {
                    delta
                        .tool_calls
                        .into_iter()
                        .map(|call| {
                            if call
                                .call_type
                                .as_deref()
                                .is_some_and(|kind| kind != "function")
                            {
                                bail!("provider returned an unsupported streaming tool-call type");
                            }
                            if call.index >= 32 {
                                bail!("provider streaming tool-call index exceeded the maximum");
                            }
                            let function = call.function;
                            Ok(ModelToolCallDelta {
                                index: call.index,
                                id: call.id,
                                name: function.as_ref().and_then(|function| function.name.clone()),
                                arguments_delta: function
                                    .and_then(|function| function.arguments)
                                    .unwrap_or_default(),
                            })
                        })
                        .collect::<Result<Vec<_>>>()
                })
                .transpose()?
                .unwrap_or_default();
            (
                content,
                tool_call_deltas,
                choice
                    .finish_reason
                    .as_deref()
                    .map(|reason| normalize_finish_reason(Some(reason))),
            )
        }
        None => (None, Vec::new(), None),
    };
    let usage = payload.usage.map(|usage| TokenUsage {
        input_tokens: usage.prompt_tokens,
        output_tokens: usage.completion_tokens,
    });

    Ok(Some(ParsedStreamFrame {
        delta,
        tool_call_deltas,
        finish_reason,
        usage,
    }))
}

fn normalize_finish_reason(reason: Option<&str>) -> FinishReason {
    match reason {
        Some("stop") => FinishReason::Stop,
        Some("length") => FinishReason::Length,
        Some("content_filter") => FinishReason::ContentFilter,
        _ => FinishReason::Other,
    }
}

fn endpoint_from_base_url(base_url: &str) -> Result<Url> {
    let mut url = Url::parse(base_url.trim())
        .with_context(|| format!("invalid provider base_url '{base_url}'"))?;

    if !matches!(url.scheme(), "http" | "https") {
        bail!("provider base_url must use http or https");
    }
    if !url.username().is_empty() || url.password().is_some() {
        bail!("provider base_url must not contain embedded credentials");
    }
    if url.query().is_some() || url.fragment().is_some() {
        bail!("provider base_url must not contain a query string or fragment");
    }
    let host = url
        .host_str()
        .context("provider base_url must include a host")?;
    if url.scheme() == "http" {
        let is_loopback = host.eq_ignore_ascii_case("localhost")
            || host
                .parse::<IpAddr>()
                .is_ok_and(|address| address.is_loopback());
        if !is_loopback {
            bail!(
                "plain HTTP is only allowed for localhost or loopback provider URLs; use HTTPS remotely"
            );
        }
    }

    let path = url.path().trim_end_matches('/');
    let endpoint_path = if path.ends_with("/chat/completions") {
        path.to_owned()
    } else if path.is_empty() {
        "/chat/completions".to_owned()
    } else {
        format!("{path}/chat/completions")
    };
    url.set_path(&endpoint_path);
    Ok(url)
}

fn redact_and_limit(message: &str, api_key: &str) -> String {
    let sanitized = if api_key.len() >= 8 {
        message.replace(api_key, "[REDACTED]")
    } else {
        message.to_owned()
    };

    sanitized
        .chars()
        .filter(|character| !character.is_control())
        .take(240)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_core::{
        AgentEngine, AgentProfile, AgentRunRequest, GenerationConfig, MessageRole, ModelMessage,
        ModelRoute, ModelToolDefinition, ModelToolExchange, ModelToolResult,
    };
    use axum::{
        body::Body,
        extract::State,
        http::{HeaderMap, StatusCode},
        response::Response,
        routing::post,
        Json, Router,
    };
    use serde_json::{json, Value};
    use std::sync::Arc;
    use tokio::{net::TcpListener, sync::Mutex, task::JoinHandle};

    #[derive(Clone)]
    struct MockState {
        status: StatusCode,
        response_body: Value,
        captured: Arc<Mutex<Option<CapturedRequest>>>,
    }

    #[derive(Debug, Clone)]
    struct CapturedRequest {
        authorization: Option<String>,
        body: Value,
    }

    async fn mock_completion(
        State(state): State<MockState>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        let authorization = headers
            .get(AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);

        *state.captured.lock().await = Some(CapturedRequest {
            authorization,
            body,
        });

        (state.status, Json(state.response_body))
    }

    async fn start_mock_server(
        status: StatusCode,
        response_body: Value,
    ) -> (String, MockState, JoinHandle<()>) {
        let state = MockState {
            status,
            response_body,
            captured: Arc::new(Mutex::new(None)),
        };
        let app = Router::new()
            .route("/v1/chat/completions", post(mock_completion))
            .with_state(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        (format!("http://{address}/v1"), state, task)
    }

    async fn mock_stream_completion(
        State(state): State<MockState>,
        headers: HeaderMap,
        Json(request_body): Json<Value>,
    ) -> Response<Body> {
        let authorization = headers
            .get(AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        *state.captured.lock().await = Some(CapturedRequest {
            authorization,
            body: request_body,
        });

        let body = concat!(
            r#"data: {"choices":[{"delta":{"content":"Hello"},"finish_reason":null}]}"#,
            "\n\n",
            r#"data: {"choices":[{"delta":{"content":" Astra"},"finish_reason":null}]}"#,
            "\n\n",
            r#"data: {"choices":[{"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":8,"completion_tokens":2}}"#,
            "\n\n",
            "data: [DONE]\n\n"
        );

        Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "text/event-stream")
            .body(Body::from(body))
            .unwrap()
    }

    async fn mock_stream_tool_completion(
        State(state): State<MockState>,
        headers: HeaderMap,
        Json(request_body): Json<Value>,
    ) -> Response<Body> {
        let authorization = headers
            .get(AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        *state.captured.lock().await = Some(CapturedRequest {
            authorization,
            body: request_body,
        });

        let body = concat!(
            r#"data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call-streamed","type":"function","function":{"name":"astra_tool_0","arguments":"{\"query\":"}}]},"finish_reason":null}]}"#,
            "\n\n",
            r#"data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"Astra\"}"}}]},"finish_reason":null}]}"#,
            "\n\n",
            r#"data: {"choices":[{"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":18,"completion_tokens":4}}"#,
            "\n\n",
            "data: [DONE]\n\n"
        );

        Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "text/event-stream")
            .body(Body::from(body))
            .unwrap()
    }

    async fn start_mock_stream_tool_server() -> (String, MockState, JoinHandle<()>) {
        let state = MockState {
            status: StatusCode::OK,
            response_body: Value::Null,
            captured: Arc::new(Mutex::new(None)),
        };
        let app = Router::new()
            .route("/v1/chat/completions", post(mock_stream_tool_completion))
            .with_state(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        (format!("http://{address}/v1"), state, task)
    }

    async fn start_mock_stream_server() -> (String, MockState, JoinHandle<()>) {
        let state = MockState {
            status: StatusCode::OK,
            response_body: Value::Null,
            captured: Arc::new(Mutex::new(None)),
        };
        let app = Router::new()
            .route("/v1/chat/completions", post(mock_stream_completion))
            .with_state(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        (format!("http://{address}/v1"), state, task)
    }

    fn config(base_url: String) -> OpenAiCompatibleConfig {
        OpenAiCompatibleConfig {
            provider_id: "test-openai-compatible".into(),
            base_url,
            api_key_env: "ASTRA_TEST_API_KEY".into(),
            request_timeout_seconds: 5,
        }
    }

    fn assistant_profile() -> AgentProfile {
        AgentProfile {
            id: "assistant".into(),
            name: "Assistant".into(),
            description: "Provider integration test".into(),
            system_prompt: "You are a concise assistant.".into(),
            model: ModelRoute {
                provider: "test-openai-compatible".into(),
                model: "test-model".into(),
            },
            generation: GenerationConfig {
                temperature: Some(0.2),
                max_output_tokens: 128,
            },
            timeout_seconds: 10,
        }
    }

    #[tokio::test]
    async fn integrates_with_agent_engine_and_normalizes_response() {
        let response_body = json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": "Astra provider response"
                },
                "finish_reason": "stop"
            }],
            "usage": {
                "prompt_tokens": 21,
                "completion_tokens": 7,
                "total_tokens": 28
            }
        });
        let (base_url, state, server) = start_mock_server(StatusCode::OK, response_body).await;

        let provider =
            OpenAiCompatibleProvider::with_api_key(config(base_url), "secret-test-api-key")
                .unwrap();
        let engine = AgentEngine::new();
        engine.register_provider(Arc::new(provider)).await.unwrap();
        engine.register_agent(assistant_profile()).await.unwrap();

        let result = engine
            .run(AgentRunRequest {
                agent_id: "assistant".into(),
                input: "Hello from Astra".into(),
            })
            .await
            .unwrap();

        assert_eq!(result.output, "Astra provider response");
        assert_eq!(result.finish_reason, FinishReason::Stop);
        assert_eq!(result.usage.unwrap().input_tokens, 21);

        let captured = state.captured.lock().await.clone().unwrap();
        assert_eq!(
            captured.authorization.as_deref(),
            Some("Bearer secret-test-api-key")
        );
        assert_eq!(captured.body["model"], "test-model");
        assert_eq!(captured.body["max_tokens"], 128);
        assert_eq!(captured.body["messages"][0]["role"], "system");
        assert_eq!(captured.body["messages"][1]["content"], "Hello from Astra");

        server.abort();
    }

    #[tokio::test]
    async fn encodes_tool_schemas_and_exchanges_and_parses_tool_calls() {
        let response_body = json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [{
                        "id": "call-next",
                        "type": "function",
                        "function": {
                            "name": "astra_tool_0",
                            "arguments": "{\"query\":\"next\"}"
                        }
                    }]
                },
                "finish_reason": "tool_calls"
            }],
            "usage": {
                "prompt_tokens": 18,
                "completion_tokens": 4
            }
        });
        let (base_url, state, server) = start_mock_server(StatusCode::OK, response_body).await;
        let provider =
            OpenAiCompatibleProvider::with_api_key(config(base_url), "secret-test-api-key")
                .unwrap();

        let response = provider
            .generate(ModelRequest {
                model: "test-model".into(),
                messages: vec![
                    ModelMessage {
                        role: MessageRole::System,
                        content: "System".into(),
                    },
                    ModelMessage {
                        role: MessageRole::User,
                        content: "Find Astra".into(),
                    },
                ],
                temperature: None,
                max_output_tokens: 64,
                tools: vec![ModelToolDefinition {
                    name: "astra_tool_0".into(),
                    description: "Read-only lookup".into(),
                    parameters: json!({
                        "type": "object",
                        "properties": { "query": { "type": "string" } },
                        "required": ["query"],
                        "additionalProperties": false
                    }),
                }],
                tool_exchanges: vec![ModelToolExchange {
                    assistant_content: String::new(),
                    tool_calls: vec![ModelToolCall {
                        id: "call-previous".into(),
                        name: "astra_tool_0".into(),
                        arguments: json!({"query": "Astra"}),
                    }],
                    results: vec![ModelToolResult {
                        tool_call_id: "call-previous".into(),
                        name: "astra_tool_0".into(),
                        content: "{\"matches\":[\"Astra Core\"]}".into(),
                    }],
                }],
            })
            .await
            .expect("tool-call response");

        assert_eq!(response.content, "");
        assert_eq!(response.tool_calls.len(), 1);
        assert_eq!(response.tool_calls[0].id, "call-next");
        assert_eq!(response.tool_calls[0].name, "astra_tool_0");
        assert_eq!(response.tool_calls[0].arguments["query"], "next");
        assert_eq!(response.usage.unwrap().input_tokens, 18);

        let captured = state.captured.lock().await.clone().unwrap();
        assert_eq!(captured.body["tools"][0]["type"], "function");
        assert_eq!(
            captured.body["tools"][0]["function"]["name"],
            "astra_tool_0"
        );
        assert_eq!(captured.body["messages"][2]["role"], "assistant");
        assert_eq!(
            captured.body["messages"][2]["tool_calls"][0]["id"],
            "call-previous"
        );
        assert_eq!(captured.body["messages"][3]["role"], "tool");
        assert_eq!(
            captured.body["messages"][3]["tool_call_id"],
            "call-previous"
        );

        server.abort();
    }

    #[tokio::test]
    async fn normalizes_provider_http_errors_and_redacts_credentials() {
        let response_body = json!({
            "error": {
                "message": "invalid key secret-test-api-key"
            }
        });
        let (base_url, _state, server) =
            start_mock_server(StatusCode::UNAUTHORIZED, response_body).await;
        let provider =
            OpenAiCompatibleProvider::with_api_key(config(base_url), "secret-test-api-key")
                .unwrap();

        let error = provider
            .generate(ModelRequest {
                model: "test-model".into(),
                messages: vec![ModelMessage {
                    role: MessageRole::User,
                    content: "Hello".into(),
                }],
                temperature: None,
                max_output_tokens: 32,
                tools: Vec::new(),
                tool_exchanges: Vec::new(),
            })
            .await
            .unwrap_err()
            .to_string();

        assert!(error.contains("HTTP 401"));
        assert!(error.contains("[REDACTED]"));
        assert!(!error.contains("secret-test-api-key"));

        server.abort();
    }

    #[tokio::test]
    async fn streams_sse_deltas_through_agent_engine() {
        let (base_url, state, server) = start_mock_stream_server().await;
        let provider =
            OpenAiCompatibleProvider::with_api_key(config(base_url), "secret-test-api-key")
                .unwrap();
        let engine = AgentEngine::new();
        engine.register_provider(Arc::new(provider)).await.unwrap();
        engine.register_agent(assistant_profile()).await.unwrap();

        let mut stream = engine
            .run_stream(AgentRunRequest {
                agent_id: "assistant".into(),
                input: "Stream from Astra".into(),
            })
            .await
            .unwrap();

        let mut output = String::new();
        let mut completion = None;
        let mut tool_call_deltas = Vec::new();
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                ModelStreamEvent::TextDelta(delta) => output.push_str(&delta),
                ModelStreamEvent::ToolCallDelta(delta) => tool_call_deltas.push(delta),
                ModelStreamEvent::Completed {
                    finish_reason,
                    usage,
                } => completion = Some((finish_reason, usage)),
            }
        }

        assert!(tool_call_deltas.is_empty());
        assert_eq!(output, "Hello Astra");
        let (finish_reason, usage) = completion.unwrap();
        assert_eq!(finish_reason, FinishReason::Stop);
        assert_eq!(usage.unwrap().output_tokens, 2);

        let captured = state.captured.lock().await.clone().unwrap();
        assert_eq!(
            captured.authorization.as_deref(),
            Some("Bearer secret-test-api-key")
        );
        assert!(captured.body["stream"].as_bool().unwrap_or(false));
        assert_eq!(captured.body["model"], "test-model");

        server.abort();
    }

    #[tokio::test]
    async fn streams_function_call_fragments_and_includes_tool_definitions() {
        let (base_url, state, server) = start_mock_stream_tool_server().await;
        let provider =
            OpenAiCompatibleProvider::with_api_key(config(base_url), "secret-test-api-key")
                .unwrap();

        let mut stream = provider
            .stream(ModelRequest {
                model: "test-model".into(),
                messages: vec![
                    ModelMessage {
                        role: MessageRole::System,
                        content: "System".into(),
                    },
                    ModelMessage {
                        role: MessageRole::User,
                        content: "Find Astra".into(),
                    },
                ],
                temperature: None,
                max_output_tokens: 64,
                tools: vec![ModelToolDefinition {
                    name: "astra_tool_0".into(),
                    description: "Read-only lookup".into(),
                    parameters: json!({
                        "type": "object",
                        "properties": { "query": { "type": "string" } },
                        "required": ["query"],
                        "additionalProperties": false
                    }),
                }],
                tool_exchanges: Vec::new(),
            })
            .await
            .unwrap();

        let mut deltas = Vec::new();
        let mut completion = None;
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                ModelStreamEvent::ToolCallDelta(delta) => deltas.push(delta),
                ModelStreamEvent::TextDelta(_) => panic!("unexpected text in tool-only fixture"),
                ModelStreamEvent::Completed {
                    finish_reason,
                    usage,
                } => completion = Some((finish_reason, usage)),
            }
        }

        assert_eq!(deltas.len(), 2);
        assert_eq!(deltas[0].index, 0);
        assert_eq!(deltas[0].id.as_deref(), Some("call-streamed"));
        assert_eq!(deltas[0].name.as_deref(), Some("astra_tool_0"));
        assert_eq!(deltas[0].arguments_delta, "{\"query\":");
        assert_eq!(deltas[1].index, 0);
        assert!(deltas[1].id.is_none());
        assert!(deltas[1].name.is_none());
        assert_eq!(deltas[1].arguments_delta, "\"Astra\"}");
        let (finish_reason, usage) = completion.unwrap();
        assert_eq!(finish_reason, FinishReason::Other);
        assert_eq!(usage.unwrap().input_tokens, 18);

        let captured = state.captured.lock().await.clone().unwrap();
        assert_eq!(
            captured.authorization.as_deref(),
            Some("Bearer secret-test-api-key")
        );
        assert!(captured.body["stream"].as_bool().unwrap_or(false));
        assert_eq!(
            captured.body["tools"][0]["function"]["name"],
            "astra_tool_0"
        );

        server.abort();
    }

    #[test]
    fn sse_decoder_handles_split_chunks_and_crlf() {
        let mut decoder = SseDecoder::default();

        assert!(decoder.push(br#"data: {"value":"#).unwrap().is_empty());
        let frames = decoder.push(b"1}\r\n\r\ndata: [DONE]\n\n").unwrap();

        assert_eq!(
            frames,
            vec![r#"{"value":1}"#.to_owned(), "[DONE]".to_owned()]
        );
    }

    #[test]
    fn rejects_invalid_provider_configuration() {
        let mut provider_config = config("ftp://example.com/v1".into());
        assert!(provider_config.validate().is_err());

        provider_config = config("https://user:password@example.com/v1".into());
        assert!(provider_config.validate().is_err());

        provider_config = config("http://example.com/v1".into());
        assert!(provider_config.validate().is_err());

        provider_config = config("http://127.0.0.1:8080/v1".into());
        assert!(provider_config.validate().is_ok());

        provider_config = config("https://example.com/v1".into());
        provider_config.request_timeout_seconds = 0;
        assert!(provider_config.validate().is_err());
    }

    #[test]
    fn parses_non_secret_toml_configuration() {
        let raw = r#"
provider_id = "openai-compatible"
base_url = "https://api.openai.com/v1"
api_key_env = "ASTRA_OPENAI_API_KEY"
request_timeout_seconds = 90
"#;
        let config: OpenAiCompatibleConfig = toml::from_str(raw).unwrap();

        assert!(config.validate().is_ok());
        assert_eq!(config.provider_id, "openai-compatible");
        assert_eq!(config.api_key_env, "ASTRA_OPENAI_API_KEY");
    }

    #[test]
    fn maps_finish_reasons_to_neutral_values() {
        assert_eq!(normalize_finish_reason(Some("stop")), FinishReason::Stop);
        assert_eq!(
            normalize_finish_reason(Some("length")),
            FinishReason::Length
        );
        assert_eq!(
            normalize_finish_reason(Some("content_filter")),
            FinishReason::ContentFilter
        );
        assert_eq!(
            normalize_finish_reason(Some("tool_calls")),
            FinishReason::Other
        );
        assert_eq!(normalize_finish_reason(None), FinishReason::Other);
    }
}
