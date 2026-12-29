# Milestone 2B.1 — OpenAI-compatible HTTP provider adapter

## Objective

Add the first real HTTP model-provider adapter without coupling astra-core to
reqwest or any concrete provider protocol.

## Scope

- A separate workspace crate: astra-provider-openai-compatible.
- Implements astra-core's ModelProvider trait.
- Non-streaming Chat Completions-compatible request/response mapping.
- Configurable provider ID, base URL, API-key environment-variable name, and timeout.
- API key loaded from the process environment or supplied by a future secure secret source.
- Bearer authentication over HTTP.
- Normalized finish reason and token-usage mapping.
- HTTP error normalization with API-key redaction.
- Mock HTTP integration tests that exercise AgentEngine registration and execution.

## Security and failure behavior

- No API key is stored in source control or provider TOML.
- Provider configuration contains only the environment variable name.
- Remote provider URLs should use HTTPS; plaintext HTTP is accepted only for localhost or loopback IPs.
- HTTP redirects are disabled to prevent forwarding bearer credentials to another host.
- HTTP and transport failures are returned to the caller; no automatic retries occur.
- Per-agent timeouts remain owned by AgentEngine, while the HTTP client also enforces
  a request timeout.
- Request/response prompts and content are not logged.
- Provider responses with no choice or no text content fail explicitly.

## Acceptance criteria

1. The provider adapter is a separate crate and astra-core remains HTTP-independent.
2. A provider can be constructed from a non-secret TOML configuration and an environment key.
3. The adapter sends model, normalized messages, temperature, and max_tokens.
4. A successful response maps text, finish reason, and optional token usage.
5. HTTP errors include status context and do not reveal the configured API key.
6. Invalid provider configuration is rejected before execution.
7. A mock HTTP server test executes the adapter through AgentEngine.
8. Workspace formatting, tests, and Clippy pass with warnings denied on Windows.

## Deferred

- Server-sent event streaming and backpressure.
- Provider-specific request field variants.
- Retry, rate-limit, and circuit-breaker policy.
- Structured tool calls and multimodal content.
