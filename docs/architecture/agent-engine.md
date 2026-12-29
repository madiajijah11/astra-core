# Native Agent Engine — Architecture

## Objective

The Agent Engine owns agent identity, profile validation, provider routing,
execution boundaries, timeout handling, and normalized execution results.

It is an Astra subsystem. It must not embed or depend on Moltis, Hermes Agent,
or another agent runtime.

## First vertical slice

Milestone 2A implements one bounded, non-streaming execution cycle:

1. Resolve an immutable agent profile by agent ID.
2. Resolve the provider adapter by the profile's provider key.
3. Construct normalized system and user messages.
4. Execute through the provider-neutral ModelProvider contract.
5. Enforce a profile-level timeout.
6. Return normalized output, finish reason, usage, and elapsed time.

Milestone 2B.1 adds the first external HTTP adapter as a separate workspace
crate. The adapter depends on astra-core and implements ModelProvider; astra-core
does not depend on reqwest or any concrete provider protocol.

The initial registry is in-memory. Persistence and hot reload are deferred.

## Main contracts

- AgentProfile: identity, system prompt, model route, generation settings, timeout.
- ModelProvider: provider ID and asynchronous generation operation.
- ModelRequest: model name, normalized messages, neutral generation settings.
- ModelResponse: output, finish reason, optional token usage.
- AgentEngine: profile/provider registration and bounded execution.
- Provider adapter crate: translates the neutral contract to one external API protocol.

## Streaming semantics

- ModelStreamEvent contains text deltas and a terminal completion event.
- ModelEventStream is owned and provider-neutral; the core does not depend on HTTP or SSE.
- The Agent Engine enforces an absolute deadline across initial connection setup and stream consumption.
- Dropping the event stream cancels provider work.
- Providers that do not implement streaming receive an explicit unsupported-streaming error.

## Concurrency and failure behavior

- Agent profiles and provider adapters are stored behind asynchronous read/write locks.
- Locks are released before provider calls; unrelated agents can execute concurrently.
- Duplicate IDs are rejected rather than silently overwriting registrations.
- Unknown agents and missing providers fail before network work starts.
- Provider errors are propagated with context and API keys are redacted from provider
  error messages before they are surfaced.
- A timeout drops the provider future. The HTTP adapter relies on reqwest cancellation
  when its request future is dropped.
- No automatic retry is performed. Retry policy belongs to a later orchestration layer.

## Security boundaries

- Credentials do not belong in AgentProfile or ModelRequest.
- The HTTP adapter reads its API key from an explicitly configured environment variable.
- Provider configuration stores only the environment variable name, never the secret.
- Automatic HTTP redirects are disabled so bearer credentials are never forwarded to a redirect target.
- HTTPS should be used for remote providers; plain HTTP is appropriate only for
  trusted local development endpoints.
- Prompts and outputs are not logged by the engine or adapter.
- SSE event payloads are bounded to 1 MiB per event.
- There is no shell, browser, MCP, or arbitrary tool execution in this slice.
- Tool calls must later pass through a separate policy and approval engine.

## Explicitly deferred

- Additional provider-specific request/response variants.
- Retry policy, rate limits, and admission control.
- Multi-turn tool-use loop.
- Session persistence and conversation history (Milestone 2C).
- Memory retrieval and context assembly.
- Provider discovery and automatic model routing.
- Multi-agent orchestration and delegation.
- Durable queues and multi-node execution.

These are separate milestones, not implied capabilities of the first slices.

## Native Tool Engine boundary

Milestone 2C.4.1 adds Astra-owned tool definitions, JSON Schema input validation,
and an in-memory registry in `astra-core`. The registry exposes definitions
and input validation but not direct handler invocation. Policy-gated dispatch,
execution limits, and audit recording are implemented as the next Tool Engine
slice; provider adapters and ConversationService do not grant tool permissions.

## Governed tool dispatch

The 2C.4.2 dispatcher resolves a registered handler, validates JSON input,
evaluates the agent-aware policy, acquires a per-tool concurrency permit, writes
a sanitized `Started` audit event, and only then invokes the handler under a
deadline. Deny and approval-required decisions do not invoke handlers. Policy
errors and audit-start failures fail closed.

A timeout or cancellation after handler start does not imply rollback of an
external side effect. A `Started` audit record without a terminal record means
the outcome is interrupted or unknown. The in-memory audit sink is suitable
for tests and local development; durable cross-process audit is not part of
this slice.
