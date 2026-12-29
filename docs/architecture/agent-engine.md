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

The initial registry is in-memory. Persistence and hot reload are deferred.

## Main contracts

- AgentProfile: identity, system prompt, model route, generation settings, timeout.
- ModelProvider: provider ID and asynchronous generation operation.
- ModelRequest: model name, normalized messages, neutral generation settings.
- ModelResponse: output, finish reason, optional token usage.
- AgentEngine: profile/provider registration and bounded execution.

## Concurrency and failure behavior

- Agent profiles and provider adapters are stored behind asynchronous read/write locks.
- Locks are released before provider calls; unrelated agents can execute concurrently.
- Duplicate IDs are rejected rather than silently overwriting registrations.
- Unknown agents and missing providers fail before network work starts.
- Provider errors are propagated with context.
- A timeout drops the provider future. Adapters should propagate cancellation to
  their HTTP transport where possible.
- No automatic retry is performed. Retry policy belongs to a later orchestration layer.

## Security boundaries

- Credentials do not belong in AgentProfile or ModelRequest.
- Provider adapters own credential lookup through a future credential interface.
- Prompts and outputs are not logged by the engine.
- There is no shell, browser, MCP, or arbitrary tool execution in this slice.
- Tool calls must later pass through a separate policy and approval engine.

## Explicitly deferred

- Streaming generation and backpressure.
- Multi-turn tool-use loop.
- Session persistence and conversation history.
- Memory retrieval and context assembly.
- Provider discovery and automatic model routing.
- Multi-agent orchestration and delegation.
- Rate limits, admission control, and durable queues.

These are separate milestones, not implied capabilities of the first slice.
