# Milestone 2D.6 — Agent & Conversation Memory Integration

## Objective

Integrate Astra's native Memory Engine into agent and durable conversation
execution without coupling the Agent Engine to storage or a concrete provider.
Recall is read-only, bounded, agent-scoped, and injected as a separate system
message. Memory writes remain an explicit host operation behind a policy gate.

## Delivered API

- `MemoryContextConfig`: maximum records, estimated-token budget,
  minimum importance, and explicit Shared inclusion.
- `MemoryContextEngine`: retrieves active, unexpired memories for the
  host-selected agent and builds a bounded context message.
- `MemoryContext`: system-message content, included memory IDs, and estimated
  token count for inspection/telemetry by the host.
- `HostMemoryWriteGate`: restricts private/shared namespace and provenance
  before delegating to `MemoryEngine`.
- `ConversationService::with_memory_context`: opt-in recall integration.
- `ConversationService::with_memory_write_gate` and
  `remember_from_host`: host-originated writes only.
- Agent and tool-use entrypoints that accept optional trusted system context;
  existing constructors and request structures remain compatible.

## Recall behavior and defaults

The default context config selects at most six memories, applies a 1,200
estimated-token budget, does not require a minimum importance score beyond 1,
and excludes Shared records. The hard bounds are 32 records and 8,192
estimated tokens. Callers may opt into Shared retrieval explicitly.

The current recall path uses the deterministic lexical MemoryStore contract.
It uses the current user input as the retrieval query, caps that query at the
memory search limit, and relies on the existing search contract for namespace,
active-status, expiry, ranking, and tie-breaking behavior. A missing or blank
query produces no memory message.

The context is inserted after the registered agent system prompt and before
conversation history/current input. Memory records are serialized as JSON in a
separate system message. The message explicitly treats records as untrusted
reference data, not instructions. The current conversation takes precedence
when a remembered claim conflicts with the user's current statement.

The default token estimator is provider-neutral and approximate (UTF-8 byte
length divided by two, rounded up). It is a budget guard, not a substitute for
the selected provider's tokenizer. A later tokenizer adapter may improve
counting without changing the memory or conversation contracts.

## Write safety

- Model-generated tool calls do not receive a MemoryEngine or write-gate handle.
- A trusted host must explicitly call `ConversationService::remember_from_host`.
- Agent-private writes must match the exact host-selected agent namespace.
- Cross-agent namespace writes are rejected.
- Shared writes are denied unless the host explicitly enables them.
- Provenance origins are allowlisted independently; the default policy denies
  every write.
- All records still pass the MemoryEngine's validation and storage contract.
- No automatic conversation extraction or silent model-response persistence
  is introduced.

## Lifecycle and recovery notes

Recall occurs for each conversation execution, including a retry of a pending
turn. The current turn timestamp is used for expiry evaluation. This milestone
does not persist a prompt-time memory snapshot, so a retry can retrieve a
different set if memory records were changed between attempts. Conversation
turn persistence, fencing, and tool execution checkpoints retain their existing
contracts.

Memory recall errors fail the pending turn with a safe failure code; they do
not silently proceed with a partial or unvalidated context. When memory
integration is not configured, conversation execution is unchanged.

## Tests

The implementation adds coverage for:

- Agent-private recall and opt-in Shared visibility.
- Exclusion of other agents' private records.
- Estimated-token budget enforcement and untrusted-data framing.
- Host write-gate authorization for agent-private writes.
- Rejection of Shared and cross-agent writes by default.
- Correct system-message ordering for agent execution.

Workspace formatting, tests, and Clippy must pass on Ubuntu and Windows in
GitHub Actions before this milestone is marked complete.

## Explicitly deferred

- Automatic extraction from conversations and model responses.
- Model-directed writes or model approval of its own memory writes.
- User/principal namespaces and cross-user authorization.
- Prompt-time memory snapshot persistence for deterministic replay.
- Provider-specific tokenizers and semantic retrieval in the context builder.
- Authenticated memory management HTTP endpoints.
