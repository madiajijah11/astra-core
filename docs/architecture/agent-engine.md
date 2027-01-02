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
- Every tool discovery and invocation must pass through the separate Tool Engine policy boundary.

## Explicitly deferred

- Additional provider-specific request/response variants.
- Retry policy, rate limits, and admission control.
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

## Bounded model/tool/model orchestration

Milestone 2C.5 adds `AgentToolUseService` as an orchestration layer above the
Agent Engine and governed Tool Engine. The Agent Engine remains responsible for
one provider call at a time; the orchestration service owns the bounded loop.

1. Discover registered definitions through the Tool Engine's policy discovery
   method. Only explicitly discoverable read-only tools are offered to the model.
2. Assign provider-safe aliases and retain the alias-to-ToolId mapping inside the
   orchestration boundary.
3. Execute one non-streaming model step through the provider-neutral contract.
4. Validate the complete returned call batch: call IDs must be valid and unique,
   names must be advertised aliases, and arguments must be JSON objects.
5. Dispatch each call sequentially through ToolEngine, which rechecks execution
   policy, input schema, deadline, concurrency, and audit preconditions.
6. Return the normalized tool exchange to the model for the next step.
7. Stop at the first final text response or when a configured bound/failure is hit.

The default loop limits are four tool rounds, eight tool calls in total, and four
calls in one model response. Hard ceilings prevent configuration from expanding
these bounds without review. The profile timeout also bounds the entire loop.

The OpenAI-compatible adapter maps the neutral contracts to non-streaming Chat
Completions function tools. Other provider adapters may implement the same neutral
contract. Streaming tool calls are explicitly unsupported in this milestone.

## Conversation persistence integration

The existing `ConversationService` constructor retains its original text-only
behavior. `ConversationService::with_tool_engine` opts into bounded tool use for
the non-streaming `run()` path. The final assistant answer is persisted using
the existing atomic durable-turn completion operation. Tool-use failures mark
the pending turn failed through the existing safe failure-code path.

The streaming `run_stream()` path remains text-only. Side-effecting tools are
excluded from model discovery, even when the policy allowlist contains them.
This avoids introducing model-driven external side effects before a durable
execution ledger and recovery/idempotency design exist.

## Durable native-tool execution ledger

Milestone 2C.6 adds a durable ledger through the existing ToolAuditSink boundary.
The SQLite session store implements both ToolAuditSink and ToolExecutionLedger,
so an application can share the same database pool for conversation state and
tool execution records.

The Tool Engine persists Started before invoking a handler. A durable sink uses
ToolCallId as a unique, single-use execution identity. A duplicate Started event
is rejected; ToolEngine therefore does not invoke the handler a second time for
the same identity. Completed, Failed, and Denied events create terminal states
or transition an existing Started record.

If a process stops after Started, the durable record remains Started. This is
deliberately ambiguous: the handler may not have begun, may have completed an
external effect, or may have stopped partway through. Recovery never retries
automatically. After confirming the prior worker is no longer active, a recovery
operator can mark the record Unknown and reconcile it as confirmed completed,
failed, or not executed. The call ID remains consumed after reconciliation.

Conversation tool-use call IDs are derived from the durable conversation TurnId
and call ordinal, not provider-generated call IDs. Repeating a request for the
same pending turn therefore reuses the same execution identities. A different
logical operation must receive a new scope.

This ledger provides at-most-once admission for one call ID, not exactly-once
external effects. It stores no tool input/output payloads, secrets, or raw
handler diagnostics. Side-effecting tools remain filtered from model discovery
until a separate approval and safe exposure milestone.

## Human approval for controlled side-effecting tools

Milestone 2C.7 adds a durable approval boundary without widening model tool
discovery. AgentToolUseService continues to advertise only read-only definitions.
A side-effecting tool is initiated by trusted host code, not selected for execution
by the model.

A native side-effecting handler must implement ToolHandler::approval_summary.
The method receives the schema-validated argument object and returns a bounded,
redacted preview intended for a human approval surface. The default method
fails closed. The host does not submit arbitrary model-authored summary text.

ToolEngine::request_approval binds the request to:
- the single-use ToolCallId,
- the registered ToolId,
- agent and optional session identity,
- the handler-generated preview,
- SHA-256 of canonicalized JSON arguments,
- a maximum 15-minute expiry.

JSON object keys are recursively sorted before hashing. Equivalent objects with
different key insertion order have the same digest; any changed value produces
a different digest. Raw arguments and outputs are not persisted in the approval
record.

A trusted host authenticates the human approver and then calls
ToolEngine::decide_approval. The engine stores the decision, approver identity,
and internally generated timestamp. The engine itself does not authenticate
the human identity and no public unauthenticated approval endpoint is provided.

ToolEngine::execute always rejects side-effecting tools. The explicit
execute_approved path revalidates the input and policy, consumes the matching
unexpired approval atomically, then writes the durable ToolExecutionLedger
Started event before entering the handler. The approval is single-use and is
bound to the exact call/tool/agent/session/argument digest. Repeated identical
decisions by the same approver are idempotent; conflicting decisions and
replayed/consumed approvals fail closed.

There is a deliberate fail-closed boundary between approval consumption and
the durable Started write. If the audit store is unavailable in that interval,
the approval can be consumed even though the handler is not called. The
approval must not be silently restored or retried. Once Started is committed,
an interrupted effect follows the Milestone 2C.6 Unknown/reconciliation protocol.
This is single-use admission, not an atomic transaction with an external system
and not exactly-once execution.

## Human approval for controlled side-effecting tools

Milestone 2C.7 adds a durable approval boundary without widening model tool
discovery. AgentToolUseService continues to advertise only read-only definitions.
A side-effecting tool is initiated by trusted host code, not selected for execution
by the model.

A native side-effecting handler must implement ToolHandler::approval_summary.
The method receives the schema-validated argument object and returns a bounded,
redacted preview intended for a human approval surface. The default method
fails closed. The host does not submit arbitrary model-authored summary text.

ToolEngine::request_approval binds the request to:
- the single-use ToolCallId,
- the registered ToolId,
- agent and optional session identity,
- the handler-generated preview,
- SHA-256 of canonicalized JSON arguments,
- a maximum 15-minute expiry.

JSON object keys are recursively sorted before hashing. Equivalent objects with
different key insertion order have the same digest; any changed value produces
a different digest. Raw arguments and outputs are not persisted in the approval
record.

A trusted host authenticates the human approver and then calls
ToolEngine::decide_approval. The engine stores the decision, approver identity,
and internally generated timestamp. The engine itself does not authenticate
the human identity and no public unauthenticated approval endpoint is provided.

ToolEngine::execute always rejects side-effecting tools. The explicit
execute_approved path revalidates the input and policy, consumes the matching
unexpired approval atomically, then writes the durable ToolExecutionLedger
Started event before entering the handler. The approval is single-use and is
bound to the exact call/tool/agent/session/argument digest. Repeated identical
decisions by the same approver are idempotent; conflicting decisions and
replayed/consumed approvals fail closed.

There is a deliberate fail-closed boundary between approval consumption and
the durable Started write. If the audit store is unavailable in that interval,
the approval can be consumed even though the handler is not called. The
approval must not be silently restored or retried. Once Started is committed,
an interrupted effect follows the Milestone 2C.6 Unknown/reconciliation protocol.
This is single-use admission, not an atomic transaction with an external system
and not exactly-once execution.

## Streaming tool execution and interruption recovery

Milestone 2C.8 extends the explicit ConversationService ToolEngine opt-in with
streaming model/tool/model orchestration. ModelProvider streams provider-neutral
ModelToolCallDelta values containing a call index and optional ID/name plus
argument fragments. The provider adapter does not invoke tools.

AgentToolUseService owns fragment assembly and enforces:
- A bounded argument buffer per call.
- Stable ID and name fragments for each index.
- A terminal provider completion before JSON parsing or dispatch.
- Valid object JSON, contiguous indexes, unique call IDs, and aliases advertised
  by the current read-only discovery snapshot.
- The configured call, round, and total execution deadlines.
- Sequential ToolEngine dispatch for ReadOnly tools only.

No partial function call is executable. EOF, malformed JSON, changed metadata,
unadvertised aliases, or a missing terminal completion fail before the batch is
dispatched. SideEffecting tools remain excluded from model discovery. 2C.7
approval continues to serve trusted-host initiated side effects only.

ConversationService.run_stream forwards text and transient tool status events.
The assistant response and durable turn completion are committed together only
after the final model step has completed. Tool output exchanges are passed to
the next model step in memory; they are not yet durable checkpoints.

Each logical tool call uses the stable TurnId plus a one-based ordinal as its
ToolCallId. Before resuming a pending tool-use turn, AgentToolUseService checks
all possible call IDs for that scope through ToolAuditSink.lookup_execution.
The SQLite and in-memory sinks implement this read. A custom sink with no
lookup support fails closed. If any call record exists, the pending turn is
marked tool_recovery_required and is not replayed, because the completed tool
result may not have been checkpointed for the next model step.

ToolEngine arms an in-flight execution guard after the durable Started event.
When a handler future is cancelled or its deadline/output boundary makes the
outcome uncertain, the guard attempts an Interrupted audit write. SQLite
transitions Started to Unknown. If the process crashes before the guard's
asynchronous audit write completes, the row remains Started and is handled by
the existing 2C.6 operator recovery flow. Neither state triggers automatic
replay.

A call record is enough to block replay, including Completed, Failed, Denied,
Started, or Unknown. This is deliberately conservative. A future checkpoint
milestone can persist tool results and resume from the next orchestration step;
2C.8 does not claim that capability or exactly-once execution of external
effects.

## Durable tool result checkpointing and resume

Milestone 2C.9 turns the 2C.8 streaming tool loop into a checkpointed
model/tool/model state machine.

Before dispatching a validated assistant tool-call batch,
AgentToolUseService writes a ToolBatchCheckpoint through ToolAuditSink.
It records stable TurnId/round ownership, agent/session, assistant content,
finish reason and usage, the validated model tool calls, their registered
ToolIds, and deterministic per-call execution IDs. Batch identity is
immutable; an identical save is idempotent and a conflicting save fails.

A successful checkpoint-aware ToolEngine invocation builds a
ToolResultCheckpoint. The storage adapter commits that result and the
execution-ledger Started-to-Completed transition in one transaction. Thus a
reader cannot observe a Completed execution without its corresponding result
checkpoint, or a result checkpoint whose ledger transition rolled back.

On resume, AgentToolUseService:
- Loads and validates every stored batch in round/ordinal order.
- Verifies TurnId, agent/session ownership, tool alias-to-ToolId binding,
  unique provider call IDs, and matching execution-ledger state.
- Restores results whose ledger rows are Completed.
- Executes only calls with no result checkpoint and no execution-ledger row.
- Rejects a ledger row without a result checkpoint, a result without a
  Completed ledger row, orphan execution records, and inconsistent checkpoint
  history as tool_recovery_required.
- Reconstructs previous ModelToolExchange values and requests the next model
  response without redispatching completed calls.

The final assistant message and durable conversation-turn completion remain a
single atomic ConversationService operation. Intermediate tool batches/results
are durable, but partial assistant response text is not independently written
as a conversation message.

SQLite schema v5 introduces tool_execution_batches and
tool_execution_results. Migrations from schema versions 0 through 4 remain
transactional. The result table references both the batch and the execution
ledger. record_completed_with_checkpoint updates the ledger and inserts the
result under the same SQL transaction.

**Data handling:** checkpoint tables persist model call arguments and JSON
tool outputs. These payloads may contain user data. This implementation does
not encrypt them at the application layer; SQLite inherits the host's file
permissions and storage protection. Deployments should protect the database
and backups, apply retention rules, and avoid returning credentials or
unnecessary sensitive data from tools. The process-local in-memory sink is
for tests and is not a durable recovery store.

A handler whose execution record exists without a result checkpoint remains
ambiguous and is never replayed. This is deliberately conservative: a crash
may have happened after a handler reached an external system but before its
result transaction committed. This milestone provides resumability from
atomically committed results, not exactly-once execution across arbitrary
external systems.

## Durable tool result checkpointing and resume

Milestone 2C.9 turns the 2C.8 streaming tool loop into a checkpointed
model/tool/model state machine.

Before dispatching a validated assistant tool-call batch,
AgentToolUseService writes a ToolBatchCheckpoint through ToolAuditSink.
It records stable TurnId/round ownership, agent/session, assistant content,
finish reason and usage, the validated model tool calls, their registered
ToolIds, and deterministic per-call execution IDs. Batch identity is
immutable; an identical save is idempotent and a conflicting save fails.

A successful checkpoint-aware ToolEngine invocation builds a
ToolResultCheckpoint. The storage adapter commits that result and the
execution-ledger Started-to-Completed transition in one transaction. Thus a
reader cannot observe a Completed execution without its corresponding result
checkpoint, or a result checkpoint whose ledger transition rolled back.

On resume, AgentToolUseService:
- Loads and validates every stored batch in round/ordinal order.
- Verifies TurnId, agent/session ownership, tool alias-to-ToolId binding,
  unique provider call IDs, and matching execution-ledger state.
- Restores results whose ledger rows are Completed.
- Executes only calls with no result checkpoint and no execution-ledger row.
- Rejects a ledger row without a result checkpoint, a result without a
  Completed ledger row, orphan execution records, and inconsistent checkpoint
  history as tool_recovery_required.
- Reconstructs previous ModelToolExchange values and requests the next model
  response without redispatching completed calls.

The final assistant message and durable conversation-turn completion remain a
single atomic ConversationService operation. Intermediate tool batches/results
are durable, but partial assistant response text is not independently written
as a conversation message.

SQLite schema v5 introduces tool_execution_batches and
tool_execution_results. Migrations from schema versions 0 through 4 remain
transactional. The result table references both the batch and the execution
ledger. record_completed_with_checkpoint updates the ledger and inserts the
result under the same SQL transaction.

**Data handling:** checkpoint tables persist model call arguments and JSON
tool outputs. These payloads may contain user data. This implementation does
not encrypt them at the application layer; SQLite inherits the host's file
permissions and storage protection. Deployments should protect the database
and backups, apply retention rules, and avoid returning credentials or
unnecessary sensitive data from tools. The process-local in-memory sink is
for tests and is not a durable recovery store.

A handler whose execution record exists without a result checkpoint remains
ambiguous and is never replayed. This is deliberately conservative: a crash
may have happened after a handler reached an external system but before its
result transaction committed. This milestone provides resumability from
atomically committed results, not exactly-once execution across arbitrary
external systems.


## Native memory context integration — Milestone 2D.6

The Memory Engine remains a separate provider/storage-neutral subsystem.
ConversationService can opt into `MemoryContextEngine` through a builder;
the existing constructors remain text/tool compatible when memory is not
configured. The context builder derives the retrieval namespace from the fixed
session agent identity, never from model output. Shared inclusion is an explicit
host setting and is disabled by default.

Recall is bounded by both record count and an estimated-token budget. The
result is injected as a separate system message after the registered agent
prompt and before conversation history/current input. Memory content is
serialized as JSON and labeled untrusted reference data; it cannot override
system/developer instructions. The current turn input is the retrieval query,
so the model does not select its own memory namespace or filters.

`HostMemoryWriteGate` is a separate host capability. The model-facing tool
registry is not given this capability. Agent-private writes must match the
host-selected agent ID; Shared writes and provenance origins require explicit
allowlisting. The default write policy denies all writes. No automatic
conversation extraction is performed.

The token count is currently a provider-neutral estimate based on UTF-8 byte
length, not an exact model tokenizer count. When the host configures a durable
`ConversationMemoryContextSnapshotStore`, the exact memory system message is
stored for the pending turn and restored on retry. Legacy hosts that configure
only `with_memory_context` retain the earlier ephemeral-retrieval behavior.


## Memory interoperability — Milestone 2D.7

Interoperability is an explicit host operation, not a second live memory
backend. The core defines a versioned JSON bundle and a strict Obsidian
Markdown formatter/parser. Both formats carry supported record metadata;
the imported namespace is omitted from the DTO and selected by the trusted
host. Imported provenance is normalized to Imported with a stable source
reference.

Export requires an explicit Shared or Agent scope and scans active,
unexpired records only. It is bounded and fails rather than silently producing
a partial bundle. Relationships are carried only when both endpoints are in
the export set; Supersedes is excluded because replaying it would mutate
lifecycle state.

Import is two-phase: preview builds a no-write plan, then the host separately
applies that plan through HostMemoryWriteGate. Source IDs map to deterministic
Astra IDs scoped by a host-defined source key. Exact retries are idempotent;
mismatched existing rows are conflicts and abort before writes. Shared import
requires explicit gate authorization. The CLI rejects filesystem symlinks,
uses safe generated note names, refuses file overwrites, and requires an
explicit confirmation flag for import.


## Memory source governance — Milestone 2D.9

A source key is a logical host-defined identity, never a filesystem path.
Sources are registered as Untrusted. A host operator must explicitly promote
the source to Trusted using an optimistic version and a required reason before
the CLI import path will authorize it. Blocked and unregistered sources are
denied. Trust transitions are appended to an immutable SQLite audit history
in the same transaction as the current source state.

Source trust is an integration authorization, not a factual rating. Imported
records retain Imported provenance, and source trust never increases memory
confidence or importance. The governance check runs before import-journal
creation and before any memory or relationship write. Preview remains
read-only so operators can inspect an untrusted source before approving it.
Existing write gates, host-selected namespaces, explicit confirmation,
insert-only conflict behavior, and import recovery remain in force.


Import capability is fail-closed when source governance is absent. A host may
still construct an interoperability engine for export and preview, but apply
requires an attached host-owned trust registry and an explicitly Trusted source.
There is no implicit trust bypass in the normal engine API.


## Memory source lineage — Milestone 2D.10

The lineage ledger links each registered external source item to one typed
Astra memory or relationship target. The source key is host-defined and the
external item identity is stored only as a SHA-256 fingerprint. No raw file
path, note ID, memory text, or credential enters the ledger.

Mappings are immutable and source-item-to-target uniqueness is enforced by the
store. The first observed outcome and optional import batch reference are
retained on replay. Import orchestration records lineage only after its
corresponding memory/import receipt succeeds. On retry, an existing receipt is
revalidated against the target and a missing lineage mapping is repaired
before the import batch can complete.

A source becoming Blocked prevents future imports but never triggers automatic
archive or deletion of its prior targets. Operators inspect the bounded
source/target/batch lineage query and then make any lifecycle decision through
the separate explicit memory review or lifecycle APIs.


## Memory lifecycle governance — Milestone 2D.11

Retention policy is metadata attached to a registered source, separate from a
memory's own expiry timestamp. The policy may enable an age-based review window
and source-block review. Changes are optimistic-versioned and append an
immutable event.

A lifecycle case snapshots one source trust version, one policy version, and
the source-lineage mappings for active imported memories. It includes no
memory body. Source-block and retention-due triggers only open cases; they do
not mutate memories.

Each case item requires an explicit Retain or Archive decision. Retain appends
a decision without changing the record. Archive validates the snapshot version
and source provenance, then archives the memory and writes the decision in the
same SQLite transaction. Stale memories are rejected. Archived content is not
purged, and relationships are not deleted. Schema v16 holds current retention
policies, append-only policy events, immutable case snapshots, and immutable
per-item decisions.


## Memory lifecycle automation — Milestone 2D.12

The lifecycle automation phase is composed into the existing durable
MemoryMaintenanceScheduler. It shares the parent schedule, runtime-managed
worker, SQLite store, lease, and fencing token. It does not spawn another
scheduler. Automation starts only when explicitly enabled in
`memory_maintenance.lifecycle_automation_enabled`.

Each parent run scans registered sources in stable order. A Blocked source may
open a source-blocked review; other registered sources may open retention-due
reviews when their policies define an age window. Previously reviewed source
fingerprints are excluded from later cases. Cases contain metadata only.

A run-keyed checkpoint persists the source cursor and counters. The lease and
fencing token are verified on checkpoint writes and reminder enqueue. A retry
resumes from the last completed source. Deterministic case and reminder IDs
make interrupted retries idempotent.

Pending cases enqueue one durable reminder per case/window. Reminder and
acknowledgement rows are immutable. Acknowledging a reminder only means the
operator saw it; it does not resolve the lifecycle review. No external
notification transport is invoked, and no memory is automatically retained,
archived, or deleted. SQLite schema v17 owns the automation checkpoint and
outbox.


## Durable memory-context replay — Milestone 2D.13

A host may opt a `ConversationService` into durable memory-context snapshots
through `with_durable_memory_context`. The service performs the normal
host-scoped, read-only retrieval once, then stores the exact rendered untrusted
reference-data system message before invoking the model. A snapshot is keyed
by `turn_id` and records the session/agent identity, SHA-256 query fingerprint,
retrieval timestamp, exact system message (or an explicit empty result), memory
IDs, token estimate, format version, and content checksum.

Both non-streaming `run()` and streaming `run_stream()` use the same path.
If a pending turn is resumed and its snapshot already exists, the service
validates the turn/query identity and reuses the stored system message without
running memory retrieval again. A changed, archived, expired, or newly created
memory therefore cannot alter the prompt of an already-started turn.

The SQLite adapter verifies that the turn is still pending and that the
caller's turn-lease fencing token is current inside the insert transaction.
Snapshots are immutable and one-per-turn. Repeating the insert for the same
turn/query returns the first persisted snapshot even if a later retrieval
would produce different content. A different query or turn identity is
rejected.

A snapshot contains the exact memory text already sent to the model; it is not
a redacted index-only record. It must be protected and retained with the same
care as conversation messages. The query fingerprint is a consistency binding,
not encryption. The SQLite schema v18 table
`conversation_memory_context_snapshots` has immutable update/delete triggers.
The v17-to-v18 migration is additive and preserves existing turns and memory
data.

Hosts using the legacy `with_memory_context` builder without attaching a
snapshot store remain source-compatible but do not receive deterministic
memory-context replay. Durable hosts should use
`with_durable_memory_context(memory_context, snapshot_store)`.


## Authenticated conversation HTTP API — Milestone 2D.14

The API host composes one configured `AgentProfile`, one matching
`OpenAiCompatibleProvider`, one `ConversationService`, and one SQLite store.
The same durable store is passed through the session/turn port, memory recall
port, and immutable memory-context snapshot port. API startup fails closed if
the provider ID does not match the agent profile or the configured bearer
token is absent/too short.

The `[conversation]` section is opt-in. When enabled, all conversation
endpoints require a deployment-level Bearer token loaded from the configured
environment variable. `/health` remains public. The host, not the HTTP client,
selects the agent profile and therefore the private memory namespace. Session
creation does not accept an agent ID from the request.

The initial routes are non-streaming and bounded:
- `POST /v1/sessions` creates a session for the configured agent.
- `POST /v1/sessions/{session_id}/turns` begins or resumes a durable turn
  using caller-supplied stable turn/message IDs.
- `GET /v1/sessions/{session_id}/messages` provides exclusive sequence-based
  pagination.

A pending retry reuses the turn's persisted creation timestamp and the
2D.13 per-turn memory snapshot. Completed and failed turns are terminal; clients
must inspect the persisted message history and create a new turn for a new
interaction. Request bodies and input sizes are bounded, session access is
restricted to the configured agent, and error responses do not include provider
prompts, credentials, or storage diagnostics.

This is a single-agent, deployment-token API, not a multi-tenant identity
system. The server binds to loopback by default. Network exposure requires a
trusted TLS-terminating proxy and secure handling of the bearer token. Fixed
windows limit each TCP peer to 120 total requests/minute, 10 failed
authentication attempts/minute, and 20 model turns/minute. The tracker is
bounded to 4,096 peer IPs and fails closed when exhausted. Client-supplied
forwarding headers are not trusted. Behind a reverse proxy, enforce
per-client limits at that proxy because the API sees the proxy's socket IP.
This milestone does not add SSE, user accounts, per-principal memory
namespaces, model-directed memory writes, or tool execution routes.

## Conversation SSE transport — Milestone 2D.15

The API adds `POST /v1/sessions/{session_id}/turns/stream`. It reuses the
same host-selected agent, bearer-token authentication, per-IP request and turn
limits, body bounds, durable turn IDs, and `ConversationService::run_stream`
path as the non-streaming endpoint. The HTTP layer maps provider-neutral
`ConversationStreamEvent` values to named SSE events without exposing
provider-specific frames.

Events are `text_delta`, `tool_execution_started`,
`tool_execution_completed`, `tool_execution_failed`, `completed`, and
`error`. The final `completed` event is sent only after the durable
assistant message and turn are committed. Stream errors are mapped to a
constant safe error code; provider diagnostics are not returned to the client.
Periodic keepalive comments and `Cache-Control: no-cache, no-transform` plus
`X-Accel-Buffering: no` reduce proxy buffering and idle connection drops.

The response is a POST-based SSE stream, intended for Fetch API
ReadableStreams; browser-native EventSource cannot attach the required JSON
request body. The server does not persist intermediate SSE events and does not
support `Last-Event-ID` replay. If the HTTP body is dropped before terminal
completion, Axum drops the core stream and provider work. The durable turn
remains Pending under its existing lease. A client resumes by repeating the
same POST with the exact same turn ID, user-message ID, assistant-message ID,
and input. The durable turn creation timestamp and 2D.13 memory snapshot are
reused; a worker lease must first expire before another worker can claim it.
Any tool execution already recorded by the durable ledger continues to use
the existing fail-closed replay policy.

This design gives deterministic turn recovery, not byte-for-byte replay of
partial SSE frames. Clients must clear the partial text accumulated from a
disconnected attempt before reading a retried stream.

## API native read-only tool runtime — Milestone 2D.16

When `conversation.tools.allowed_read_only_tools` is empty, the API constructs
a normal text-only ConversationService. Otherwise it creates a ToolRegistry,
registers only host-implemented read-only native handlers, and creates an
immutable ToolAllowlistPolicy bound to the configured agent ID. Tool IDs are
validated against the set implemented by the host; the model cannot register
tools, request a different agent, or expand the allowlist.

The first and only V1 API-native tool is `memory.search`. Its handler derives
the MemorySearchScope from the trusted ToolExecutionContext agent ID and uses
`include_shared = false`. There is no request field through which a client or
model can select a different namespace. Returned records are capped to five,
content is truncated, and provenance/content are labelled as untrusted
reference data. The JSON schema disallows extra input properties and bounds
the query and result count.

The tool engine uses the same SQLiteSessionStore as conversation turns for
ToolAuditSink and checkpoint persistence. ToolEngine discovery filters by
read-only execution class and explicit agent allowlist; execution authorizes
again. The registry enforces the handler schema, bounded input/output,
concurrency, and deadline. Tool execution IDs are bound to the durable turn
and fencing token.

For non-streaming tool use, execution lifecycle is durably audited. If a call
may have crossed the execution boundary and its result is uncertain, retry
fails closed; it is never invoked a second time automatically. For streaming
tool use, the complete model batch is persisted before dispatch. Each
successful result is committed atomically with its Completed ledger event.
Recovery verifies the batch, current definitions, execution ledger, and result
checkpoints, reuses completed results, and only dispatches calls proven not to
have started.

Tool discovery is disabled by default. The current allowlist accepts only
`memory.search`; shell, arbitrary file, unrestricted network, dynamic code,
and side-effecting handlers are not registered. This is a V1 host integration,
not a general plugin or MCP runtime.

When conversation and memory-maintenance workers are both enabled, config
validation requires their effective SQLite paths to resolve to the same
database file, so memory retrieval and maintenance cannot silently operate on
different stores.

## Operator surface and dependency readiness — Milestone 2D.17

`/health` remains a public liveness endpoint. `/ready` is also public but
returns only coarse dependency state: runtime running/not-running,
conversation API enabled/disabled, and SQLite ready/unavailable/not-configured.
When conversation is enabled, readiness executes a bounded one-second SQLite
`SELECT 1` probe. The endpoint never discloses database paths, agent IDs,
provider configuration, or credentials. An intentionally disabled
conversation API does not make a health-only process unready.

Authenticated operator routes use the deployment Bearer token and the same
per-peer request/authentication quotas:

- Session listing uses the existing indexed `SessionStore::list_sessions`
  contract, a maximum page size of 100, a maximum offset of 1,000,000, and an
  agent filter fixed by the host. Session detail verifies the same ownership
  boundary before returning metadata.
- Turn detail returns durable status, whether the current lease is active,
  its expiry time, and whether a Pending turn is currently recoverable. It
  does not return lease owner IDs or fencing tokens.
- Recoverable-turn listing uses the store's lease-aware
  `list_recoverable_pending_turns` query with a bounded page and an exclusive
  (created timestamp, turn ID) cursor. `PendingTurnQuery.agent_id` is applied
  inside storage before ordering, LIMIT, and cursor construction, so
  foreign-agent IDs and timestamps cannot enter results or page cursors.
- Memory inspection uses the native bounded retrieval contract with a
  host-created private-agent scope and `include_shared = false`. Query length
  is capped at 512 bytes; results are capped at 20; content is truncated to
  2,000 UTF-8 bytes. Provenance references and storage internals are not
  exposed, and result content is labeled untrusted reference data.

A middleware adds a server-generated `X-Request-Id` header to every response,
including errors and SSE responses. JSON errors contain stable machine-safe
codes (`bad_request`, `unauthorized`, `not_found`, `conflict`,
`rate_limited`, `upstream_error`, `service_unavailable`, or
`internal_error`) without raw provider, SQL, prompt, or secret details.
Durable turn IDs remain the correlation key for execution/recovery inspection.

The SQLite adapter exposes a lightweight `ping` query used by readiness.
This adds no schema migration and uses the existing SQLite v18 database.

## SQLite data operations and deployment — Milestone 2D.18

The storage crate exposes explicit backup, restore, and verification operations
without opening the application store or invoking schema migrations.

- `verify_database` opens an existing file read-only, reads
  `PRAGMA user_version`, validates the supported 0–18 range, runs
  `PRAGMA integrity_check`, and rejects any `PRAGMA foreign_key_check` rows.
  For an offline file without committed WAL frames it uses SQLite's immutable
  read-only mode; with a non-empty WAL it uses a normal read-only WAL-aware
  connection. It never changes journal mode or schema.
- `backup_database` first verifies the source, then runs SQLite
  `VACUUM INTO` against the live WAL database. This snapshots committed WAL
  content into a standalone SQLite file instead of copying only the main
  .sqlite file. The staged output is verified, flushed, and published through
  a no-overwrite hard link. Unix backup files use mode 0600.
- `restore_database` accepts only a self-contained verified backup. It
  refuses a non-empty WAL sidecar and refuses any existing destination. The
  staged copy is re-verified before publication. Restore preserves the source
  `user_version`; the normal application startup performs additive migration.

The CLI commands are `astra database backup`,
`astra database verify`, and `astra database restore --confirm`. Backup
and verify do not migrate. Restore does not migrate and never overwrites.
The operator stops the service before restore, preserves the current database
plus WAL/SHM sidecars, and restores to a new/empty path.

The first-run `astra check-config` path now performs the provider-boundary
checks required for V1: the configured conversation agent/provider profiles
must load, the model ID cannot be an example placeholder, agent provider ID
must match provider config ID, API and provider secret environment variables
must exist, the API token must be at least 32 bytes, and the API bind address
must be loopback. Remote access is through a TLS reverse proxy. This is a
single-host single-operator deployment model; the API still does not trust
forwarded client-IP headers.

The deployment runbook documents Linux systemd with pre-start config
validation, Nginx TLS/SSE proxying, Windows PowerShell start/stop and
backup/restore, file/secret permissions, the non-encryption-at-rest boundary,
retention, schema 0–18 upgrades, and backup-based rollback.
