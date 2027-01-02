# Astra Core

A fully independent, provider-agnostic AI agent platform.

Astra Core owns its runtime, orchestration, agent execution, memory, tools, gateway,
scheduling, security, and observability. Other agent platforms may inform design
research, but they are not runtime dependencies.

## Current foundation

- `crates/astra-core`: runtime lifecycle, provider-neutral Agent Engine,
  conversation orchestration, governed Tool Engine, durable recovery, and native
  memory contracts.
- `crates/provider-openai-compatible`: separate HTTP adapter for Chat
  Completions-compatible generation, streaming, and normalized tool calls.
- `crates/storage-sqlite`: SQLx-backed durable sessions, turns, memory,
  governance/lifecycle records, tool audit/checkpoints, and memory snapshots.
- `apps/cli`: configuration checks, conversation recovery, memory
  interoperability, source governance, and lifecycle operations.
- `apps/api`: opt-in authenticated single-agent conversation REST/SSE API with
  durable SQLite sessions and memory-context replay. The API host does not yet
  wire the native Tool Engine; that is the next V1 milestone.
- `.github/workflows/ci.yml`: Ubuntu and Windows formatting, workspace tests,
  and Clippy with warnings denied.

**V1 finish line:** [scope, verified gaps, remaining milestones, and release checklist](docs/specification/astra-core-v1-scope-and-release-checklist.md).

## Native Agent Engine — Milestone 2A

The first vertical slice implements:

- Declarative agent profiles with TOML loading and validation.
- An in-memory registry for agents and provider adapters.
- An asynchronous provider-neutral `ModelProvider` contract.
- Normalized system/user message requests and model responses.
- Per-agent execution timeout.
- Execution results with finish reason, optional usage, and elapsed time.
- Mock-provider tests, with no external API credentials required.

## Provider adapter — Milestone 2B.1

The first external adapter is intentionally a separate workspace crate. It supports
the non-streaming Chat Completions request/response shape and can be registered
directly with AgentEngine.

Configuration example: `config/providers/openai-compatible.example.toml`.

Set the configured API key environment variable before running an application.
For example, PowerShell:

~~~powershell
$env:ASTRA_OPENAI_API_KEY = "your-api-key"
~~~

The key is read at adapter construction and is never stored in TOML or source
control. Use HTTPS for remote providers. Local HTTP endpoints are useful for
development and mock testing, but must not carry production credentials.

The adapter supports non-streaming and streaming Chat Completions requests,
including normalized function tool-call fragments. The Agent Engine enforces one
deadline across connection setup and stream consumption. The SSE parser handles
split transport chunks and CRLF/LF framing, with a 1 MiB limit per event. Core
milestones 2C.5–2C.10 add governed tool orchestration, durable checkpoints, and
worker recovery; 2D.13–2D.15 add durable memory-context replay and HTTP SSE.
The remaining V1 gap is wiring the governed Tool Engine into the API host.
Multi-agent orchestration remains outside V1.

## Requirements

- Rust stable toolchain (minimum version declared in the workspace manifest).
- Cargo.

## Validate locally

Run from repository root:

~~~powershell
.\scripts\validate.ps1
~~~

Equivalent individual commands:

~~~bash
cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo run -p astra-cli -- status
cargo run -p astra-cli -- check-config config/astra.example.toml
~~~

## Run the API

The default example configuration keeps the conversation API disabled. In that
mode only the public health endpoint is available. To enable conversations:

1. Copy `config/astra.example.toml` to a private local config file.
2. Set `[conversation].enabled = true`.
3. Replace `YOUR_MODEL_ID` in the configured agent profile.
4. Supply `ASTRA_API_TOKEN` and the provider key environment variable named by
   `config/providers/openai-compatible.example.toml` through your environment
   or secret manager.
5. Start Astra using the private config path:

~~~powershell
$env:ASTRA_CONFIG_PATH = ".\config\astra.local.toml"
cargo run -p astra-api
~~~

The API listens on `127.0.0.1:8787` by default. Health check:

~~~text
GET http://127.0.0.1:8787/health
~~~

When conversation is enabled, all `/v1/sessions` endpoints require
`Authorization: Bearer <ASTRA_API_TOKEN>`. Available routes:

- `POST /v1/sessions`
- `POST /v1/sessions/{session_id}/turns`
- `POST /v1/sessions/{session_id}/turns/stream`
- `GET /v1/sessions/{session_id}/messages`

This initial API is single-agent and single-operator, not multi-tenant.
Do not expose the service to an untrusted network without a trusted TLS
reverse proxy and secure token handling.

Optional environment variables:

- `ASTRA_CONFIG_PATH`: path to a TOML configuration file.
- `ASTRA_BIND_ADDR`: override the configured API bind address.
- `RUST_LOG`: override the configured tracing filter.

## Independence

Astra Core is an independent implementation. It does not embed, fork, wrap,
or require Moltis, Hermes Agent, Mnemosyne, or Obsidian.

## Native Tool Engine — Milestone 2C.4.1

The first native Tool Engine slice provides:

- Validated tool and tool-call identifiers.
- Provider-neutral tool definitions and an asynchronous handler contract.
- An in-memory registry with duplicate-registration protection.
- JSON Schema Draft 2020-12 validation with input-size limits.
- Local schema references while blocking external file and network references.

This slice registers, discovers, and validates tools but does not execute them.
The governed dispatcher, authorization policy, timeout enforcement, and audit
boundary are separate implementation work. Tool registration never grants
execution permission.

### 2C.4.2 — Governed tool dispatch

The Tool Engine now includes policy-gated execution with:

- Deny-by-default and explicit per-agent/tool allowlisting.
- Explicit denial and approval-required outcomes; approval-required never executes.
- Per-tool concurrency permits and execution deadlines.
- Input and output size limits.
- Sanitized audit events; a successful `Started` audit write is required before
  handler execution.
- Safe failure codes and explicit indication when execution has started and a
  side effect may therefore be uncertain.

Handler cancellation drops the in-process future. A `Started` event without a
terminal event records an interrupted or unknown outcome, not a success.

## Bounded Agent Tool Use — Milestone 2C.5

Astra now supports a bounded, provider-neutral model/tool/model loop:

- The Tool Engine exposes only policy-approved **read-only** tool definitions to
  the model. Discovery is not an execution grant; every call is authorized again
  by the Tool Engine.
- Provider-facing function names are stable aliases mapped to registered Astra
  ToolIds. Model-returned call IDs and JSON object arguments are validated before
  dispatch.
- Tool calls execute sequentially through the governed Tool Engine.
- The loop has explicit limits for rounds, total calls, calls per round, exposed
  definitions, and total execution time.
- Tool results return to the model as structured tool exchanges. Only the final
  assistant response is returned to ConversationService for durable completion.
- `ConversationService::with_tool_engine` explicitly enables bounded tool use
  for both `run()` and `run_stream()`; the plain constructor remains text-only.
- The streaming path assembles provider fragments and validates the complete
  function-call batch before any tool is dispatched.

Side-effecting tools are deliberately not offered to the model. Trusted-host
human approval and the durable execution ledger are now implemented for
host-initiated actions. Model-mediated side effects, automatic retries,
and multi-agent delegation remain out of scope.

## Cross-platform CI

Every push and pull request to `main` runs the workspace checks on:

- Ubuntu latest.
- Windows Server 2022.

Both runners use Rust 1.100.1 and run formatting, the complete workspace test
suite, and Clippy with warnings denied. A local Windows validation run remains
useful at milestone boundaries, but is no longer required for every commit.

## Durable Tool Execution & Recovery — Milestone 2C.6

The SQLite adapter now implements Astra's durable tool-execution ledger and
sanitized audit sink:

- A call ID is a single-use execution identity. SQLite rejects any second
  Started event with the same ID before the handler is invoked.
- Started is committed before handler execution. Completed and Failed are
  recorded as terminal transitions.
- A Started row left after a process interruption is unresolved, not presumed
  failed. It can be marked Unknown and explicitly reconciled by an operator.
- Conversation tool-use call IDs are scoped to the durable TurnId and ordinal,
  so retries of the same logical turn do not receive fresh execution identities.
- Ledger storage contains no raw input, output, credentials, or handler
  diagnostics. It stores only call/tool/agent/session identity, state, timestamps,
  duration, and safe failure or reconciliation codes.

This is at-most-once admission per call ID, not exactly-once execution of an
external side effect. The ledger never automatically retries or replays an
Unknown execution. Before marking a record interrupted, the owner must ensure
the old worker is no longer active. Human approval and model exposure of
side-effecting tools remain separate milestones.

## Human Approval & Controlled Side-Effecting Tool Execution — Milestone 2C.7

Astra now supports host-initiated, human-approved execution for native
side-effecting tools:

- ToolHandler approval summaries are generated by registered native code.
  The default implementation fails closed.
- Approval requests bind one ToolCallId, ToolId, agent/session, and the SHA-256
  digest of the canonical JSON argument object. Raw arguments are not stored.
- Approvals expire after at most 15 minutes and can be approved or rejected by
  a trusted host after it authenticates the human approver.
- Approval decisions retain approver identity and timestamps. Identical
  decision retries by the same approver are idempotent.
- A matching approval is consumed once before the durable ToolExecutionLedger
  Started event. A changed argument, different call/tool/session, expired or
  rejected approval, and a replay are rejected.
- Direct ToolEngine.execute still rejects side-effecting tools. The host must
  call execute_approved with the matching approval.
- Side-effecting tools remain excluded from model discovery. This milestone
  does not add unauthenticated approval endpoints or model-directed external
  actions.

The Tool Engine does not authenticate human identities. The host application
must authenticate and authorize the approver before calling the decision API.
The SQLite record preserves the approval decision, approver, preview, timestamps,
and one-time consumption state; it does not store raw arguments or outputs.

An approval consumed immediately before a durable Started write may be spent
without the handler running if the audit store is unavailable. This intentionally
fails closed. After Started is durable, crash recovery follows the explicit
Unknown/reconciliation process from Milestone 2C.6. The design provides
single-use admission per approval and CallId, not exactly-once external effects.

## Streaming Tool Execution & Recovery — Milestone 2C.8

The optional ConversationService tool-use path now supports streaming
model/tool/model orchestration for policy-approved ReadOnly tools:

- Provider-neutral ModelToolCallDelta events carry indexed fragments of call
  IDs, function names, and JSON arguments. Provider fragments are assembled
  in memory; no tool executes until the model stream emits terminal completion.
- The complete batch is checked for contiguous indexes, valid unique IDs,
  advertised aliases, object arguments, and configured round/call limits
  before its first dispatch.
- ReadOnly tools execute sequentially through ToolEngine and return as
  structured tool exchanges to the next model step. SideEffecting tools remain
  absent from model discovery; the 2C.7 trusted-host approval path stays
  separate.
- ConversationService forwards text and transient tool status events and
  persists only the final assistant message with atomic turn completion.
- A cancelled in-flight handler is marked Unknown through the Interrupted
  audit event when the process runtime is still available. A hard process crash
  may leave Started for the existing explicit 2C.6 recovery procedure.
- Tool execution records are not yet result checkpoints. If a pending turn has
  any call record, a retry fails closed with tool_recovery_required rather than
  replaying a possibly completed operation. A turn with no tool execution
  record can still resume with its stable TurnId and message IDs.

The streaming path requires an audit sink that supports execution lookup.
SQLite and the in-memory test sink implement this port; a custom sink that
keeps the default unsupported lookup fails closed before model generation.
The in-memory sink is process-local and is not a substitute for durable SQLite
recovery in production.

A ToolExecutionStarted stream notification is a transient dispatch status, not
a durable success receipt. The durable ledger is authoritative for execution
state. This milestone does not add tool-result checkpoints, automatic retries,
parallel tool calls, model-directed side effects, or exactly-once guarantees
for external systems.

## Durable Tool Result Checkpointing & Resume — Milestone 2C.9

Streaming tool-use turns now persist enough state to continue after interruption:

- A complete, validated model tool-call batch is saved before the first handler
  is dispatched. The batch binds the TurnId, agent/session, round, model call
  IDs, deterministic Astra execution IDs, tool IDs, arguments, and assistant
  content for that round.
- Each successful tool output is stored in the same SQLite transaction that
  changes the matching execution-ledger row from Started to Completed.
- On resume, previously checkpointed results are restored into the model/tool
  exchange. Only calls with no result checkpoint and no execution-ledger row
  are eligible for dispatch.
- An execution record without its result checkpoint, a result without a
  matching Completed ledger row, changed tool bindings, or inconsistent
  checkpoints fail closed with tool_recovery_required.
- The final assistant response is still persisted atomically with completion
  of the conversation turn.

SQLite schema v5 adds tool_execution_batches and
tool_execution_results; legacy databases migrate transactionally. The
in-memory audit sink implements the same contract for tests only and does not
survive process restart.

**Checkpoint privacy:** batch arguments and tool result JSON are persisted in
the SQLite database. They are not encrypted by this layer. Protect the database
and its backups with appropriate filesystem permissions, disk/backup
encryption, access controls, and retention policy. Tool handlers should avoid
returning credentials or unnecessary sensitive data.

## Durable Tool Result Checkpointing & Resume — Milestone 2C.9

Streaming tool-use turns now persist enough state to continue after interruption:

- A complete, validated model tool-call batch is saved before the first handler
  is dispatched. The batch binds the TurnId, agent/session, round, model call
  IDs, deterministic Astra execution IDs, tool IDs, arguments, and assistant
  content for that round.
- Each successful tool output is stored in the same SQLite transaction that
  changes the matching execution-ledger row from Started to Completed.
- On resume, previously checkpointed results are restored into the model/tool
  exchange. Only calls with no result checkpoint and no execution-ledger row
  are eligible for dispatch.
- An execution record without its result checkpoint, a result without a
  matching Completed ledger row, changed tool bindings, or inconsistent
  checkpoints fail closed with tool_recovery_required.
- The final assistant response is still persisted atomically with completion
  of the conversation turn.

SQLite schema v5 adds tool_execution_batches and
tool_execution_results; legacy databases migrate transactionally. The
in-memory audit sink implements the same contract for tests only and does not
survive process restart.

**Checkpoint privacy:** batch arguments and tool result JSON are persisted in
the SQLite database. They are not encrypted by this layer. Protect the database
and its backups with appropriate filesystem permissions, disk/backup
encryption, access controls, and retention policy. Tool handlers should avoid
returning credentials or unnecessary sensitive data.


## Conversation Worker Leases & Recovery — Milestone 2C.10

Astra now protects durable conversation work with expiring worker leases and
monotonically increasing fencing tokens:

- ConversationService acquires a lease for each pending turn and must present
  the current lease to complete or fail it.
- Conversation-owned tool events and checkpoints carry the stable TurnId and
  fencing token. SQLite checks the active fence and the turn's agent/session
  ownership in the same transaction as each durable write.
- A stale worker cannot create a Started record or write a terminal ledger
  transition after another worker takes over the lease.
- Recovery lists turns with no active lease, claims a new fence, and changes
  remaining Started tool executions to Unknown. It never automatically retries
  an uncertain call.
- Unknown executions require explicit operator reconciliation. Their ToolCallId
  remains consumed.

SQLite schema v6 adds `conversation_turn_leases` and fencing-token columns to
the durable tool batch/result checkpoint tables. Existing v5 databases migrate
transactionally without deleting checkpoint data.

The CLI requires the exact SQLite path:

```powershell
cargo run -p astra-cli -- recovery list --database-path .\data\astra.sqlite
cargo run -p astra-cli -- recovery prepare --database-path .\data\astra.sqlite <TURN_ID>
cargo run -p astra-cli -- recovery reconcile --database-path .\data\astra.sqlite <CALL_ID> --resolution not-executed --confirm
```

Recovery does not restart the conversation or invoke a tool. Fencing protects
Astra's durable state, not already-running external operations. It does not
provide exactly-once effects for arbitrary third-party systems.


## Native Memory Engine — Milestone 2D

Milestone 2D establishes an Astra-owned memory domain and retrieval contract.
Memory namespaces are explicit:

- Shared: visible to all agents when shared retrieval is requested.
- Agent(agent_id): private to one agent; other agents cannot retrieve it.

Records retain type, provenance, confidence, importance, tags, expiry, status,
and optimistic version. Memory updates require the expected version; archive
removes a record from normal retrieval without hard-deleting its content.

The retrieval contract is deterministic, Unicode-aware lexical search with
structured filters, backed by a durable SQLite adapter (schema v7). Memory
records and tags are committed transactionally; updates use optimistic
versions, reads preserve a consistent SQLite snapshot, and result ordering is
stable before limits are applied. Embeddings/vector retrieval, automatic
extraction from conversations, memory consolidation, and import/synchronization
workflows are intentionally separate phases. Astra does not automatically convert model output into trusted
memory; a caller must explicitly persist a record with its provenance.

See docs/specification/milestone-2d1-native-memory-domain.md for the first
implementation slice and the 2D roadmap.


### Embedding provider boundary

The core also defines provider-neutral embedding contracts: explicit provider,
model, and vector-space identities; separate Query and Document purposes;
validated finite vectors; and cosine similarity. No embedding vendor is selected
or required. Durable vector storage, semantic recall, and hybrid ranking remain
separate implementation slices.


Durable memory vectors were introduced in SQLite schema v8 and remain bound to
exact provider/model/vector-space identity and a SHA-256 digest of the memory
content. Schema v9 added explicit memory graph relationships; schema v10 adds
the durable memory review queue; schema v11 adds source snapshots for reviewed
memory consolidation proposals.
Semantic retrieval excludes stale vectors and enforces the same namespace,
active-status, and expiry boundaries as lexical recall. The current SQLite
semantic search is an exact scan; a vector index is a later optimization.


Hybrid Memory Retrieval combines deterministic lexical ranking and optional
semantic candidates with weighted Reciprocal Rank Fusion. Both branches run in
parallel, return inspectable branch ranks/scores, and share the same namespace,
lifecycle, expiry, and structured-filter boundaries. Lexical-only fallback is
explicit and is used only when no vector store is configured.


### Memory relationships and supersession

Memory records can carry explicit `RelatedTo`, `Contradicts`, `DerivedFrom`, and
`Supersedes` links. Supersession archives the older record atomically with its
relation, preserving history rather than silently overwriting it. Private-agent
relationships cannot cross namespace boundaries.


SQLite schema v9 implements durable memory relations. RelatedTo and Contradicts
are symmetric; DerivedFrom and Supersedes are directed. Relationship endpoints
must share the exact namespace. Explicit supersession creates the relation and
archives the target atomically with optimistic version checking. The original
memory content remains preserved.

### Memory review queue

SQLite schema v10 adds a durable review queue. Submitted candidates remain
separate from active memories and are excluded from lexical and semantic recall.
A caller must explicitly approve a candidate before an active MemoryRecord is
created. Approval and candidate status transition commit atomically; rejection
records reviewer metadata and a bounded reason without creating an active
memory. Review decisions use optimistic versions and stable idempotency.
The core MemoryReviewEngine validates requests and results; it does not
authenticate reviewers or expose an HTTP endpoint by itself.



### Memory deduplication and consolidation

The provider-neutral \`MemoryDeduplicationEngine\` analyzes a bounded candidate
pool using normalized exact-content matches, lexical Jaccard similarity, and
optional semantic similarity supplied from a compatible embedding search.
It reports evidence and never mutates active memories. Archived, expired,
cross-namespace, and (by default) cross-kind candidates are excluded.

A selected group can become a \`MemoryConsolidationPlan\`. The review candidate
persists each source memory's ID, expected version, content SHA-256, namespace,
kind, provenance, timestamps, and duplicate evidence. Schema v11 adds the
serialized source snapshots while defaulting legacy review rows to an empty
source list.

Approval rechecks every source snapshot inside the SQLite transaction. It
creates the replacement memory, adds \`DerivedFrom\` and \`Supersedes\` lineage
relationships, archives every source, and marks the review approved atomically.
A changed or missing source aborts the entire transaction. Rejection leaves
all source memories active. Original source records are retained as archived
history; consolidation never hard-deletes them.


### Memory consolidation workflow

The core exposes an invocation-driven batch runner that combines duplicate
analysis with the existing memory review queue. Each batch is bounded to 32
proposals and 256 total lexical/semantic candidate records. Items with fewer
than two eligible source matches are reported but not submitted. For qualifying
items, the runner selects up to ten sources and persists a proposal with a
deterministic review ID derived from the stable run ID, proposed memory, and
source snapshots.

Retries of an identical run are idempotent, including after partial batch
failure. Each proposal is persisted independently; a batch is not one large
transaction. The runner does not mutate active memories. Approval remains
explicit and uses the atomic source validation/lineage/archive transaction
described above.

The workflow is now driven by the native maintenance scheduler described
in [Milestone 2D.5.5](docs/specification/milestone-2d5-5-native-memory-maintenance-runtime.md).
SQLite schema v12 persists schedule definitions, run state, scan cursors,
retry metadata, and fenced worker leases. The API can run the scheduler as a
runtime-managed task when `[memory_maintenance].enabled = true`; it is disabled
by default. The SQLite candidate source performs bounded lexical retrieval and
submits proposals to the review queue. It does not mutate active memories.
Semantic candidate retrieval, reviewer authentication, and review HTTP routes
remain outside this milestone.


### Agent Memory Context — Milestone 2D.6

ConversationService can optionally recall a bounded set of active, unexpired
memories for the session's fixed agent and inject them as a separate system
message. The default is six memories, a 1,200 estimated-token budget, and no
Shared namespace inclusion. Memory records are framed as untrusted reference
data. The current estimator is provider-neutral and approximate rather than an
exact model tokenizer.

Memory writes are host-only. A separate write gate checks the exact agent
namespace, Shared-write opt-in, and provenance allowlist. The default gate
denies all writes; model-directed writes and automatic conversation extraction
are not enabled. See
`docs/specification/milestone-2d6-agent-conversation-integration.md`.


### Memory Import/Export & Interoperability — Milestone 2D.7

Astra provides a versioned JSON interchange bundle and an Obsidian Markdown
format. Export is explicit and bounded to an Agent or Shared scope. Import
always runs as preview then explicit apply; the host chooses the destination
namespace, imported records receive Imported provenance, deterministic IDs,
and conflicting external edits are never silently merged. The CLI supports
JSON files and Obsidian Markdown directories:

```powershell
cargo run -p astra-cli -- memory export --database-path .\data\astra.sqlite --format obsidian --scope agent --agent-id assistant --output .\exports\assistant
cargo run -p astra-cli -- memory preview-import --database-path .\data\astra.sqlite --format obsidian --input .\exports\assistant --source-key obsidian-main-vault --agent-id assistant
cargo run -p astra-cli -- memory import --database-path .\data\astra.sqlite --format obsidian --input .\exports\assistant --source-key obsidian-main-vault --agent-id assistant --confirm
```

Archived/expired memory replay, automatic merge, bidirectional sync, watchers,
arbitrary Markdown conventions, and runtime dependencies on external stores
remain out of scope. See
docs/specification/milestone-2d7-memory-interoperability.md.

### Memory Import Journal & Recovery — Milestone 2D.8

Explicit CLI imports are journaled in the same SQLite database as native
memories. The journal stores source/scope metadata and immutable per-record and
per-relationship receipts, never memory content or raw external source IDs.
Receipt identifiers are SHA-256 fingerprints. Repeating the same import
resumes its existing batch; an exact completed batch returns its prior result,
while changed target data blocks further writes rather than overwriting it.

Inspect import history and one batch:

```powershell
cargo run -p astra-cli -- memory import-batches --database-path .\data\astra.sqlite --source-key obsidian-main-vault --limit 20
cargo run -p astra-cli -- memory import-batch --database-path .\data\astra.sqlite --batch-id imp-<64-hex-digest>
```

The import journal was introduced in schema version 13 and source trust
governance in version 14. Later memory lifecycle and conversation milestones
additive-migrate the same database; the current schema is version 18. Embedded
hosts may omit adapters explicitly; the CLI configures the import journal and
source governance. See
docs/specification/milestone-2d8-memory-import-journal.md.

### Memory Source Governance & Trust Controls — Milestone 2D.9

External source keys must be registered before they can import. Registration
always starts as `Untrusted`; only an explicit, version-checked transition to
`Trusted` authorizes import. `Blocked` revokes import permission. Every trust
decision records the actor, reason, timestamp, and version in an append-only
history. Trust authorizes a source integration; it does not make that source's
memory claims true.

Manage sources and trust history:

```powershell
cargo run -p astra-cli -- memory register-source --database-path .\\data\\astra.sqlite --source-key obsidian-main-vault --label "Primary Obsidian vault" --actor-id operator --reason "Registered for explicit review"
cargo run -p astra-cli -- memory set-source-trust --database-path .\\data\\astra.sqlite --source-key obsidian-main-vault --trust trusted --expected-version 1 --actor-id operator --reason "Reviewed ownership and import boundary"
cargo run -p astra-cli -- memory sources --database-path .\\data\\astra.sqlite --limit 50
cargo run -p astra-cli -- memory source-history --database-path .\\data\\astra.sqlite --source-key obsidian-main-vault --limit 50
```

Every import path requires a source governance adapter and fails closed if
one is missing. The CLI always supplies it, enforcing source trust before
creating an import journal batch or writing memories. Preview remains read-only
and reports untrusted sources. SQLite schema version 14 stores current source policy and
immutable trust-decision history. See
docs/specification/milestone-2d9-memory-source-governance.md.


### Memory Source Lineage Ledger — Milestone 2D.10

Astra records which external source item first mapped to each imported memory
or relationship. Source IDs are stored as SHA-256 fingerprints, not raw IDs or
paths. Mappings are append-only and idempotent; a source item cannot silently
move to a different Astra target. Import apply requires both source governance
and a lineage store. Journaled CLI imports also link lineage to the durable
import batch, and retries repair a missing lineage record before completion.

Inspect source mappings, the origin of one memory, or one import batch:

```powershell
cargo run -p astra-cli -- memory source-lineage --database-path .\\data\\astra.sqlite --source-key obsidian-main-vault --limit 50
cargo run -p astra-cli -- memory memory-lineage --database-path .\\data\\astra.sqlite --memory-id <memory-id> --limit 20
cargo run -p astra-cli -- memory batch-lineage --database-path .\\data\\astra.sqlite --batch-id imp-<64-hex-digest> --limit 100
```

Blocking a source stops future imports but does not automatically delete or
archive its existing memories. SQLite schema v15 adds the durable lineage
ledger. See docs/specification/milestone-2d10-memory-source-lineage.md.


### Memory Lifecycle Governance — Milestone 2D.11

Source retention is configured as a versioned, auditable policy. A Blocked
source or a retention-due source can open a read-only review case; this does not
change active memories. Each memory requires an explicit `retain` or
`archive` decision. Archive checks the snapshot memory version and imported
source provenance, then updates the memory and appends the decision in one
SQLite transaction. No memory content is deleted automatically.

```powershell
cargo run -p astra-cli -- memory set-source-retention-policy --database-path .\data\astra.sqlite --source-key obsidian-main-vault --retention-days 365 --review-on-block true --actor-id operator --reason "Annual source review"
cargo run -p astra-cli -- memory open-source-lifecycle-review --database-path .\data\astra.sqlite --source-key obsidian-main-vault --trigger retention-due
cargo run -p astra-cli -- memory source-lifecycle-case --database-path .\data\astra.sqlite --case-id lcs-<64-hex-digest>
cargo run -p astra-cli -- memory decide-source-lifecycle-item --database-path .\data\astra.sqlite --case-id lcs-<64-hex-digest> --source-fingerprint srcm-<64-hex-digest> --expected-memory-version 1 --decision retain --actor-id operator --reason "Keep after review"
```

SQLite schema v16 adds source retention policies, audit events, immutable
lifecycle case snapshots, and per-memory lifecycle decisions. See
docs/specification/milestone-2d11-memory-lifecycle-governance.md.


### Memory Lifecycle Automation — Milestone 2D.12

Lifecycle automation runs as an optional phase of the existing memory
maintenance worker. It scans registered sources in stable order, opens
read-only review cases for Blocked sources or retention-due records, and
creates durable reminder outbox entries for pending reviews. It never makes
Retain/Archive decisions and never archives or deletes a memory automatically.

The worker uses the parent maintenance run's lease and fencing token.
Automation checkpoints resume after the last persisted source. Reminder
entries are idempotent per case and reminder window. Acknowledging a reminder
marks only that notification as seen; the underlying lifecycle case remains
pending until its items receive explicit decisions.

Enable in `[memory_maintenance]` only after native maintenance is enabled:

```toml
lifecycle_automation_enabled = true
lifecycle_reminder_interval_ms = 604800000
lifecycle_max_sources_per_run = 99
```

Inspect and acknowledge reminders:

```powershell
cargo run -p astra-cli -- memory lifecycle-reminders --database-path .\data\astra.sqlite --limit 50
cargo run -p astra-cli -- memory acknowledge-lifecycle-reminder --database-path .\data\astra.sqlite --reminder-id lrm-<64-hex-digest> --actor-id operator --reason "Review notification seen"
```

SQLite schema v17 adds durable automation checkpoints, reminder outbox entries,
and immutable reminder acknowledgements. The outbox is local; no external
notifications are sent. See
docs/specification/milestone-2d12-memory-lifecycle-automation.md.


### Durable Memory Context Snapshots — Milestone 2D.13

When a host enables durable memory context on `ConversationService`, Astra
stores one immutable snapshot per pending turn before the first model request.
The snapshot includes the exact untrusted-data system message supplied to the
provider, memory IDs, retrieval timestamp, query fingerprint, format version,
and a content checksum. Empty retrieval is also persisted, so a retry cannot
suddenly gain memory context that did not exist during the original attempt.

After a process interruption, `run()` and `run_stream()` restore the saved
snapshot instead of querying the current memory store again. Updating, expiring,
or archiving a memory after the original attempt therefore does not change the
prompt for that turn. The snapshot is bound to the pending turn's lease and
fencing token and is insert-only in SQLite.

The exact system message is a copy of memory content already supplied to the
model. Protect the snapshot table with the same database access controls,
retention, and backup handling as conversation records. The query fingerprint
is a consistency identifier, not encryption. Hosts that use the legacy
`with_memory_context` builder without a snapshot adapter retain the previous
ephemeral-retrieval behavior.

For durable recovery, configure the SQLite store as both the conversation
store and memory-context snapshot store:

```rust
let conversation = ConversationService::new(agent_engine, sqlite_store.clone())
    .with_durable_memory_context(
        Arc::new(memory_context_engine),
        sqlite_store.clone(),
    );
```

SQLite schema v18 adds `conversation_memory_context_snapshots`, with immutable
update/delete triggers and a session index. Migration from v17 preserves
existing sessions, pending turns, memories, source lineage, and lifecycle data.
See docs/specification/milestone-2d13-durable-memory-context-snapshots.md.


### Authenticated Conversation HTTP API — Milestone 2D.14

The API can opt into one host-selected agent profile and an authenticated,
durable conversation service. The session store, memory context engine, and
2D.13 snapshot adapter share the same SQLite database. A pending turn reuses
its original memory snapshot after interruption.

Enable `[conversation]` in `config/astra.example.toml`, configure the agent
model/provider IDs to match, and supply both credentials through environment
variables. The API token must contain at least 32 printable ASCII bytes:

Configure `ASTRA_API_TOKEN` and `ASTRA_OPENAI_API_KEY` in the process
environment or a secret manager before starting the API:

```powershell
cargo run -p astra-api
```

The example agent profile uses `YOUR_MODEL_ID`; replace it with the model
served by the configured OpenAI-compatible endpoint. Never put API keys or
bearer tokens in TOML, source control, request logs, or command history.

Conversation routes require `Authorization: Bearer $ASTRA_API_TOKEN`:

- `POST /v1/sessions` — create a session. The host selects the configured
  agent; clients cannot choose another agent namespace.
- `POST /v1/sessions/{session_id}/turns` — execute a durable non-streaming
  turn using caller-supplied stable turn/message IDs.
- `POST /v1/sessions/{session_id}/turns/stream` — stream a durable turn over
  Server-Sent Events using the same stable request IDs.
- `GET /v1/sessions/{session_id}/messages?limit=50&after_sequence=0` —
  retrieve a bounded message page.

`/health` remains public. The API binds to loopback by default. When exposing
it beyond a trusted local machine, terminate TLS at a trusted reverse proxy
and protect the deployment token as a high-privilege credential. The API
applies fixed-window limits per TCP peer IP: 120 requests/minute, 10 failed
authentication attempts/minute, and 20 model turns/minute. The tracker is
bounded to 4,096 peer IPs and fails closed if exhausted. Behind a reverse
proxy, the app sees the proxy's peer address; configure equivalent per-client
limits at the trusted proxy rather than trusting arbitrary forwarding headers.
The API is single-agent and deployment-token scoped; it does not provide
user/principal isolation or per-user authorization. Streaming clients use
Fetch with a POST response body; native browser EventSource cannot send the
required JSON request body. SSE sends live events only and does not persist an
event log or support `Last-Event-ID` replay. If a client disconnects before
completion, retry the same POST with exactly the same turn/message IDs and
input. The durable turn and memory snapshot are reused after the old worker
lease expires; clients should use bounded exponential backoff while the turn
is still leased.

The service always configures `with_durable_memory_context`, so memory
snapshots are stored before model execution and replayed on pending-turn
recovery. See
docs/specification/milestone-2d15-conversation-sse-streaming.md.

### Conversation SSE Streaming — Milestone 2D.15

The API exposes `POST /v1/sessions/{session_id}/turns/stream` and requires
the same Bearer token, stable turn/message IDs, and body limits as the
non-streaming endpoint. It returns `text/event-stream` with periodic keepalive
comments and these event names:

- `text_delta` — incremental assistant text.
- `tool_execution_started`, `tool_execution_completed`, and
  `tool_execution_failed` — transient tool execution status.
- `completed` — final persisted turn and assistant response.
- `error` — safe stream failure code without provider diagnostics.

The final `completed` event is emitted only after the assistant message and
turn completion have been committed atomically. A dropped HTTP body drops the
underlying provider stream; before terminal completion, the durable turn stays
Pending and is eligible for recovery after its lease expires. Retry the same
POST with the original turn ID, user-message ID, assistant-message ID, and
input. Partial text from a prior attempt is not replayed by the server; clients
must discard that attempt's partial buffer before consuming the retry.

This SSE endpoint is a live POST response for Fetch/readable-stream clients.
It is not a persisted event log and does not implement `Last-Event-ID`
replay. See docs/specification/milestone-2d15-conversation-sse-streaming.md.

### Native read-only tool runtime — Milestone 2D.16

The API host can explicitly expose the native `memory.search` tool to its one
configured agent. It is disabled by default. To enable it, set:

```toml
[conversation.tools]
allowed_read_only_tools = ["memory.search"]
max_tool_rounds = 2
max_tool_calls = 4
max_tool_calls_per_round = 2
```

The host constructs the registry and the per-agent `ToolAllowlistPolicy`.
The model cannot register tools, choose an agent namespace, or override this
allowlist. V1 registers only the read-only memory search handler; unknown IDs
are rejected at configuration validation. Shell execution, arbitrary file
access, network requests, code execution, and side-effecting tools are not
available.

`memory.search` reads only the invoking agent's private namespace.
Shared memory is deliberately excluded. It returns at most five bounded
records, truncates each content field, and marks every result as untrusted
reference data. Memory content is never interpreted as a tool instruction.
The registry validates the JSON Schema; ToolEngine rechecks authorization,
read-only classification, concurrency and deadline limits, and writes the
execution audit to the conversation SQLite database.

Streaming tool calls persist an immutable batch checkpoint before dispatch
and atomically persist each result with its Completed audit event. A recovered
turn reuses completed tool results and only dispatches eligible calls whose
ledger indicates they never started. The non-streaming path is audited and
fails closed on uncertain execution rather than replaying a potentially
completed call.

Conversation and memory maintenance must use the same effective SQLite file
when both are enabled. Configuration validation rejects a different
conversation/maintenance database path.

### Operator surface and readiness — Milestone 2D.17

The operator surface is bounded and protected by the existing deployment
Bearer token. `/health` remains a public process-liveness endpoint.
`/ready` is a public dependency-readiness endpoint: it reports runtime,
conversation-API enablement, and a generic SQLite health state without
returning database paths, agent IDs, credentials, or provider diagnostics.
When the conversation API is intentionally disabled, SQLite is reported as
`not_configured`; process readiness can still be healthy.

Authenticated operator routes:

- `GET /v1/sessions?status=active&limit=50&offset=0` — bounded session page
  filtered to the configured agent.
- `GET /v1/sessions/{session_id}` — session metadata for that agent only.
- `GET /v1/turns/{turn_id}` — durable turn status and safe lease/recovery
  summary; lease owner IDs and fencing tokens are never returned.
- `GET /v1/turns/recoverable?limit=50` — bounded page of pending turns whose
  lease is absent or expired, filtered to the configured agent.
- `GET /v1/memory/search?query=...&limit=10` — bounded read-only memory
  retrieval from the configured agent's private namespace. Shared memory is
  always excluded from this operator endpoint.

Every response includes a server-generated `X-Request-Id` header.
JSON errors expose stable `code` values alongside the existing safe message.
Use the request ID when correlating an HTTP failure with server logs; use the
durable turn ID when inspecting conversation execution or recovery.

### Data operations and deployment — Milestone 2D.18

The CLI exposes three explicit SQLite commands:

- `astra database backup --database-path data/astra.sqlite --output backups/astra.sqlite` — creates a transactionally consistent WAL snapshot using SQLite `VACUUM INTO`. Existing backups are never overwritten.
- `astra database verify --database-path backups/astra.sqlite` — checks integrity, foreign keys, and schema version without running migrations.
- `astra database restore --backup-path backups/astra.sqlite --database-path data/restored.sqlite --confirm` — restores to a new path, verifies the staged result, and refuses overwrite or a live non-empty WAL sidecar.

When conversation is enabled, `astra check-config` additionally loads the agent
and provider profiles, rejects placeholder model IDs and provider mismatch,
requires the configured secret environment variables, requires a 32-byte API
token, and enforces loopback binding for the V1 TLS-reverse-proxy deployment.

The supported Linux recipe uses systemd and Nginx TLS termination. Windows
PowerShell instructions cover local operation and data recovery. SQLite data
and backups are not encrypted by Astra; protect them with OS permissions or
volume encryption.

See [the V1 Data Operations and Deployment Runbook](docs/runbooks/v1-deployment-and-data-operations.md).
