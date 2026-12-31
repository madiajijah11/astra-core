# Initial Architecture Decisions

## ADR-001: Astra Core is independently implemented

Status: Accepted

Moltis and Hermes are research benchmarks only. Astra Core must not require either project at runtime and must not embed them as execution engines.

## ADR-002: Rust workspace for the core

Status: Provisional

Rust is selected for the initial runtime foundation because of async execution, memory safety, and deployment characteristics. Provider and tool interfaces remain language-agnostic where practical. Revisit after benchmarks.

## ADR-003: Event-driven runtime

Status: Accepted for Milestone 1

Internal lifecycle and task notifications use typed events. The initial broadcast bus is in-process only; durable event delivery is deferred until persistence requirements are designed.

## ADR-004: Security before arbitrary tool execution

Status: Accepted

No arbitrary shell execution, browser access, or third-party tool execution is enabled in Milestone 1. Permission policy, sandbox boundaries, and approval semantics must be designed before those capabilities are added.

## ADR-005: Provider-neutral native Agent Engine

Status: Accepted for Milestone 2A

Astra owns agent profile validation, provider selection, request normalization, timeout handling, and execution results. Provider adapters implement Astra's ModelProvider contract. Agent Engine must not depend on an external agent framework or store provider credentials in agent profiles.

## ADR-006: Tool execution is policy-gated and fail-closed

Status: Accepted for Milestone 2C.4

Astra owns its native Tool Engine and every tool invocation must pass through
an explicit authorization policy before dispatch. The default policy denies all
tools. Registration is not authorization, and an approval-required decision
must not be treated as approval.

The initial Tool Engine provides validated contracts, an in-memory registry,
bounded dispatch, and sanitized audit events. It does not ship arbitrary shell,
browser, filesystem, or unrestricted network capabilities. A policy check is
not a sandbox; untrusted native handlers require a separately designed isolation
boundary before they can be registered.

The Tool Engine is independent of Agent Engine provider protocols, Conversation
storage adapters, and external agent frameworks. Model-mediated tool-call loops,
human approval workflows, durable execution ledgers, and multi-agent delegation
remain separate milestones.

## ADR-007: Bounded read-only model-mediated tool use

Status: Accepted for Milestone 2C.5

Astra implements a provider-neutral, sequential model/tool/model loop above the
Agent Engine and governed Tool Engine. Tool discovery and execution remain
separate policy decisions; every invocation is re-authorized at execution time.

Only explicitly discoverable read-only tools are offered to the model. Side-effecting
tools remain unavailable to model orchestration until Astra has a durable execution
ledger, clear retry/idempotency and recovery semantics, and a human approval workflow.
Streaming tool calls, parallel tool execution, automatic retries, and multi-agent
delegation are not included in this milestone.

The complete loop is bounded by the agent profile timeout and hard ceilings for
tool rounds, calls per response, total calls, and exposed definitions. ConversationService
integrates this only through an explicit opt-in constructor; existing text-only
and streaming paths retain their current behavior.

## ADR-008: Durable tool execution ledger and explicit recovery

Status: Accepted for Milestone 2C.6

Tool execution audit must be durable before the handler is invoked. The durable
ledger uses a globally unique, stable ToolCallId as a single-use execution
identity. A duplicate Started record is rejected before handler execution.

The ledger persists only sanitized execution metadata and state; it does not
store raw inputs, outputs, credentials, or handler diagnostics. A Started record
left by a process interruption is ambiguous and must not be retried automatically.
Recovery requires confirming that the previous worker is inactive, marking the
record Unknown, and recording an explicit external reconciliation. A reconciled
call ID remains consumed.

This design guarantees at-most-once admission per call ID, not exactly-once
external effects. Model-mediated side-effecting tools remain disabled pending
a separate approval/exposure design.

## ADR-009: Human approval bound to immutable tool invocation

Status: Accepted for Milestone 2C.7

Model tool discovery remains read-only. Side-effecting actions are initiated
only by trusted host code and require a one-time durable approval tied to a
specific ToolCallId, ToolId, agent/session, and SHA-256 digest of canonical JSON
arguments. A trusted native handler generates the redacted human preview;
the model cannot author the preview.

Approval expiry is limited to 15 minutes. Decision, approver identity, and
timestamps are persisted. Identical decision retries by the same approver are
idempotent. The host application must authenticate the human approver before
calling the Tool Engine; Astra does not treat a supplied approver ID as proof
of authentication and does not expose an unauthenticated approval endpoint.

The Tool Engine consumes the approval before writing the durable execution
Started record and before calling the handler. If the subsequent Started write
fails, the approval remains consumed and the handler is not called. This
intentional fail-closed gap avoids unapproved replay. Once Started is committed,
the existing Unknown/reconciliation procedure applies after interruption.
The design guarantees single-use admission per approval and CallId, not
exactly-once external side effects.

Side-effecting tools remain hidden from model discovery. Exposing them to a
model requires a later, separate approval UX, execution-context, and recovery
review.

## ADR-009: Human approval bound to immutable tool invocation

Status: Accepted for Milestone 2C.7

Model tool discovery remains read-only. Side-effecting actions are initiated
only by trusted host code and require a one-time durable approval tied to a
specific ToolCallId, ToolId, agent/session, and SHA-256 digest of canonical JSON
arguments. A trusted native handler generates the redacted human preview;
the model cannot author the preview.

Approval expiry is limited to 15 minutes. Decision, approver identity, and
timestamps are persisted. Identical decision retries by the same approver are
idempotent. The host application must authenticate the human approver before
calling the Tool Engine; Astra does not treat a supplied approver ID as proof
of authentication and does not expose an unauthenticated approval endpoint.

The Tool Engine consumes the approval before writing the durable execution
Started record and before calling the handler. If the subsequent Started write
fails, the approval remains consumed and the handler is not called. This
intentional fail-closed gap avoids unapproved replay. Once Started is committed,
the existing Unknown/reconciliation procedure applies after interruption.
The design guarantees single-use admission per approval and CallId, not
exactly-once external side effects.

Side-effecting tools remain hidden from model discovery. Exposing them to a
model requires a later, separate approval UX, execution-context, and recovery
review.

## ADR-010: Streaming tool calls are assembled before dispatch and never blindly replayed

Status: Accepted for Milestone 2C.8

Provider streaming adapters emit provider-neutral fragments only. The
AgentToolUseService assembles each call by index and validates the full
assistant batch after a terminal completion event. No handler is invoked for a
partial call, truncated stream, malformed argument object, duplicate call ID,
non-contiguous index, or alias not advertised to the model.

Model-driven streaming orchestration is ReadOnly-only. SideEffecting actions
remain host-initiated through the separate approval boundary in ADR-009.

Tool calls execute sequentially through ToolEngine. ConversationService
persists only the final assistant response and completed turn atomically.
Provider deltas, partial assistant text, and intermediate tool exchanges are
transient until that terminal commit.

A cancelled or timed-out in-flight handler may have performed its operation.
After Started, the execution guard attempts to transition the durable ledger
to Unknown using an Interrupted event. If the process terminates before that
write completes, the Started row remains subject to explicit 2C.6 recovery.

Tool results are not yet durable checkpoints. If a pending turn has any
execution record for its deterministic TurnId/ordinal CallId range, retries
fail closed with tool_recovery_required. This avoids repeating an operation
whose result may have been lost. A turn with no execution record remains
resumable through its stable turn and message identities.

This is fail-closed replay prevention, not exactly-once external effects.
Automatic continuation after a completed tool call requires a future durable
tool-result checkpoint design.

## ADR-011: Tool result checkpoints commit atomically with execution completion

Status: Accepted for Milestone 2C.9

A model tool-call batch is immutable and persisted before the first handler
dispatch. It binds the durable TurnId/round, agent and session, the complete
validated model-call set, the registered ToolIds, and deterministic execution
CallIds. This makes an interrupted batch discoverable before a handler is
re-entered.

For a successful checkpoint-aware execution, the ToolAuditSink receives both
the Completed event and the corresponding ToolResultCheckpoint. SQLite updates
the ledger row and inserts the result row in one transaction. The result must
match the batch's tool ID, ordinal, provider call ID, and function alias. An
identical retry is idempotent; a conflicting checkpoint is rejected.

Resume restores results only when the result checkpoint and Completed ledger
record agree. A call with no ledger row and no result is eligible for first
execution. Any ledger record without a result checkpoint, any result without
a matching Completed ledger record, or any orphan execution record fails
closed with tool_recovery_required. A handler that may have run is never
blindly retried.

Tool result checkpoints and batch arguments are persisted as JSON in SQLite.
The application does not encrypt these payloads. The deployment is responsible
for protecting database files and backups, limiting access, and defining
retention. Tool authors must not return credentials or unnecessary sensitive
data as tool outputs.

The model-driven tool path continues to expose ReadOnly tools only. The 2C.7
host-initiated approval path is unchanged. This design guarantees durable
resume from an atomically committed result, not exactly-once effects in an
external system.

## ADR-011: Tool result checkpoints commit atomically with execution completion

Status: Accepted for Milestone 2C.9

A model tool-call batch is immutable and persisted before the first handler
dispatch. It binds the durable TurnId/round, agent and session, the complete
validated model-call set, the registered ToolIds, and deterministic execution
CallIds. This makes an interrupted batch discoverable before a handler is
re-entered.

For a successful checkpoint-aware execution, the ToolAuditSink receives both
the Completed event and the corresponding ToolResultCheckpoint. SQLite updates
the ledger row and inserts the result row in one transaction. The result must
match the batch's tool ID, ordinal, provider call ID, and function alias. An
identical retry is idempotent; a conflicting checkpoint is rejected.

Resume restores results only when the result checkpoint and Completed ledger
record agree. A call with no ledger row and no result is eligible for first
execution. Any ledger record without a result checkpoint, any result without
a matching Completed ledger record, or any orphan execution record fails
closed with tool_recovery_required. A handler that may have run is never
blindly retried.

Tool result checkpoints and batch arguments are persisted as JSON in SQLite.
The application does not encrypt these payloads. The deployment is responsible
for protecting database files and backups, limiting access, and defining
retention. Tool authors must not return credentials or unnecessary sensitive
data as tool outputs.

The model-driven tool path continues to expose ReadOnly tools only. The 2C.7
host-initiated approval path is unchanged. This design guarantees durable
resume from an atomically committed result, not exactly-once effects in an
external system.


## ADR-012: Conversation worker leases fence durable tool execution and recovery

Status: Accepted for Milestone 2C.10

Every ConversationService execution owns a durable, expiring lease for its
pending TurnId. A lease carries an owner label and a monotonically increasing
fencing token. Renewing an active lease for the same owner preserves its token;
claiming an expired lease creates a new token. Conversation completion and
failure require the current lease.

Conversation-owned tool contexts and audit events carry the same TurnId and
fencing token. Their deterministic ToolCallIds are bound to that TurnId. SQLite
checks the current, unexpired fence and the turn's agent/session ownership in
the same transaction that writes Started or a terminal ledger transition.
Batch and result checkpoints use the same fence. A stale worker therefore
cannot create a new execution record, complete/fail a ledger row, or commit a
checkpoint after another worker has taken over the turn.

Recovery claims a new lease for a pending turn whose previous lease is absent
or expired. Any remaining Started records are atomically classified as Unknown
under the recovery fence. Unknown is not equivalent to failure or proof that
the operation did not run. An operator must inspect the external state and
explicitly reconcile the record. A reconciled ToolCallId remains consumed.
Recovery never invokes a handler or automatically replays a call.

A lease is a durable coordination and write-fencing mechanism, not a process
sandbox or a remote cancellation mechanism. It cannot forcibly stop an
already-running handler or undo an external request. Model-mediated tools
remain ReadOnly-only; side-effecting tools remain on the separate trusted-host
approval path. The design prevents stale durable writes, not exactly-once
external effects.


## ADR-013: Native Memory Engine owns memory semantics; adapters own persistence

Status: Accepted for Milestone 2D

Astra Core owns memory identity, namespaces, types, provenance, lifecycle,
validation, search contracts, and retrieval orchestration. Concrete persistence
and indexing remain behind the provider-neutral MemoryStore port. The first
durable adapter is SQLite in the existing storage adapter crate; SQLite types
must not leak into astra-core.

Memory is explicitly scoped. Shared memories are visible across agents. Agent
memories are visible only to that agent, unless a query explicitly includes
the shared namespace. There is no implicit access to another agent's private
memory. User/tenant namespaces are deferred until Astra has an authenticated
principal model.

Every memory record preserves provenance, confidence, importance, timestamps,
expiry, and a version. Updates use optimistic concurrency. Archive is a
retrieval lifecycle state for this initial milestone; the first version does
not hard-delete records or silently overwrite memories.

Memory retrieval begins with deterministic lexical matching and structured
filters. The MemoryStore contract defines relevance ordering so different
adapters can implement it consistently. Embeddings, vector indexes, automatic
conversation extraction, consolidation, conflict resolution, and cross-device
sync are separate follow-up milestones. The core does not depend on Mnemosyne,
Obsidian, a hosted embedding API, or an external agent framework.

Astra does not automatically persist every conversation or model output as
memory. Callers must explicitly submit a validated memory with provenance.
This avoids treating unverified model-generated statements as trusted facts.


## ADR-014: Memory retrieval ranking is defined by Astra Core

Status: Accepted for Milestone 2D.3

Astra Core owns the canonical lexical tokenizer, Unicode-aware matching,
relevance score, and deterministic tie-break order. Adapters may use a
database-native prefilter only when it is a correctness-preserving optimization.
SQLite's built-in `lower()` is ASCII-only without ICU, so non-ASCII queries
bypass that SQL prefilter and are evaluated by the shared Rust scorer.

Every adapter orders results by score descending, importance descending,
updated timestamp descending, then MemoryId ascending. The result limit is
applied only after this ranking. Structured filters are evaluated before the
shared ranker, and tag filters retain OR semantics.

SQLite FTS5 remains an implementation option to benchmark, not a core contract.
No vector extension or embedding provider is required for lexical retrieval.


## ADR-015: Embeddings are provider-neutral and bound to an explicit vector space

Status: Accepted for Milestone 2D.4.1

Astra Core defines an embedding provider port and validates every request and
response. Each embedding model declares provider ID, model ID, a stable
compatibility space ID, and dimensions. Vector dimensions alone do not establish
compatibility; semantic comparisons must use vectors associated with the same
declared embedding model/space.

Query and Document are separate embedding purposes because providers may apply
different task instructions. The core bounds batch size, input size, and vector
dimensions, rejects non-finite and zero-magnitude vectors, validates response
count/order shape and model identity, and owns cosine similarity.

This milestone introduces no concrete embedding provider, credential format,
vector database, or persistent vector storage. Durable vector records and
semantic/hybrid retrieval are later milestones. The MemoryStore contract remains
usable without any embedding dependency.


## ADR-016: Durable embeddings are content-bound and SQLite semantic recall is exact-scan first

Status: Accepted for Milestone 2D.4.2

A durable memory embedding is keyed by MemoryId plus exact provider ID, model
ID, and vector-space ID. The record stores dimensions, little-endian float32
vector bytes, a SHA-256 digest of the exact source content, and the indexing
timestamp. Dimensions and vector byte length are checked by both domain and
database constraints.

Embedding upsert verifies that the source memory exists, is Active, and its
current content digest matches the embedding record in the same SQLite
transaction. A content edit does not silently erase an existing vector; that
vector becomes stale and is excluded from direct reads and semantic recall
until a fresh embedding is generated and upserted. Archived or expired memories
are never returned by semantic search.

SQLite semantic recall currently scans exact model-space candidates, decodes
validated float32 vectors, computes cosine similarity in Astra Core, and ranks
by similarity, importance, recency, then MemoryId. It is correctness-first and
does not claim vector-index performance. FTS/vector extensions and external
vector databases remain optional adapter-side optimizations to benchmark.


## ADR-017: Hybrid memory retrieval uses weighted Reciprocal Rank Fusion

Status: Accepted for Milestone 2D.4.3

Lexical relevance scores and cosine similarity scores have different ranges
and meanings. Astra therefore does not add or linearly normalize those raw
scores. The native MemoryRetrievalEngine combines the ranked lists with
weighted Reciprocal Rank Fusion:

`score = lexical_weight / (k + lexical_rank) + semantic_weight / (k + semantic_rank)`

The default rank constant is 60; each branch weight is an integer from 1 to 10.
The lexical and semantic branches run concurrently and each contributes at most
100 candidates before fusion. The final result limit is 1–100.

Namespace, active status, expiry, minimum importance, kind, and tag filters
are checked consistently. Semantic candidates are post-filtered for kind/tag
because the vector-store port's initial semantic query only needs namespace,
expiry, and minimum importance. Text is a lexical signal, not a hard filter on
semantic matches.

If a semantic query is requested while no vector store is configured, a caller
may explicitly permit lexical-only fallback. Storage/provider errors are never
silently swallowed. Vector generation remains outside MemoryRetrievalEngine;
callers pass a model-bound query vector.

Both branches may observe different memory versions during concurrent edits.
The merge keeps the newer version and discards the stale branch's rank. Equal
versions with inconsistent records are treated as an error rather than
silently fusing incompatible snapshots. Results expose branch ranks/scores and
use deterministic tie-breakers.


## ADR-018: Memory relationships are explicit, namespace-local, and supersession is atomic

Status: Accepted for Milestone 2D.5.1

Astra Core stores explicit relationships between memory records:
RelatedTo, Contradicts, DerivedFrom, and Supersedes. The relation direction is
meaningful for DerivedFrom (source was derived from target) and Supersedes
(source is the newer replacement for target). RelatedTo and Contradicts are
symmetric and canonicalized by MemoryId so reverse duplicates cannot be added.

A relationship may only connect records in the exact same MemoryNamespace.
This prevents an Agent-private record from linking to Shared or to another
agent's private record. Both endpoints must be Active when a non-supersession
relation is created.

Supersession is a single explicit operation that atomically inserts a
Supersedes relation and archives the target memory using optimistic
versioning. It does not delete or rewrite the target content. A stable relation
ID makes an identical retry idempotent; reusing that ID with different
endpoints is a conflict. A superseding source must be a distinct Active memory
in the same namespace.

This milestone does not automatically detect contradictions, deduplicate
records, merge content, or decide which statement is true. Contradicts is an
explicit annotation from a trusted caller; it is not a model inference.


### ADR-018 implementation and validation record

SQLite schema v9 implements the relation table and the transactional store
contract. The adapter acquires a SQLite writer reservation before reading
endpoint state, validates exact namespace equality and Active lifecycle, and
uses one transaction for relation insertion plus target archival.

Relation creation checks an existing relation ID before applying the current
endpoint lifecycle rule, so an exact retry remains idempotent after a memory
was archived later. A relation ID reused with different data fails. Database
unique constraints independently prevent duplicate endpoint/kind tuples.

Validated by GitHub Actions run #52878737631 on Ubuntu latest and Windows
Server 2022 with Rust 1.100.1: formatting passed, 171 workspace tests passed
on each platform (API 1, core 112, provider 9, SQLite 49), and Clippy with
warnings denied passed.

[Successful Ubuntu + Windows CI run](https://github.com/madiajijah11/astra-core/actions/runs/52878737631).


## ADR-019: Proposed memories require explicit review before activation

Status: Accepted for Milestone 2D.5.2

Extracted or imported candidate memory is not trusted active memory by default.
The MemoryReviewStore persists review candidates in a table separate from
memories. A pending candidate is excluded from MemoryStore reads/search and
MemoryVectorStore search because it has not yet been inserted into those stores.

A review candidate contains the complete proposed NewMemory payload, stable
candidate ID, submission timestamp, status, reviewer metadata, optional
rejection reason, and an optimistic version. A memory ID may have at most one
pending candidate. Candidate and active-memory IDs cannot collide.

Approval is atomic: the adapter inserts the active memory and tags, then changes
the candidate from Pending to Approved in the same SQLite transaction. If any
step fails, neither change commits. Approval uses the expected candidate
version. An exact retry with the same reviewer and decision timestamp returns
the existing decision; retry remains stable if the approved memory is later
updated or archived.

Rejection only changes the candidate to Rejected and stores reviewer, decision
timestamp, and bounded reason. It never creates an active memory. Exact
rejection retries are idempotent. Cross-decision transitions (Rejected to
Approved or Approved to Rejected) are rejected.

Direct MemoryStore creation is blocked when a pending candidate reserves the
same memory ID, so callers cannot bypass the review gate with a direct write.
Submission also refuses an ID that already exists as an active memory.
Reviewer identity is supplied by the caller. Authentication, authorization,
multi-reviewer quorum, review assignment, HTTP API, and audit identity trust
are outside this slice and must be implemented at the application boundary
before exposing review decisions to untrusted clients.

SQLite schema v10 adds CHECK constraints, one-pending-candidate-per-memory
partial unique index, and stable status/submission queue index. Migration from
v9 to v10 is transactional and preserves existing memory relations and data.



## ADR-020: Memory consolidation is proposal-first and approval-atomic

Status: Accepted for Milestone 2D.5.3

Duplicate detection is analysis-only. The core evaluates a bounded candidate
pool using normalized exact-content matching, lexical Jaccard similarity, and
optional semantic similarity supplied by a caller using a compatible embedding
space. The detector returns inspectable reason codes and similarity evidence.
It does not write to memory storage.

A consolidation plan is explicit about its sources. Each selected source carries
its memory ID, expected version, SHA-256 content digest, namespace, kind,
provenance, timestamps, and duplicate evidence. A plan is submitted through the
existing MemoryReviewStore review gate; ordinary review candidates carry an
empty source list.

SQLite schema v11 stores consolidation source snapshots in
\`consolidation_sources_json\`. The migration from v10 is additive and defaults
existing review candidates to an empty list. Earlier schema versions migrate
through v10 and then v11.

Approval revalidates each source against its live row inside one SQLite
transaction. The source must still be active and match the expected version,
content digest, namespace, kind, provenance, and timestamps; it must not have
expired by the decision timestamp. The transaction inserts the replacement
memory and tags, creates deterministic \`DerivedFrom\` and \`Supersedes\`
relationships from the replacement to each source, archives each source with
a version increment, and marks the candidate Approved. Any mismatch or write
failure rolls back all effects.

Rejection never creates the replacement and never changes source memories.
The old records remain available as archived history and retain their original
content and provenance. No hard deletion is performed.

This slice does not automatically generate or rewrite proposed content, choose
which candidates should be merged, authenticate reviewers, or expose review
operations over HTTP. Candidate retrieval and embedding generation remain
caller-owned. Human approval is required before consolidation mutates lifecycle
state.


## ADR-021: Consolidation workflow is bounded, invocation-driven, and retryable

Status: Accepted for Milestone 2D.5.4

The core provides a batch orchestration layer over MemoryDeduplicationEngine
and MemoryReviewEngine. It accepts bounded items whose lexical candidates and
optional semantic matches have already been retrieved by the caller. It does
not choose a provider, generate embeddings, or issue unrestricted full-store
scans.

A batch contains 1–32 proposal items and no more than 256 total lexical plus
semantic candidate records. Each item must have a unique proposed MemoryId.
A qualifying report with at least two duplicate sources is converted into a
MemoryConsolidationPlan; at most ten top-ranked sources are attached. Reports
with no matches or fewer than two sources are returned as explicit skip
statuses and are not submitted.

The review candidate ID is deterministic from the stable run ID, proposed
memory identity/content digest, generation/submission timestamps, and selected
source IDs, versions, and content digests. Repeating the same batch therefore
reuses the same review queue records. If a later item fails after earlier
items were submitted, the caller may safely retry the identical batch. Each
candidate is persisted independently; the full batch is not an atomic
transaction.

The workflow never mutates active memories. It submits proposals only. The
existing explicit review/approval process remains responsible for activation,
source revalidation, lineage creation, and archival.

At the time ADR-021 was accepted, this was an invocation-driven runner.
Milestone 2D.5.5 subsequently adds a separate native maintenance scheduler
that invokes this workflow with stable persisted run IDs. The scheduler owns
bounded full-store enumeration, durable cursor checkpoints, schedule cadence,
retry state, worker leases, and fencing tokens. The workflow itself remains
invocation-driven and continues to own no timers or background tasks.
