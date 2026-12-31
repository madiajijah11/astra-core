# Milestone 2D.1 — Native Memory Domain & Store Contract

## Objective

Introduce an Astra-owned, provider-neutral Memory Engine foundation for
multi-agent use. The core defines what a memory is, who can see it, how its
origin is recorded, how it changes over time, and how callers retrieve it.

The memory domain must not depend on SQLite, Mnemosyne, Obsidian, an embedding
provider, or an external agent framework.

## Scope

- Typed memory IDs, explicit namespaces, memory kinds, provenance and status.
- Validated create/update/archive inputs and durable memory records.
- Optimistic version checks for updates and archives.
- A provider-neutral asynchronous MemoryStore port.
- A MemoryEngine facade that validates and normalizes calls before using
  the store.
- Deterministic lexical relevance scoring and structured retrieval filters.
- A process-local in-memory adapter for tests and development only.
- Contract tests for namespace isolation, provenance, lifecycle, expiry,
  ordering, validation, and optimistic concurrency.

## Domain model

A memory record includes:

- Stable MemoryId.
- MemoryNamespace: Shared or Agent(agent_id).
- MemoryKind: Fact, Preference, Procedure, Episode, or Note.
- Optional title, non-empty content, and normalized tags.
- MemoryProvenance: origin (UserProvided, ConversationExtracted,
  ToolObserved, or Imported) and optional source reference.
- Confidence from 0 to 100 and importance from 1 to 5.
- Active or Archived status.
- Creation/update timestamps, optional expiry, and optimistic version.

The initial domain intentionally has no UserId namespace because Astra does
not yet own an authenticated principal model. Shared means shared inside this
Astra memory store, not publicly accessible over a network.

## Visibility rules

- A Shared query can see only Shared records.
- An Agent query sees that agent's records.
- An Agent query may additionally include Shared records only when
  include_shared is explicitly true.
- An agent query can never see another agent's private records.
- An omitted/unknown agent identity must not be inferred from a session.

These rules are enforced by MemoryEngine input validation and by every
MemoryStore implementation.

## Lifecycle and mutation semantics

- Create is insert-only; duplicate MemoryId is a conflict.
- Update is allowed only for Active memories and requires the current
  expected version.
- Successful update increments version exactly once.
- Archive is idempotent, records the archive time as the update time, and
  removes the record from normal retrieval.
- Archived memories cannot be updated in this slice.
- Expired memories are excluded from retrieval when expires_at_ms <= as_of_ms.
- No hard delete, automatic supersession, or hidden overwrite is introduced.

## Retrieval contract

A search query requires at least one of text, kind, or tag filters and is
bounded to 1–100 records. It supplies an explicit scope and an as_of_ms.

Text matching is case-insensitive. All normalized query terms must occur in
the title, content, or tags. Score boosts an exact title match, then matches in
title, tags, and content. Results are ordered by relevance score descending,
importance descending, update time descending, then MemoryId ascending.
Tag filters use OR semantics: at least one requested tag must match.

Archived and expired records are not returned. A query with only structured
filters is valid and uses relevance score zero, with importance and recency
determining order.

## Provenance and trust

Persisting a memory is explicit. ConversationExtracted and ToolObserved
origins describe where a record came from; they do not certify that its claim
is true. Confidence is metadata supplied by the trusted caller, not a model
probability or an automatic truth guarantee.

Astra must not automatically save every model response. The caller decides
whether a candidate is worth remembering and supplies an accurate provenance
record. Importers must preserve original source references where available.

## Initial limits

- Memory content: 32 KiB maximum.
- Title: 200 Unicode scalar values maximum.
- Tag count: 32 maximum; each tag is 48 Unicode scalar values maximum.
- Provenance reference: 256 Unicode scalar values maximum.
- Search text: 512 Unicode scalar values maximum.
- Search page: 1–100 results.
- Confidence: integer 0–100.
- Importance: integer 1–5.

The store owns persistence. MemoryEngine owns namespace validation, request
normalization, and the public retrieval facade. The initial in-memory adapter
is volatile and is not a production persistence option.

## Follow-up roadmap

### 2D.2 — Durable SQLite MemoryStore

Add schema v7, transactional CRUD, namespace indexes, migration tests from v6,
reopen/persistence tests, and concurrent optimistic-update tests.

### 2D.3 — Retrieval and ranking hardening

Add a shared conformance suite for lexical scoring, deterministic ranking,
query limits, expiry, and namespace filtering. Assess SQLite FTS5 only after
confirming Windows/Linux portability; keep the port independent of the index.

### 2D.4 — Semantic retrieval

Add provider-neutral embedding contracts, model/version metadata, vector
storage/index abstraction, hybrid lexical/vector ranking, and graceful
lexical-only fallback. Embeddings remain optional and pluggable.

### 2D.5 — Memory lifecycle and consolidation

Add supersession/conflict handling, decay/retention policies, provenance
review, deduplication, and explicit consolidation workflows. Automatic
conversation extraction remains opt-in and reviewable.

### 2D.6 — Agent and conversation integration

Add bounded memory recall to agent context with explicit scope and token
budgets, plus host-controlled write gates. No model may widen its own namespace
or silently write trusted Shared memory.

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

# Milestone 2D.7 — Memory Import/Export & Interoperability

## Objective

Provide explicit, inspectable, one-way interchange between Astra's native
Memory Engine and external knowledge stores. JSON is the canonical bundle
format. Obsidian uses Markdown notes with YAML frontmatter whose scalar and
array values are JSON-compatible YAML. External applications are migration
boundaries, not runtime memory providers.

## Scope and safety defaults

- Export requires an explicit Shared or Agent scope. Agent-private records
  select one agent and exclude Shared unless the host opts in.
- Export includes active, unexpired memory records only. Archived and expired
  records remain in Astra and are not silently reactivated by export/import.
- Export is bounded to 1,000 selected records and a 10,000-record scan ceiling.
  Exceeding a limit fails the whole export; it never writes a partial bundle.
- Relationships are exported only when both endpoints are inside the selected
  record set. Supersedes is omitted because it is a lifecycle operation that
  archives its target, not a passive graph edge.
- Import preview is read-only. Apply requires a separate explicit host call
  (and CLI --confirm).
- Namespace is never accepted from the imported payload. The host selects the
  destination namespace; private imports must match the host-authorized agent.
- Imported provenance is always reset to Imported with a deterministic
  external-source reference. The original provenance remains visible in the
  interchange document for inspection.
- IDs are deterministically derived from the host-supplied source key and the
  original record ID. They do not include external file paths.
- Import is insert-only. An identical existing record is AlreadyPresent;
  a differing row at the deterministic ID is a conflict. Updates and merges
  are never inferred from external edits.
- A plan containing any conflict aborts before its first write. If an import
  is interrupted after some inserts, retrying the same source key is safe.
- Shared import requires a host write gate that explicitly permits Shared and
  Imported provenance. The CLI exposes it only with --target-shared.
- Relationship IDs are also deterministic. Relation inserts are idempotent.
  Supersedes relationships are rejected and require a separate lifecycle action.

## Canonical JSON format

A bundle contains:

- format_version: current version 1.
- exporter and exported_at_ms.
- records: stable source ID, kind, title, content, tags, provenance,
  confidence, importance, creation time, and expiry.
- relationships: relation ID, source and target source IDs, relation kind,
  and creation time.

The interchange DTO intentionally excludes the source namespace. Import uses
the trusted destination selected by the host. The parser rejects unknown
format versions, duplicate IDs, invalid domain values, missing relationship
endpoints, over-limit bundles, and Supersedes lifecycle relations.

## Obsidian Markdown format

Each exported record becomes one .md note. The frontmatter contains
astra_memory_version, source ID, kind, title, tags, provenance, confidence,
importance, created/expiry timestamps, and relationships. Strings, arrays,
and object-valued fields are encoded as JSON values, which are valid YAML 1.2
values. The note body is the memory content verbatim. Filenames are derived
from a hash of the record ID, not imported path text; this prevents path
traversal and avoids leaking external folder names.

The core accepts note strings and returns safe suggested filenames. Filesystem
walking, symlink rejection, size limits, and file creation belong to the CLI
or another trusted host.

## CLI workflow

Export one agent's private memories to Obsidian:

```powershell
cargo run -p astra-cli -- memory export --database-path .\data\astra.sqlite --format obsidian --scope agent --agent-id assistant --output .\exports\assistant-vault
```

Preview the import first:

```powershell
cargo run -p astra-cli -- memory preview-import --database-path .\data\astra.sqlite --format obsidian --input .\exports\assistant-vault --source-key obsidian-main-vault --agent-id assistant
```

Only after reviewing the counts and conflicts, apply:

```powershell
cargo run -p astra-cli -- memory import --database-path .\data\astra.sqlite --format obsidian --input .\exports\assistant-vault --source-key obsidian-main-vault --agent-id assistant --confirm
```

JSON uses a single bundle file with --format json. Shared export uses
--scope shared. Shared import requires --target-shared --confirm and is
subject to the host policy gate.

## Explicitly deferred

- Continuous bidirectional sync, watchers, conflict resolution, and remote
  Obsidian runtime access.
- Import of archived/expired records and historical status/version replay.
- Automatic merge/update of existing memories.
- Supersession replay and automatic graph repair.
- Import from arbitrary Markdown conventions or arbitrary YAML frontmatter.
  Only Astra's documented Obsidian note format is accepted.
- Attachments, binary assets, embeddings/vectors, and external database IDs as
  runtime identity.
- HTTP endpoints or multi-user import authorization.

## Acceptance criteria

1. Canonical JSON bundle export/import round-trips with a versioned schema.
2. Obsidian notes preserve supported memory fields and multiline content.
3. Export requires explicit scope, is bounded, and produces no partial output.
4. Import preview performs no writes.
5. Import destination namespace is host-selected; source namespace is ignored.
6. Deterministic IDs make exact retries idempotent.
7. Existing mismatched records are conflicts and abort before any write.
8. Shared writes require explicit host authorization.
9. Relationship endpoints must exist in the bundle; Supersedes is rejected.
10. CLI refuses overwrites, rejects symlinks, and requires --confirm.
11. Formatting, workspace tests, and Clippy pass on Ubuntu and Windows.


## Acceptance criteria

1. Core memory contracts compile without a concrete storage dependency.
2. Shared and agent-private visibility rules are explicit and tested.
3. Create rejects duplicate IDs and invalid content/provenance.
4. Update uses expected-version checks and increments version once.
5. Archive is idempotent and archived records cannot be mutated.
6. Expired and archived records are excluded from recall.
7. Text scoring and tie-breaking are deterministic.
8. Structured filters and result bounds are validated.
9. Provenance and confidence are preserved without being treated as truth.
10. Formatting, workspace tests, and Clippy with warnings denied pass on
    Ubuntu and Windows.


## Validation record — 2D.1 and SQLite adapter 2D.2 foundation

Validated by GitHub Actions on Ubuntu latest and Windows Server 2022 using
Rust 1.100.1.

- Formatting: passed on both platforms.
- Workspace tests: **143 passed, 0 failed** on each platform:
  - API: 1
  - astra-core: 94
  - provider adapter: 9
  - SQLite adapter: 39
- Clippy with warnings denied: passed on both platforms.
- GitHub Actions run #52751528250:
  [Ubuntu + Windows CI](https://github.com/madiajijah11/astra-core/actions/runs/52751528250).

The durable adapter validation includes:
- v6-to-v7 migration while preserving existing session/message records.
- Memory record, tags, and provenance round-trip after database reopen.
- Shared/agent namespace isolation and explicit Shared inclusion.
- Concurrent optimistic updates with exactly one successful writer.
- Idempotent archive and exclusion of archived/expired memories from retrieval.
- Read transaction consistency between memory rows and associated tag rows.

This validates the first SQLite-backed MemoryStore implementation. It does not
yet claim semantic/vector retrieval, automatic extraction, consolidation,
cross-device synchronization, or import tooling.
