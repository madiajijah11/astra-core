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

### 2D.7 — Import/export and interoperability

Build one-way, inspectable import/export workflows for Obsidian and other
sources. External stores are migration/sync boundaries, never runtime
dependencies.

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
