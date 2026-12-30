# Milestone 2D.2 — Durable SQLite MemoryStore

## Objective

Provide durable, transactional storage for Astra's native Memory Engine while
keeping all SQLite and SQLx details outside astra-core.

## Implementation

SQLite schema version 7 adds:

- `memories`: namespace, agent ownership, kind, title/content, provenance,
  confidence, importance, lifecycle, timestamps, expiry, and optimistic version.
- `memory_tags`: normalized tags with a composite primary key and cascading
  foreign key.
- Partial indexes for Shared and Agent namespaces, an expiry index, and a
  tag lookup index.

Migration from schema v6 to v7 is transactional. Existing schema versions 0
through 5 continue through their required migrations and then v7; version 6
migrates directly to v7. Existing session, conversation, turn, approval,
tool-execution, lease, and checkpoint data is preserved.

## Persistence semantics

- Create is insert-only; memory ID conflicts are rejected.
- Create and tag writes occur in one transaction.
- Update uses an expected version and increments the version once.
- Update and tag replacement are atomic.
- Archive is idempotent and retains the memory row and provenance.
- Reads of a record and its tags use one transaction snapshot.
- Search uses parameterized SQL, explicit namespace scope, structured filters,
  active-status filtering, expiry filtering, and the shared core lexical score.
- Search result rows and tag rows are read from one transaction snapshot.
- No hard deletion is provided.

## Security and ownership

- Shared and Agent namespaces are stored as separate explicit columns.
- An Agent query matches only that agent's namespace; Shared is included only
  with the explicit `include_shared` option.
- SQL is parameterized; caller values are never interpolated into SQL text.
- SQLite remains an adapter detail; `astra-core` exposes only MemoryStore.
- Database file access, backups, encryption, and retention remain deployment
  responsibilities.
- This schema does not introduce authenticated user/tenant namespaces.

## Tests

The SQLite adapter adds tests for:

- Reopen persistence for record, tags, and provenance.
- Shared and Agent namespace isolation.
- Concurrent optimistic updates with one winner.
- Idempotent archive and exclusion of archived/expired records.
- Transactional schema v6-to-v7 migration preserving legacy session/messages.

## Validation record

Validated by GitHub Actions run #52751528250 on Ubuntu latest and Windows
Server 2022 using Rust 1.100.1:

- Formatting: passed.
- Workspace tests: **143 passed, 0 failed** on each platform.
- Clippy with `-D warnings`: passed.
- Test breakdown: API 1, astra-core 94, provider 9, SQLite 39.

[Open the successful Ubuntu + Windows CI run](https://github.com/madiajijah11/astra-core/actions/runs/52751528250).

## Deferred scope

The first durable adapter is intentionally lexical and structured. The next
retrieval milestone should make lexical search semantics a shared conformance
suite, evaluate SQLite FTS5 without coupling the core port to it, and benchmark
search behavior. Embedding/vector indexes, hybrid retrieval, consolidation,
automatic memory extraction, and interoperability imports remain later work.


## Retrieval consistency hardening — 2D.3

The shared Rust lexical scorer is authoritative for all adapters. SQLite applies
its `lower()` text prefilter only to ASCII queries; for non-ASCII queries it
uses structured SQL filters and lets the Unicode-aware core scorer determine
matches. Results are fully scored and sorted before the requested limit is
applied.

Validated by GitHub Actions run #52752407519 on Ubuntu latest and Windows
Server 2022:

- Formatting: passed on both platforms.
- Workspace tests: **147 passed, 0 failed** on each platform.
  - API: 1
  - astra-core: 96
  - provider adapter: 9
  - SQLite adapter: 41
- Clippy with warnings denied: passed on both platforms.

The new tests verify Unicode case-insensitive title matching and deterministic
MemoryId tie-breaking before result truncation.
