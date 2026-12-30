# Milestone 2D.4.2 — Durable SQLite Memory Vectors

## Objective

Persist model-bound memory embeddings durably, without introducing a specific
embedding provider or vector database dependency.

## Schema v8

The additive \`memory_embeddings\` table stores:

- MemoryId foreign key with cascading deletion.
- Exact provider ID, model ID, and vector-space ID.
- Declared dimensions (1–4,096).
- Little-endian IEEE-754 float32 vector bytes, length = dimensions × 4.
- Lowercase SHA-256 of the exact source memory content.
- Indexing timestamp in Unix milliseconds.

The composite primary key is memory ID + provider ID + model ID + space ID.
The model-space index supports exact candidate filtering. Dimension mismatch
inside an existing vector space is rejected.

## Persistence invariants

- Upsert verifies that the source memory exists and is Active.
- Upsert recomputes the content digest inside the same transaction and rejects
  stale vectors.
- Vector bytes and metadata are committed atomically.
- Direct get requires the exact provider/model/space/dimension identity.
- Direct get returns no record for archived or content-stale memories.
- Semantic search filters exact model identity, namespace, Active status,
  expiry, and minimum importance.
- Semantic search excludes vectors whose source digest no longer matches the
  current memory content.
- Float data is decoded with strict byte-length, finite-value, non-zero
  magnitude, and declared-dimension checks.
- Search reads memory rows and tags from one SQLite snapshot.
- Semantic ranking is deterministic: cosine similarity descending, importance
  descending, update time descending, MemoryId ascending.

Memory updates intentionally do not delete prior vector rows. A changed content
digest makes the old vector stale and invisible to retrieval until re-embedded.
Archived records are also excluded. This keeps re-indexing explicit and
inspectable.

## Performance boundary

The initial implementation uses exact linear scanning over candidates within
the requested model-space and namespace filters. It is suitable for the first
durable local milestone but is not an ANN/vector-index implementation. Any
future FTS5/vector extension or dedicated vector store must preserve the core
contract and pass parity tests plus realistic benchmarks.

## Tests

- Durable vector round-trip after database close/reopen.
- Exact model/space/dimension matching.
- v7-to-v8 migration preserving previously stored memories and tags.
- Shared/Agent namespace isolation and explicit Shared inclusion.
- Expiry and archive filtering.
- Stale-vector exclusion after memory content updates.
- Rejection of stale and archived memory upserts.

## Validation record

GitHub Actions run #52763623199 on Rust 1.100.1:

- Ubuntu latest and Windows Server 2022: formatting passed.
- Workspace tests: **156 passed, 0 failed** on each platform.
- Clippy with \`-D warnings\`: passed on both platforms.
- Breakdown: API 1, astra-core 101, provider adapter 9, SQLite adapter 45.

[Successful Ubuntu + Windows CI run](https://github.com/madiajijah11/astra-core/actions/runs/52763623199).

## Deferred

- Approximate nearest-neighbor index and realistic-scale benchmarks.
- Embedding provider adapters and credential configuration.
- Hybrid lexical/semantic rank fusion.
- Embedding refresh queues and stale-vector garbage collection.
- Agent context token budgeting and explicit write gates.
- Automatic extraction, consolidation, and source imports.
