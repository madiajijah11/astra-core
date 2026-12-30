# Milestone 2D.3 — Retrieval Consistency & Ranking Hardening

## Objective

Make lexical memory retrieval behave the same across MemoryStore adapters,
regardless of database implementation or query optimization.

## Canonical retrieval contract

Astra Core owns:

- Query tokenization and Unicode lowercase normalization.
- All-terms-must-match lexical semantics across title, content, and tags.
- Relevance scoring: exact title phrase boost, then title, tag, and content
  match weights.
- Structured kind and minimum-importance filters.
- OR semantics for requested tags.
- Expiry and Active-status filtering.
- Deterministic ordering: score descending, importance descending,
  updated_at_ms descending, MemoryId ascending.
- Applying the result limit only after scoring and stable sorting.

Adapters may prefilter candidates, but prefilters must not produce false
negatives or change the canonical ranking.

## SQLite Unicode behavior

SQLite's built-in lower() function does not provide full Unicode case folding
unless built with the ICU extension. The SQLite adapter therefore:

- Uses its SQL lower()/instr prefilter only when the query text is ASCII.
- Skips that optimization for non-ASCII query text.
- Uses the shared Rust scorer for final matching and ranking in all cases.

This preserves correctness for Unicode text without adding an ICU or other
native dependency to Astra's SQLite adapter. It may scan more structured
candidates for non-ASCII queries; search indexing can be optimized later
without changing the MemoryStore contract.

## FTS5 assessment

FTS5 is not required for correctness in this milestone. Adoption requires
benchmarks against realistic Astra memory volumes and a correctness comparison
with the canonical scorer, including tokenization, tags, Unicode behavior,
ranking, and filtering. FTS5 must remain an adapter-side optimization and must
not leak into astra-core.

## Tests

Core and SQLite tests cover:

- Case-insensitive Unicode title matching.
- Equal-score tie-breaking by MemoryId.
- Stable ordering before applying result limits.
- Existing namespace, kind, tag, importance, lifecycle, expiry, and lexical
  ranking behavior.

## Validation record

GitHub Actions run #52752407519, using Rust 1.100.1:

- Ubuntu latest: passed formatting, workspace tests, and Clippy with warnings
  denied.
- Windows Server 2022: passed formatting, workspace tests, and Clippy with
  warnings denied.
- Workspace tests: **147 passed, 0 failed** on each platform:
  API 1, astra-core 96, provider adapter 9, SQLite adapter 41.

[Open the successful Ubuntu + Windows CI run](https://github.com/madiajijah11/astra-core/actions/runs/52752407519).

## Deferred scope

- SQLite FTS5 adoption pending benchmark and parity review.
- Embedding contracts and semantic/vector retrieval.
- Hybrid lexical/vector ranking.
- Automatic memory extraction and user review.
- Consolidation, deduplication, conflict resolution, and retention policies.
- Agent-context recall and token-budget integration.
- Obsidian/other-source import/export and sync.
