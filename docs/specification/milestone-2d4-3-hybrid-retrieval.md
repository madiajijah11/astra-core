# Milestone 2D.4.3 — Hybrid Lexical and Semantic Retrieval

## Objective

Combine the deterministic lexical MemoryStore and optional semantic
MemoryVectorStore without treating lexical relevance and cosine similarity as
directly comparable raw scores.

## Reciprocal Rank Fusion

The native MemoryRetrievalEngine uses weighted Reciprocal Rank Fusion (RRF):

\`fused_score = lexical_weight / (k + lexical_rank)
             + semantic_weight / (k + semantic_rank)\`

- Default rank constant: \`k = 60\`.
- Branch weights: integer 1–10; default 1:1.
- Each branch contributes at most 100 candidates.
- Final result limit: 1–100.
- Ranks are one-based and compacted after shared filters.
- Missing branch rank contributes zero.

RRF combines ordering information and avoids comparing the integer lexical
relevance score directly with a cosine similarity in [-1, 1].

## Query and result contract

A hybrid query carries one normalized lexical query for the shared scope,
time, importance, kind, tag, and result-limit constraints, plus an optional
model-bound semantic query vector. It also carries explicit lexical and
semantic weights and an opt-in lexical fallback flag.

Each result exposes:

- Memory record.
- Fused RRF score.
- Optional lexical rank and raw lexical score.
- Optional semantic rank and cosine similarity.

The final result ordering is fused score descending, semantic similarity
descending, lexical score descending, importance descending, update time
descending, then MemoryId ascending.

## Execution and fallback behavior

- Lexical and semantic branches execute concurrently when both stores exist.
- Both branches have a bounded 100-candidate result set.
- Namespace, Active status, expiry, minimum importance, kind, and tag filters
  are enforced on the merged candidates.
- Tag filters retain OR semantics.
- The lexical text query is a ranking signal; it is not a hard text filter on
  semantic candidates.
- Semantic candidates are post-filtered by kind and tag because the first
  vector-store query contract contains namespace, expiry, and importance.
- A lexical-only fallback is permitted only when the query requested semantic
  retrieval, no vector store is configured, and the caller explicitly opted in.
- Provider/storage errors are propagated; they are not disguised as fallback.
- Query vector generation is outside this engine and is supplied by the caller.

## Concurrent memory version behavior

Lexical and semantic branches can observe separate SQLite snapshots while a
memory changes. The merge therefore:

- Keeps the newer MemoryRecord version when branch versions differ.
- Discards the older branch's contribution for that record.
- Rejects same-version records whose contents differ rather than fusing
  inconsistent state.
- Preserves branch ranks and scores for diagnostics.

## Tests

Core tests cover:
- RRF combining and deterministic order for overlapping/unique candidates.
- Explicit lexical fallback when no vector store is configured.
- No fallback when it was not requested.
- Semantic candidate kind/tag filters.
- Compact ranks after filtering.
- Newer memory versions winning over stale branch results.
- Invalid model/vector pair rejection.
- Lexical-only search when no vector store exists.

## Validation record

GitHub Actions run #52766307612 on Rust 1.100.1:

- Ubuntu latest: formatting, workspace tests, Clippy with warnings denied passed.
- Windows Server 2022: formatting, workspace tests, Clippy with warnings denied passed.
- **163 tests passed, 0 failed** on each platform:
  - API: 1
  - astra-core: 108
  - provider adapter: 9
  - SQLite adapter: 45

[Open the successful Ubuntu + Windows CI run](https://github.com/madiajijah11/astra-core/actions/runs/52766307612).

## Deferred scope

- Approximate-nearest-neighbor index and realistic-scale benchmarks.
- Concrete embedding provider adapters.
- Stale-vector refresh queue and garbage collection.
- Automatic conversation extraction and memory write-review gates.
- Memory consolidation, deduplication, supersession, and retention.
- Agent-context memory injection and per-agent token budgets.
- External import/export for Obsidian and other memory sources.
