# Milestone 2D.4.1 — Provider-Neutral Embedding Contracts

## Objective

Establish the embedding boundary required for optional semantic memory
retrieval without coupling Astra Core to a model vendor, provider API, or
vector database.

## Domain contract

The core introduces:

- \`EmbeddingModel\`: provider ID, model ID, stable vector-space ID, and
  dimensions.
- \`EmbeddingPurpose\`: Query or Document, so adapters can map provider-specific
  task instructions.
- \`EmbeddingRequest\`: validated batch inputs, model identity, and purpose.
- \`EmbeddingVector\`: finite, non-zero vector values with bounded dimensions.
- \`EmbeddingResponse\`: exact model identity and one vector per input.
- \`EmbeddingProvider\`: async provider-neutral adapter port.
- \`EmbeddingEngine\`: validates provider routing and the response contract.
- \`cosine_similarity\`: model-bound cosine score in [-1, 1].

## Compatibility and safety invariants

1. A vector space ID identifies a compatible vector space; equal dimensions
   alone do not make two embedding models comparable.
2. Provider ID, model ID, space ID, and dimensions must match between request
   and response.
3. Response vector count must equal request input count, preserving input order.
4. Every vector must have the declared dimension, finite values, and non-zero
   magnitude.
5. Cosine similarity requires an explicit model identity and validates both
   vectors against that model's dimensions.
6. Query and Document purposes remain distinct.
7. The embedding port receives no storage, session, or agent-framework types.

## Resource limits

- Maximum vector dimensions: 4,096.
- Maximum batch size: 128 inputs.
- Maximum input size: 32 KiB per item.
- Empty inputs, disallowed control characters, NaN/infinite values, and
  zero-magnitude vectors are rejected.

These limits are Astra-side contract bounds. Concrete providers may impose
stricter limits and must reject unsupported requests without silently changing
the requested model identity.

## Deliberately not included

- No concrete OpenAI, Voyage, Jina, local, or other embedding adapter.
- No API keys or provider credential configuration.
- No persistent vector table or vector index.
- No automatic conversation-to-memory extraction.
- No semantic memory search endpoint or hybrid rank fusion.
- No requirement that an agent use embeddings; lexical retrieval remains valid.

## Next slices

### 2D.4.2 — Durable memory embeddings

Add a provider-neutral vector-store port and SQLite schema v8. Store exact
model/space identity, dimensions, vector bytes, source-content digest, and
index timestamp. An embedding whose content digest no longer matches the
current memory must be treated as stale and excluded from retrieval.

### 2D.4.3 — Semantic and hybrid retrieval

Add bounded semantic search over the explicit namespace and expiry filters.
Define score normalization and deterministic lexical/vector fusion. Semantic
recall must have a lexical-only fallback and must never compare vectors from
different embedding spaces.

### Later

Concrete embedding adapters, automatic extraction, reviewable memory writes,
deduplication, consolidation, decay/retention, and external import/export
remain separate opt-in phases.

## Validation record

GitHub Actions run #52754228494 on Rust 1.100.1:

- Ubuntu latest: formatting, workspace tests, and Clippy with warnings denied
  passed.
- Windows Server 2022: formatting, workspace tests, and Clippy with warnings
  denied passed.
- Workspace tests: **152 passed, 0 failed** on each platform:
  API 1, astra-core 101, provider adapter 9, SQLite adapter 41.

[Open the successful Ubuntu + Windows CI run](https://github.com/madiajijah11/astra-core/actions/runs/52754228494).
