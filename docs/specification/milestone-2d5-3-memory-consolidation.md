# Milestone 2D.5.3 — Memory Deduplication & Consolidation

## Objective

Identify duplicate or near-duplicate active memories and construct explicit
consolidation proposals without silently overwriting or deleting source
records. A consolidation proposal must pass the existing memory review gate.

## Duplicate detection

\`MemoryDeduplicationEngine\` is a pure, provider-neutral analysis component.
Candidate retrieval and embedding generation remain the caller's responsibility.
The bounded request accepts:
- A proposed \`NewMemory\`.
- Up to 100 lexical candidates and up to 100 semantic matches.
- An explicit \`as_of_ms\` and configurable thresholds.
- A same-kind policy, enabled by default.

The report includes content/title/tag Jaccard scores, optional semantic
similarity, and reason codes (\`ExactContent\`, \`LexicalNearDuplicate\`,
\`SemanticNearDuplicate\`). Exact content is whitespace-normalized and
case-insensitive. Near-duplicate thresholds are configurable; defaults are
0.82 content Jaccard and 0.92 semantic similarity.

Only active, unexpired candidates in the proposed memory's exact namespace are
eligible. Different kinds are excluded by default. Conflicting snapshots for
the same memory ID are rejected. Results are deterministic and bounded.

The detector never calls MemoryStore mutation APIs.

## Consolidation plan

A plan requires 2–10 explicitly selected duplicate matches. It contains the
proposed replacement plus source snapshots:
- Memory ID and expected version.
- SHA-256 digest of source content.
- Namespace, kind, provenance, and creation/update timestamps.
- Exact, lexical, and semantic evidence with duplicate reason codes.

Sources must match the replacement namespace and kind. The plan does not carry
a synthesized merge automatically; the caller supplies the proposed
\`NewMemory\` content for human review.

## Review queue integration and schema v11

The existing \`MemoryReviewEngine::submit_consolidation\` submits the plan into
the review queue. Ordinary review requests retain an empty source list.

SQLite schema v11 adds \`consolidation_sources_json\` to
\`memory_review_candidates\`, with a default of \`[]\`. Migration from v10 is
additive and preserves all earlier review candidates. Versions 0–9 migrate
through the existing schema sequence and then v11.

## Atomic approval semantics

Approval validates every source in the same transaction before activation:
- Source still exists and is Active.
- Expected version and content SHA-256 match.
- Namespace, kind, provenance, and timestamps match the snapshot.
- Source has not expired by the decision timestamp.

The same transaction then:
1. Inserts the replacement memory and tags.
2. Creates \`DerivedFrom\` and \`Supersedes\` relationships from replacement to
   each source.
3. Archives each source and increments its version.
4. Transitions the review candidate to Approved.

Any mismatch or failure rolls back all four effects. A rejected consolidation
does not create the replacement and leaves every source active. Source rows are
never hard-deleted; their original content and provenance remain available.

## Tests and validation

GitHub Actions run #52918850265, Rust 1.100.1:

- Ubuntu latest: formatting, workspace tests, Clippy with \`-D warnings\` passed.
- Windows Server 2022: formatting, workspace tests, Clippy with \`-D warnings\`
  passed.
- **191 tests passed, 0 failed on each platform**:
  API 1, astra-core 123, provider adapter 9, SQLite adapter 58.

[Successful Ubuntu + Windows CI run](https://github.com/madiajijah11/astra-core/actions/runs/52918850265).

