# Milestone 2D.5.4 — Memory Consolidation Workflow Runner

## Objective

Orchestrate bounded duplicate analysis into reviewable consolidation proposals.
The runner must be retryable and must never mutate active memories.

## Workflow contract

\`MemoryConsolidationWorkflow\` wraps the core \`MemoryReviewEngine\` and accepts
a \`MemoryConsolidationWorkflowRequest\`:

- Stable, bounded \`run_id\`.
- 1–32 \`MemoryDeduplicationRequest\` items.
- Submission timestamp.
- Maximum 2–10 source snapshots per proposal.

A batch may contain no more than 256 lexical plus semantic candidate records
across all items. Each proposed MemoryId must be unique within the batch.
Each item is validated before processing.

Candidate retrieval and embedding generation remain caller-owned. An upstream
retrieval pipeline supplies lexical candidates and, optionally, semantic
matches from a compatible embedding space. The workflow runs the existing
\`MemoryDeduplicationEngine\` on each item.

## Item outcomes

- \`NoDuplicates\`: no candidate satisfies the configured duplicate policy.
- \`InsufficientSources\`: duplicates exist, but fewer than two eligible source
  records are available.
- \`ReviewCandidatePersisted\`: a consolidation plan with the top-ranked 2–10
  source matches has been submitted through \`MemoryReviewEngine\`.

Skipped items do not create review records. Qualifying items persist source
snapshots and duplicate evidence through the existing schema v11 review queue.

## Idempotency and failure handling

The review ID is deterministic from the stable run ID, proposed memory ID and
content digest, plan generation/submission timestamps, and each selected
source's ID, version, and content digest. Repeating an identical batch reuses
the same review candidates.

Items are processed in input order and each candidate is persisted independently.
A failure stops the batch and returns an error; earlier candidates may already
have been persisted. Retrying the identical batch is safe because those earlier
candidate submissions are idempotent. The batch is not one transaction.

## Mutation and scheduler boundary

The runner does not create, update, archive, or delete active memory records.
It only submits proposals. Human approval continues to use the atomic
consolidation approval path implemented in Milestone 2D.5.3.

This milestone provides an invocation-driven workflow runner, not a live
scheduler. It does not spawn timers/background tasks and does not own a
persistent full-store scan cursor or scheduler lease. Candidate retrieval and
embedding generation are supplied by the caller. A future native scheduler
can invoke this runner periodically with a stable run ID. Full-store
enumeration, incremental scan cursors, schedule configuration, and durable
scheduler checkpoints are deferred.

## Tests and validation

GitHub Actions run #52923517726, Rust 1.100.1:

- Ubuntu latest: formatting, workspace tests, and Clippy with \`-D warnings\`
  passed.
- Windows Server 2022: formatting, workspace tests, and Clippy with
  \`-D warnings\` passed.
- **196 tests passed, 0 failed on each platform**:
  API 1, astra-core 128, provider adapter 9, SQLite adapter 58.

[Successful Ubuntu + Windows CI run](https://github.com/madiajijah11/astra-core/actions/runs/52923517726).


## Follow-up

The scheduler and runtime integration were delivered separately in
[Milestone 2D.5.5](milestone-2d5-5-native-memory-maintenance-runtime.md).
This preserves the separation between the invocation-driven workflow and the
service that schedules it.
