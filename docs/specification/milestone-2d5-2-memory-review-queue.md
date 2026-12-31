# Milestone 2D.5.2 — Memory Review Queue

## Objective

Keep proposed memory candidates separate from trusted active memory. Only an
explicit approval decision activates a candidate in MemoryStore.

## Domain contract

The provider-neutral core defines:

- \`MemoryReviewId\` and \`MemoryReviewStatus\`: Pending, Approved, Rejected.
- \`MemoryReviewCandidate\`: proposed \`NewMemory\`, submission time, reviewer,
  decision time, optional rejection reason, and optimistic version.
- \`SubmitMemoryReviewRequest\`, \`ApproveMemoryReviewRequest\`, and
  \`RejectMemoryReviewRequest\`.
- \`MemoryReviewListQuery\`: bounded queue listing, defaulting to pending.
- \`MemoryReviewDecision\`: candidate state plus optional active MemoryRecord.
- \`MemoryReviewStore\`: provider-neutral persistence port.
- \`MemoryReviewEngine\`: validation facade over the persistence port.

Pending candidates have version 1 and no decision metadata. Approved and
Rejected candidates have version 2, reviewer identity, and decision timestamp.
Rejected candidates require a non-empty bounded reason.

## Lifecycle and security boundaries

1. Submission writes only to the review queue. It does not insert a row into
   \`memories\`, \`memory_tags\`, or the vector store.
2. Pending candidates are not returned from lexical or semantic memory recall.
3. A memory ID can have only one pending review candidate at a time.
4. Submission rejects an active memory ID that already exists.
5. Direct MemoryStore creation is blocked while a candidate reserves the same
   memory ID.
6. Approval checks the expected review version and atomically inserts the
   active memory and tags while transitioning the candidate to Approved.
7. Rejection stores reviewer, timestamp, and reason but never creates an active
   memory.
8. Exact submit/approve/reject retries are idempotent. Reusing a candidate ID
   with a different payload or decision metadata is rejected.
9. Approved/Rejected are terminal states. Cross-decision transitions fail.
10. The approved memory remains a normal MemoryRecord and may later be updated
    or archived independently of the immutable review decision.

Reviewer ID is caller-supplied. This slice does not authenticate the reviewer,
authorize the actor, provide quorum review, assign work, or expose an HTTP API.
Those protections are required at the application boundary before review
operations are exposed to untrusted clients.

## SQLite schema v10

Adds \`memory_review_candidates\` with:
- Stable candidate ID and separate proposed memory ID.
- Namespace, kind, title, content, tags, provenance, confidence, and importance.
- Submission/decision timestamps, reviewer ID, rejection reason, status, version.
- CHECK constraints for namespace and lifecycle metadata.
- Partial unique index ensuring one Pending candidate per memory ID.
- Queue index ordered by status, submission time, and candidate ID.

Migration from schema v9 to v10 is transactional. Existing memory records,
embeddings, relations, and conversation state remain unchanged.

## Core facade

\`MemoryReviewEngine\` wraps \`MemoryReviewStore\` and validates submit/list/
approve/reject requests and returned decisions. It does not provide identity
authentication or HTTP routing.

## Tests and validation

GitHub Actions run #52896270472, Rust 1.100.1:

- Ubuntu latest: formatting, workspace tests, Clippy with \`-D warnings\` passed.
- Windows Server 2022: formatting, workspace tests, Clippy with \`-D warnings\`
  passed.
- **181 tests passed, 0 failed on each platform**:
  API 1, astra-core 117, provider adapter 9, SQLite adapter 54.

[Successful Ubuntu + Windows CI run](https://github.com/madiajijah11/astra-core/actions/runs/52896270472).



## Schema v11 follow-up

Milestone 2D.5.3 extends the review record with
\`consolidation_sources_json TEXT NOT NULL DEFAULT '[]'\`. Existing schema v10
review candidates migrate without data loss and decode with an empty source
list. Consolidation proposals persist source snapshots and evidence in this
field; normal memory reviews remain unchanged.

