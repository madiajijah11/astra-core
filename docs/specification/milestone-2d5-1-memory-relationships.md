# Milestone 2D.5.1 — Memory Relationships & Explicit Supersession

## Objective

Add inspectable relationships and safe explicit supersession without silently
overwriting or deleting historical memory content.

## Relationship model

A relation has a stable relation ID, source MemoryId, target MemoryId, kind,
and creation timestamp.

Kinds:

- \`RelatedTo\`: symmetric association.
- \`Contradicts\`: symmetric contradiction annotation supplied explicitly by
  a trusted caller.
- \`DerivedFrom\`: directed; source memory was derived from target memory.
- \`Supersedes\`: directed; source is the newer replacement for target.

Symmetric relations are canonicalized by MemoryId order. Self-relations are
rejected. A unique key prevents duplicate source/target/kind relationships.

## Namespace and lifecycle rules

- Both endpoints must exist in the exact same MemoryNamespace.
- Shared-to-Agent and Agent-to-Shared links are rejected.
- Private Agent A cannot link to private Agent B.
- Both endpoints must be Active when creating RelatedTo, Contradicts, or
  DerivedFrom links.
- Supersedes requires a distinct Active source and Active target.
- Supersession requires the target's expected version and a timestamp that
  does not move its update time backwards.
- Supersession atomically inserts the relation and archives the target.
- Supersession never deletes or rewrites target content.
- A relation ID makes an identical retry idempotent; reusing it with different
  endpoint or relation data is a conflict.

## Deliberately not included

- Automatic contradiction detection or truth adjudication.
- Automatic duplicate detection or merging.
- Automatic supersession based on timestamps or model confidence.
- Conflict resolution workflows, review queues, or trust scoring.
- Hard deletion or content rewriting.

Contradicts is a human/caller-supplied annotation, not proof that either
memory is true. Supersedes expresses an explicit caller decision, not an
automatic claim that the source is objectively correct.

## SQLite schema v9

Add a durable \`memory_relations\` table with foreign keys to \`memories\`,
unique relation IDs, unique directed relation tuples, relation-kind checks,
self-link prevention, and source/target lookup indexes. Migration from v8 to v9
is additive and transactional.

## Tests

- Same-namespace relation creation and reverse canonicalization.
- Cross-agent and Shared/Agent boundary rejection.
- Self-link and duplicate relation rejection.
- Supersession archives the target and creates its relation atomically.
- Idempotent retry with the same relation ID does not increment target version
  twice.
- Relation listing returns inbound/outbound links in deterministic order.
- v8-to-v9 migration preserves memories, tags, and embeddings.

## Next work

Later 2D.5 slices may add review state, deduplication, conflict resolution,
supersession recommendations, consolidation, and retention/decay. None of
those operations will be automatic by default.
