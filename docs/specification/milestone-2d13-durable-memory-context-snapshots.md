# Milestone 2D.13 — Durable Memory Context Snapshots

## Objective

Make memory context deterministic across interrupted and recovered conversation
turns. A retry of a pending turn must send the same memory system message to the
model that was sent on the original attempt, even when memories are edited,
archived, expire, or new records are created in the meantime.

The behavior applies to both non-streaming `ConversationService::run()` and
streaming `ConversationService::run_stream()`.

## Snapshot contract

A snapshot is keyed by `turn_id` and contains:

- Turn, session, and host-selected agent identity.
- SHA-256 fingerprint of the exact original user query; the query text is not
  duplicated in the snapshot.
- Retrieval `as_of_ms`, taken from the durable turn creation timestamp.
- Exact rendered memory system message sent to the model, or explicit
  `None` when bounded retrieval returned no records.
- Ordered memory IDs included in that message.
- Existing conservative estimated-token count.
- Snapshot format version, persisted timestamp, and SHA-256 content checksum.

The exact system message is persisted because memory IDs alone cannot recreate
the text supplied on the original attempt. The snapshot therefore contains a
copy of memory text already passed to the model and must be protected under the
same database access controls, backup, and retention rules as conversation
messages. The query fingerprint is a consistency identifier, not encryption.

## Runtime behavior

1. Begin or resume the durable turn.
2. Claim its conversation-turn lease.
3. Load the existing snapshot by `turn_id`.
4. If a snapshot exists, validate its turn/session/agent/query identity and
   reuse the exact saved system message. Do not perform memory retrieval.
5. Otherwise, build the bounded host-scoped memory context using the turn's
   stable `created_at_ms`.
6. Persist the exact context (including an empty result) under the current
   lease and fencing token.
7. Use the returned persisted snapshot as the model system context.

Both run and stream paths use the same helper. A retry never overwrites the
first snapshot. If a later retrieval differs, an existing snapshot wins for
the same turn and query. A different turn or query identity fails closed.

## Storage and migration

SQLite schema v18 adds `conversation_memory_context_snapshots`:

- One row per pending conversation turn.
- Foreign keys to the owning turn and session.
- Query and content SHA-256 fingerprints, retrieval/persisted timestamps,
  format version, bounded system message, ordered memory IDs, and token count.
- Session lookup index.
- Immutable update and delete triggers.

Snapshot insert runs in a transaction that verifies the turn remains Pending,
the snapshot agent/session/retrieval timestamp match the turn, and the lease
owner/fencing token is still active. A stale worker cannot insert a snapshot
after another worker reclaims the turn.

Migration from v17 is additive. It does not update or delete existing session,
message, turn, tool checkpoint, memory, import, lineage, retention, or lifecycle
rows. Legacy migration tests also verify upgrades from earlier schema versions
through v18.

## Compatibility

The existing `with_memory_context` builder remains available. Hosts that
configure it without a snapshot adapter retain the previous ephemeral retrieval
behavior for source compatibility.

Hosts needing deterministic replay attach the adapter with:

```rust
let conversation = ConversationService::new(agent_engine, sqlite_store.clone())
    .with_durable_memory_context(
        Arc::new(memory_context_engine),
        sqlite_store.clone(),
    );
```

The snapshot API and adapter are provider-neutral. The SQLite adapter is
optional; no SQLx type is exposed by `astra-core`.

## Acceptance criteria

1. Snapshot format is versioned, bounded, validated, and checksummed.
2. Query identity uses a SHA-256 fingerprint and does not duplicate raw query
   text in the snapshot.
3. The exact rendered memory system message and selected memory IDs are stored.
4. An empty retrieval result is stored as a durable snapshot.
5. Snapshot writes require a pending turn and a currently valid lease/fencing
   token in the same transaction.
6. A snapshot is insert-only and immutable at the SQLite boundary.
7. Exact retries return the first persisted snapshot.
8. A mismatched query or turn identity is rejected.
9. Both non-streaming and streaming conversation paths use the same snapshot
   behavior.
10. Recovery reuses the saved context without querying the current memory store.
11. Updating a memory after interruption does not alter the resumed provider
    prompt.
12. Migration v17 to v18 preserves pending turns and existing data.
13. Earlier supported SQLite schema versions still migrate through v18.
14. Formatting, workspace tests, and Clippy pass on Ubuntu and Windows.

## Explicitly deferred

- Provider-specific tokenizer counts; the snapshot preserves the current
  provider-neutral estimate.
- Reconstructing snapshots from memory IDs after snapshot deletion. Snapshots
  are immutable and deletion is denied.
- Sharing one snapshot across different turns or changing the original query.
- Redacting memory content from snapshots; the exact original model context is
  required for deterministic replay.
- Forcing durable snapshot mode on legacy hosts that have not attached a
  snapshot store.
