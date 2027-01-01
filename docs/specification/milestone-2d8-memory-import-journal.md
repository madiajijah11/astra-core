# Milestone 2D.8 — Memory Import Journal & Recovery

## Objective

Make native memory imports auditable and recoverable across process
interruption without weakening the insert-only contract introduced in 2D.7.
A host must be able to inspect each import batch, identify exactly which
records and relationships were applied, and safely resume an incomplete batch.

The journal is metadata only. It must never persist imported memory content,
raw Markdown, credentials, or unredacted importer diagnostics.

## Problem statement

Milestone 2D.7 derives stable destination IDs from a trusted source key and
source record IDs. It revalidates exact existing rows and supports retry after
partial progress. However, it does not retain a durable import-batch manifest
or per-item receipts. After a process interruption, an operator cannot inspect
which source bundle was used, how much work was completed, or distinguish a
previously completed import from a fresh retry by consulting a first-class
import history.

## Scope

### Durable batch manifest

- Every explicit apply attempt has a deterministic batch identity derived from
  the trusted source key, destination namespace, authorized agent identity,
  bundle format version, and SHA-256 digest of the canonical imported payload.
- The digest normalizes exporter labels and export timestamps and sorts records
  and relationships by source ID. Re-reading the same Obsidian directory at a
  later time therefore produces the same batch identity.
- Persist the source key, destination namespace, authorized agent, format
  version, bundle digest, expected record/relationship counts, start/completion
  timestamps, status, aggregate outcome counts, and a bounded safe error code.
- The manifest contains no memory content, titles, tags, raw paths, or
  credentials. Source keys and agent IDs are validated as logical labels and
  identifiers, not filesystem paths.
- Identical attempts resolve to the same batch. An already completed batch is
  returned as completed without replaying writes.
- A changed bundle has a different digest and a separate batch. Insert-only
  deterministic record IDs still make changed existing rows explicit conflicts;
  the importer must never silently update an existing memory.

### Per-item receipts

- Persist one receipt for each source memory ID and one for each source
  relationship ID. The receipt stores a domain-separated SHA-256 fingerprint
  of the source ID, not the raw ID, so a source ID that resembles a filename or
  path is not copied into the journal.
- Memory outcomes are Created, AlreadyPresent, or Conflict.
- Relationship outcomes are Created or AlreadyPresent.
- Receipt keys are unique within a batch and immutable after insertion.
- Persist target IDs and timestamps, but never the source or target payload.
- Retrying a batch verifies the current target row against the planned source
  record before accepting or repairing a missing receipt.
- If a target differs from the expected imported record, the batch is blocked
  and requires a new explicit source/target decision. The existing row is
  never overwritten.

### Recovery semantics

- Batch status is InProgress, Completed, or Blocked.
- A process interruption leaves the batch InProgress. It is resumable by
  rebuilding the same plan from the same bundle and target configuration.
- A write that succeeded immediately before a crash but whose receipt was not
  written is reconciled by checking the deterministic target ID and comparing
  every imported field. An exact match receives an AlreadyPresent receipt;
  a mismatch blocks the batch.
- A plan with conflicts is recorded as Blocked with conflict receipts and
  performs zero new memory or relationship writes.
- A post-receipt target mismatch or relationship collision can also block a
  batch using a safe error code, without changing any previously written
  receipt.
- A batch is Completed only after every expected memory and relationship has
  a validated receipt.
- Failure metadata uses safe error codes only; raw error messages are not
  stored in the journal.
- No automatic retry worker or background import scheduler is introduced.

### Query and CLI inspection

- Add a bounded batch listing query filtered by optional source key and
  destination namespace.
- Add batch detail lookup with its per-memory and per-relationship receipts.
- Expose `astra memory import-batches` to list batches and
  `astra memory import-batch --batch-id` to inspect one batch.
- Keep the existing preview command read-only.
- The apply command continues to require --confirm and uses the journal when
  configured by the trusted host.
- Existing MemoryInteroperabilityEngine construction remains source-compatible;
  journal support is opt-in through a builder method.

## Domain/API design

The provider-neutral core owns:

- MemoryImportBatchId.
- MemoryImportBatchStatus.
- MemoryImportManifest and MemoryImportBatch.
- MemoryImportItemOutcome and MemoryImportItemReceipt.
- MemoryImportRelationshipOutcome and MemoryImportRelationshipReceipt.
- MemoryImportListQuery.
- MemoryImportJournalStore, an async port for begin, receipt insertion,
  block/failure recording, completion, list, and detail reads.

SQLite owns schema version 13 and implements the journal port. The journal
must be in the same SQLite database used by the memory store. Journal writes
are individually transactional and use unique keys so retry is idempotent.

The memory insert and its journal receipt are not claimed to be one atomic
cross-port transaction. The recovery protocol explicitly handles the crash
window between the memory insert and its receipt by re-reading and fully
comparing the deterministic target record before writing an AlreadyPresent
receipt. Relationship inserts use the same pattern: inspect the deterministic
relationship ID before creating it, then re-inspect after a failed attempt.
A batch cannot become Completed while any expected receipt is absent.

## Security and privacy boundaries

- The source namespace remains untrusted; destination namespace remains
  host-selected and is recorded only as journal metadata.
- The batch ID is deterministic but contains no plaintext source key or agent
  ID; use a SHA-256 digest of the canonical batch identity.
- Imported provenance continues to be reset by the 2D.7 host write gate.
- Journal queries are bounded and never return memory content.
- Error codes are closed enums or validated identifiers, not raw error text.
- A journal adapter error fails closed: the host must not report successful
  completion when the durable journal cannot confirm it.
- No authentication is implied by a supplied agent ID. The hosting application
  remains responsible for authenticating and authorizing its operator.

## Schema and migration

- Add SQLite schema version 13.
- Add memory_import_batches, memory_import_items, and
  memory_import_relationships with foreign keys, uniqueness constraints,
  status/outcome checks, bounded text fields, and indexes for source/time and
  batch detail lookup.
- Migration from schema versions 0–12 must remain additive and transactional.
- Existing memory, relationship, review, maintenance, and conversation data
  must remain unchanged.

## Acceptance criteria

1. Repeating an identical completed import returns the same completed batch
   and produces no new memory or relationship writes.
2. A partial batch can be resumed using the same bundle and target settings.
3. A crash after a memory insert but before its receipt is reconciled only when
   the existing row exactly matches the expected import.
4. A mismatch blocks the batch without overwriting or archiving the target.
5. A plan containing conflicts records a Blocked batch and performs zero writes.
6. Every created/already-present item and relationship has one immutable,
   idempotent receipt.
7. A batch cannot be marked Completed until all expected receipts exist.
8. Journal rows contain no memory content or unredacted errors.
9. Batch list and detail queries are deterministic and bounded.
10. CLI list/detail commands show source, scope, digest, state, counts, and
    timestamps without showing memory contents.
11. Schema migrations preserve all existing data and work from every supported
    prior schema version.
12. Formatting, workspace tests, and Clippy pass on Ubuntu and Windows.

## Explicitly deferred

- Automatic bidirectional sync, watchers, or a background retry worker.
- Updating, merging, deleting, or superseding existing memory records from an
  external source.
- Cross-source semantic conflict detection or automatic trust scoring.
- Replaying archived/expired memory lifecycle state.
- Import of arbitrary Markdown/YAML conventions or attachments.
- Multi-user authentication and remote HTTP import endpoints.
