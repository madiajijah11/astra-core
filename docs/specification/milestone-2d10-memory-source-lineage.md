# Milestone 2D.10 — Memory Source Lineage Ledger

## Objective

Persist the relationship between each imported external item and its Astra
memory or relationship ID. The ledger answers two operational questions:

1. Which source item produced this Astra object?
2. Which Astra objects were first imported from this registered source?

This milestone builds on the source registry (2D.9) and durable import journal
(2D.8). It does not add automatic merge, source-driven deletion, or a trust
bypass.

## Lineage identity

A lineage record contains only bounded metadata:

- Logical `source_key` from the host-owned source registry.
- Source item fingerprint (`srcm-` for memory, `srcr-` for relationship).
- Typed Astra target ID (memory or relation).
- Optional deterministic import batch ID when the journal adapter is enabled.
- First observed outcome (`created` or `already_present`) and timestamp.

Raw external IDs, note paths, filenames, content, credentials, and source
payloads are never persisted by the lineage ledger. Fingerprints use the same
versioned SHA-256 identity function as the import receipt journal.

## Mapping semantics

One logical source item maps to one Astra object for the lifetime of the source
registration. The first mapping and its first observed outcome are immutable.

- Replaying the same source key, object kind, fingerprint, and target returns
  the original lineage record, including its first batch and outcome.
- Replaying a source item that points to a different Astra target is a conflict.
- Mapping a second external item from the same source onto the same Astra target
  is rejected. Source identity is never silently coalesced.
- Memory and relationship identities are separate namespaces.
- Lineage is recorded only for successful Created or AlreadyPresent outcomes.
  Conflicts do not create source-to-target mappings.

The batch ID is nullable for embedded hosts that intentionally omit import
journaling. The CLI always enables the durable journal, so its lineage entries
reference the real journal batch.

## Core contracts

The provider-neutral core adds:

- Typed memory/relationship lineage targets.
- Created/AlreadyPresent first-observation outcome.
- A durable append-only lineage store port.
- Bounded queries by source, import batch, and/or Astra target.
- Strict validation for logical source keys, typed target IDs, fingerprints,
  and query limits.

## SQLite persistence

Schema v15 adds `memory_source_lineage` with:

- Foreign keys to registered `memory_sources` and (when supplied) import
  batches.
- Kind-specific source fingerprint checks.
- Unique source-item mapping and unique target mapping per source/object kind.
- Indexes for source, target, and batch lookups.
- Triggers rejecting UPDATE and DELETE; lineage is append-only.

The migration from schema v14 is additive and transactional. Existing source
trust events, import batches/receipts, sessions, memories, review queue,
relations, and vectors remain intact.

## Import integration and recovery

Every apply operation requires both source governance and a lineage store.
Missing either adapter fails closed before the first memory/relationship write.
The source must also be explicitly Trusted.

For journaled imports, lineage is appended after the corresponding durable
receipt is recorded. If a process stops after writing a receipt but before
writing lineage, retry sees the immutable receipt, verifies the target object,
and repairs the missing lineage record before the batch can complete. Lineage
write failures leave the import resumable; they never cause overwrites.

For non-journaled embedded hosts, the lineage store still records the typed
source-to-target mapping with a null batch ID. The CLI does not use this mode.

## Trust revocation

Changing a source to Blocked prevents future imports. It does not automatically
archive or delete objects previously imported from that source. Operators can
query lineage by source, inspect affected target IDs, and then use explicit
memory review/lifecycle operations separately. This separation prevents a
source trust decision from silently destroying native memory.

## CLI

Add:

```powershell
# List the Astra objects mapped from one registered source.
cargo run -p astra-cli -- memory source-lineage --database-path .\data\astra.sqlite --source-key obsidian-main-vault --limit 50

# Find the origin of one Astra memory.
cargo run -p astra-cli -- memory memory-lineage --database-path .\data\astra.sqlite --memory-id <memory-id> --limit 20

# Inspect lineage records associated with one durable import batch.
cargo run -p astra-cli -- memory batch-lineage --database-path .\data\astra.sqlite --batch-id imp-<64-hex-digest> --limit 100
```

Commands return identifiers, source keys, outcome, and timestamps only. They
do not display imported memory content.

## Acceptance criteria

1. Every successful imported memory receives a source lineage mapping.
2. Every successful imported relationship receives a source lineage mapping.
3. Conflicting memory/relationship imports never create lineage mappings.
4. Replaying an identical mapping is idempotent and preserves first outcome,
   batch reference, and timestamp.
5. Mapping one source item to another target is rejected.
6. Mapping different source items to the same target within one source is
   rejected.
7. Query APIs are bounded and require at least one identity filter.
8. Source IDs are persisted only as validated SHA-256 fingerprints.
9. SQLite schema v15 migrates from all supported earlier versions without
   losing existing data.
10. Lineage writes are recoverable after interruption between import receipt
    and lineage receipt.
11. Missing governance or lineage adapters fail closed before writes.
12. Trust revocation never automatically mutates imported memories.
13. Formatting, workspace tests, and Clippy pass on Ubuntu and Windows.

## Explicitly deferred

- Source signatures, per-record signed attestations, and cryptographic source
  ownership verification.
- Semantic duplicate detection and human conflict adjudication.
- Automatic retraction, archive, overwrite, or delete when a source is blocked.
- Bidirectional synchronization or external-source watchers.
- Content snapshots, raw external IDs, attachment bytes, and source credentials.
- Cross-source merge into shared canonical memory IDs.
