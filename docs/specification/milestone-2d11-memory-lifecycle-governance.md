# Milestone 2D.11 — Memory Lifecycle Governance

## Objective

Add source-scoped retention policy and an explicit review workflow for memories
whose source is Blocked or whose configured retention age is due. The workflow
must never archive, overwrite, or delete a memory just because a source trust
state or retention timer changed.

## Retention policy

Each registered source may have a versioned policy containing:

- Optional `retention_ms` (1 second through 10 years). None disables age-based
  review and does not modify a memory's own `expires_at_ms`.
- `review_on_block`, which gates opening a source-blocked review case.
- Last editor, reason, timestamp, and optimistic version.

Policy changes require an explicit actor and reason. Updates require the
current expected version. Every change appends an immutable audit event.

## Review case snapshots

A review case can be opened for one of two explicit triggers:

1. `source_blocked`: the source registry must currently report Blocked and its
   policy must have `review_on_block = true`.
2. `retention_due`: age-based retention must be enabled, the source cannot be
   Blocked, and the first lineage timestamp plus the retention period must be
   no later than the review snapshot timestamp.

Only active memories with a matching source-lineage mapping and matching
`Imported` provenance are included. Each item snapshots the opaque source
fingerprint, Astra memory ID, expected memory version, and first lineage
timestamp. No memory content is copied into the case. Cases are deterministic
for an exact retry and record the source-trust and policy versions used.

The bounded per-case limit is 100 items. A full page at that limit fails closed
rather than creating a potentially partial review case.

## Decisions

Every case item requires an explicit reviewer decision:

- `retain`: append the decision; leave the memory unchanged.
- `archive`: archive the active memory only if the expected version still
  matches and its Imported provenance still names the same logical source.

A stale or changed memory is rejected and requires a fresh review snapshot.
The SQLite adapter updates the memory status/version and appends the decision
in one transaction. The decision row, case manifest, case items, and policy
history are immutable at the database boundary.

No decision deletes memory content. Relationship rows are not removed by this
milestone. Blocking a source stops future imports but does not automatically
archive any existing memory.

## SQLite

Schema v16 adds:

- `memory_source_retention_policies` and immutable
  `memory_source_retention_events`.
- Immutable `memory_lifecycle_cases` and
  `memory_lifecycle_case_items` snapshots.
- Immutable `memory_lifecycle_decisions` with per-item unique decisions.
- Source, case, memory, and lineage foreign keys plus bounded lookup indexes.

The migration is additive from schema v15 and is chained after earlier
migrations. Existing memories, lineage, import receipts, trust events, sessions,
relations, review queue, and embeddings remain intact.

## CLI

Configure a one-year age-review policy and require review on source block:

```powershell
cargo run -p astra-cli -- memory set-source-retention-policy --database-path .\data\astra.sqlite --source-key obsidian-main-vault --retention-days 365 --review-on-block true --actor-id operator --reason "Annual source review"
```

Open a read-only review case:

```powershell
cargo run -p astra-cli -- memory open-source-lifecycle-review --database-path .\data\astra.sqlite --source-key obsidian-main-vault --trigger retention-due
cargo run -p astra-cli -- memory source-lifecycle-case --database-path .\data\astra.sqlite --case-id lcs-<64-hex-digest>
```

Explicitly archive one item after review:

```powershell
cargo run -p astra-cli -- memory decide-source-lifecycle-item --database-path .\data\astra.sqlite --case-id lcs-<64-hex-digest> --source-fingerprint srcm-<64-hex-digest> --expected-memory-version 1 --decision archive --actor-id operator --reason "Approved after source review"
```

Use `--decision retain` to preserve an item. Omitting `--retention-days`
disables age-based review; it does not delete or expire existing memories.

## Acceptance criteria

1. Retention policies are source-scoped, validated, versioned, and auditable.
2. Policy updates reject stale expected versions.
3. A Blocked-source review is denied unless the source is Blocked and its policy
   enables review-on-block.
4. Retention review includes only entries whose first lineage timestamp plus
   retention age is due.
5. Cases contain only source fingerprints, target IDs, versions, and timestamps.
6. Only active imported memories with matching source provenance can enter a case.
7. Case creation is idempotent for an identical case ID and snapshot.
8. Retain decisions do not mutate the memory.
9. Archive decisions require matching memory version and imported source identity.
10. Memory archive and lifecycle decision persistence are atomic.
11. Decisions and snapshots cannot be updated or deleted through SQLite.
12. A stale snapshot cannot archive a memory changed after review creation.
13. Blocking or retention age never triggers an automatic archive or deletion.
14. SQLite v16 migrates from v15 and preserves existing data.
15. Formatting, workspace tests, and Clippy pass on Ubuntu and Windows.

## Explicitly deferred

- Automated background retention sweeps or automatic archives.
- Purging or irreversible deletion of archived memory content.
- Relationship deletion or automatic relation rewrites.
- Legal holds, per-field retention, and source-specific policy inheritance.
- Bulk approval/archive without per-item decisions.
- Automatic reopening or escalation of pending cases.
