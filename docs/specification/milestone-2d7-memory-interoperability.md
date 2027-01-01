# Milestone 2D.7 — Memory Import/Export & Interoperability

## Objective

Provide explicit, inspectable, one-way interchange between Astra's native
Memory Engine and external knowledge stores. JSON is the canonical bundle
format. Obsidian uses Markdown notes with YAML frontmatter whose scalar and
array values are JSON-compatible YAML. External applications are migration
boundaries, not runtime memory providers.

## Scope and safety defaults

- Export requires an explicit Shared or Agent scope. Agent-private records
  select one agent and exclude Shared unless the host opts in.
- Export includes active, unexpired memory records only. Archived and expired
  records remain in Astra and are not silently reactivated by export/import.
- Export is bounded to 1,000 selected records and a 10,000-record scan ceiling.
  Exceeding a limit fails the whole export; it never writes a partial bundle.
- Relationships are exported only when both endpoints are inside the selected
  record set. Supersedes is omitted because it is a lifecycle operation that
  archives its target, not a passive graph edge.
- Import preview is read-only. Apply requires a separate explicit host call
  (and CLI --confirm).
- Namespace is never accepted from the imported payload. The host selects the
  destination namespace; private imports must match the host-authorized agent.
- Imported provenance is always reset to Imported with a deterministic
  external-source reference. The original provenance remains visible in the
  interchange document for inspection.
- IDs are deterministically derived from the host-supplied source key and the
  original record ID. They do not include external file paths.
- Import is insert-only. An identical existing record is AlreadyPresent;
  a differing row at the deterministic ID is a conflict. Updates and merges
  are never inferred from external edits.
- A plan containing any conflict aborts before its first write. If an import
  is interrupted after some inserts, retrying the same source key is safe.
- Shared import requires a host write gate that explicitly permits Shared and
  Imported provenance. The CLI exposes it only with --target-shared.
- Relationship IDs are also deterministic. Relation inserts are idempotent.
  Supersedes relationships are rejected and require a separate lifecycle action.

## Canonical JSON format

A bundle contains:

- format_version: current version 1.
- exporter and exported_at_ms.
- records: stable source ID, kind, title, content, tags, provenance,
  confidence, importance, creation time, and expiry.
- relationships: relation ID, source and target source IDs, relation kind,
  and creation time.

The interchange DTO intentionally excludes the source namespace. Import uses
the trusted destination selected by the host. The parser rejects unknown
format versions, duplicate IDs, invalid domain values, missing relationship
endpoints, over-limit bundles, and Supersedes lifecycle relations.

## Obsidian Markdown format

Each exported record becomes one .md note. The frontmatter contains
astra_memory_version, source ID, kind, title, tags, provenance, confidence,
importance, created/expiry timestamps, and relationships. Strings, arrays,
and object-valued fields are encoded as JSON values, which are valid YAML 1.2
values. The note body is the memory content verbatim. Filenames are derived
from a hash of the record ID, not imported path text; this prevents path
traversal and avoids leaking external folder names.

The core accepts note strings and returns safe suggested filenames. Filesystem
walking, symlink rejection, size limits, and file creation belong to the CLI
or another trusted host. For Obsidian export, the CLI opens the selected parent
directory, creates the destination relative to that directory handle, and opens
the final destination component with no-follow semantics. Notes are then
created relative to the pinned destination handle with create-new semantics, so
replacing the output path after it is opened cannot redirect writes to another
directory.

## CLI workflow

Export one agent's private memories to Obsidian:

```powershell
cargo run -p astra-cli -- memory export --database-path .\data\astra.sqlite --format obsidian --scope agent --agent-id assistant --output .\exports\assistant-vault
```

Preview the import first:

```powershell
cargo run -p astra-cli -- memory preview-import --database-path .\data\astra.sqlite --format obsidian --input .\exports\assistant-vault --source-key obsidian-main-vault --agent-id assistant
```

Only after reviewing the counts and conflicts, apply:

```powershell
cargo run -p astra-cli -- memory import --database-path .\data\astra.sqlite --format obsidian --input .\exports\assistant-vault --source-key obsidian-main-vault --agent-id assistant --confirm
```

JSON uses a single bundle file with --format json. Shared export uses
--scope shared. Shared import requires --target-shared --confirm and is
subject to the host policy gate.

## Explicitly deferred

- Continuous bidirectional sync, watchers, conflict resolution, and remote
  Obsidian runtime access.
- Import of archived/expired records and historical status/version replay.
- Automatic merge/update of existing memories.
- Supersession replay and automatic graph repair.
- Import from arbitrary Markdown conventions or arbitrary YAML frontmatter.
  Only Astra's documented Obsidian note format is accepted.
- Attachments, binary assets, embeddings/vectors, and external database IDs as
  runtime identity.
- HTTP endpoints or multi-user import authorization.

## Acceptance criteria

1. Canonical JSON bundle export/import round-trips with a versioned schema.
2. Obsidian notes preserve supported memory fields and multiline content.
3. Export requires explicit scope, is bounded, and produces no partial output.
4. Import preview performs no writes.
5. Import destination namespace is host-selected; source namespace is ignored.
6. Deterministic IDs make exact retries idempotent.
7. Existing mismatched records are conflicts and abort before any write.
8. Shared writes require explicit host authorization.
9. Relationship endpoints must exist in the bundle; Supersedes is rejected.
10. CLI refuses overwrites, rejects symlinks, and requires --confirm.
11. Formatting, workspace tests, and Clippy pass on Ubuntu and Windows.
12. Obsidian export pins its destination directory handle and rejects a symlinked final component.
