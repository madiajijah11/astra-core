# Milestone 2D.9 — Memory Source Governance & Trust Controls

## Objective

Introduce a durable, auditable registry for external memory sources and require
explicit source trust before an import can write to Astra. The registry governs
whether a source is authorized to submit data; it does not declare that the
source's claims are factually correct.

## Trust model

Each logical source key has one current registration and a monotonically
increasing version.

- **Untrusted** — the default state for every new source. Import is denied.
- **Trusted** — an operator has explicitly approved the source identity and
  its integration boundary. Import is permitted, subject to the existing
  preview, namespace, write-gate, conflict, and durable-journal controls.
- **Blocked** — import is denied. This state can be used to revoke an earlier
  trust decision without deleting its history.

Trust applies to a source identity, not to the truth of an individual memory.
Imported memory remains marked with Imported provenance. Trust must never be
translated into confidence, importance, or factual certainty.

Unknown sources are denied. There is no implicit trust-on-first-use, trust by
filename/path, or automatic promotion based on repeated successful imports.

## Core contracts

The provider-neutral core adds:

- `MemorySourceTrust`, `MemorySourceRecord`, and
  `MemorySourceTrustEvent`.
- Explicit source registration, always initialized as Untrusted.
- Version-checked trust transitions with required actor identity and reason.
- Bounded source listing and per-source trust-history queries.
- `MemorySourceGovernanceEngine::authorize_import`, which permits only
  registered sources whose current state is Trusted.

The store accepts actor IDs from the trusted host. The domain layer does not
authenticate an operator or claim that an actor string is an identity proof.

## Persistence and migration

SQLite schema v14 adds:

- `memory_sources`: current label, trust state, timestamps, actor, reason,
  and optimistic version.
- `memory_source_trust_events`: append-only registration and trust transition
  history, uniquely keyed by source and version.
- Indexes for bounded source history queries.
- Database triggers that reject event updates and deletes.

Registration and the initial Untrusted event are committed atomically.
Changing trust updates the current record and appends its event in one
transaction. A stale expected version, a no-op transition, or a backwards
timestamp is rejected. Migration from schema versions 0–13 is additive and
transactional; existing sessions, memories, review candidates, relations, and
import-journal rows are preserved.

## Import enforcement

The interoperability engine requires the source governance engine before any
import can be applied. If the adapter is missing, apply fails closed before
creating or updating an import journal batch or attempting any memory or
relationship write. The CLI always configures this gate. There is no implicit
trust bypass in the default engine configuration.

Preview remains read-only and can inspect a bundle from an Untrusted or
unregistered source; it displays the current trust state and explains that
apply is denied until the source is Trusted. This makes it possible to inspect
data before making a trust decision.

The CLI adds:

```powershell
# Registering never grants import permission.
cargo run -p astra-cli -- memory register-source --database-path .\data\astra.sqlite --source-key obsidian-main-vault --label "Primary Obsidian vault" --actor-id operator --reason "Registered for explicit review"

# Trust is a separate, version-checked decision.
cargo run -p astra-cli -- memory set-source-trust --database-path .\data\astra.sqlite --source-key obsidian-main-vault --trust trusted --expected-version 1 --actor-id operator --reason "Reviewed ownership and import boundary"

cargo run -p astra-cli -- memory sources --database-path .\data\astra.sqlite --limit 50
cargo run -p astra-cli -- memory source-history --database-path .\data\astra.sqlite --source-key obsidian-main-vault --limit 50
```

After a source is Trusted, the normal `memory preview-import` and
`memory import --confirm` workflow remains mandatory. To revoke it, transition
the source to Blocked using its current expected version.

## Conflict and safety policy

- Existing import conflicts still fail closed before writes.
- Source trust does not bypass namespace selection, `HostMemoryWriteGate`,
  explicit CLI confirmation, or the import journal.
- Trust changes require an actor and a bounded reason.
- Trust history is immutable at the SQLite boundary.
- No memory content, credentials, filesystem paths, or raw note payloads are
  stored in the source registry.
- No source is automatically trusted because its import bundle is valid.
- There is no automatic merge, overwrite, or conflict dismissal.

## Acceptance criteria

1. A new source is always created as Untrusted, with an initial audit event.
2. Unregistered, Untrusted, and Blocked sources cannot pass import authorization.
3. Trusted sources pass authorization; changing one to Blocked revokes it.
4. Trust changes use optimistic versions and reject stale or no-op transitions.
5. Registration and trust changes write their event atomically with current state.
6. Event updates and deletes are rejected by database triggers.
7. Source and history queries are validated and bounded.
8. SQLite schema v14 migrates from every supported prior version.
9. CLI preview remains read-only and displays source trust.
10. Imports fail closed when source governance is not configured.
11. CLI import always uses source governance and cannot write from an untrusted source.
12. Formatting, workspace tests, and Clippy pass on Ubuntu and Windows.

## Explicitly deferred

- Semantic cross-source duplicate detection and review-driven conflict
  adjudication beyond the existing fail-closed import conflict plan.
- Per-record trust attestations, signatures, and cryptographic source identity.
- Multi-user authentication/authorization for operator IDs.
- An explicit trust-bypass mode; none is provided by the default engine.
- Automatic source scoring, auto-promotion, or source reputation learning.
- Automatic merge/update of existing memories, bidirectional sync, or watchers.
- Remote source connectivity and source-specific credentials.
