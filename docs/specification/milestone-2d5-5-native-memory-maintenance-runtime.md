# Milestone 2D.5.5 — Native Memory Maintenance Runtime

## Objective

Run bounded, durable memory consolidation scans as an opt-in native Astra Core
service. The service is owned by the runtime, cooperatively stops during
graceful shutdown, and resumes from durable checkpoints after process restart.

## Delivered components

### SQLite schema v12

The additive migration creates:

- \`memory_maintenance_schedules\`: enabled state, cadence, batch/candidate
  limits, lease TTL, retry budget, and next scheduled timestamp.
- \`memory_maintenance_runs\`: one durable run per schedule occurrence,
  status/attempt metadata, cursor, counters, retry timestamp, and fenced lease.
- Indexes for due schedules and run status/retry lookup.

The migration preserves all existing records and advances
\`PRAGMA user_version\` to 12.

### Candidate source

\`SqliteMemoryMaintenanceCandidateSource\` performs bounded lexical retrieval
against the same SQLite memory store. It:

- excludes expired/inactive source memories;
- searches within the source memory's namespace and kind;
- includes the exact scanned source record in the detector candidate pool;
- derives a deterministic, distinct proposal ID from source ID, version, and
  content digest;
- avoids resubmitting a proposal already active or pending;
- selects a canonical source within a duplicate group to avoid mirror proposals.

This milestone does not generate embeddings or perform semantic vector
retrieval. Semantic candidates remain an extension point of the core candidate
source contract.

### Scheduler and durability

\`MemoryMaintenanceScheduler\` polls a persisted schedule and processes the
active memory store in bounded, strictly ordered ID pages. It persists a
checkpoint after each processed record, including the last ID cursor and
aggregate counters.

Workers claim a due run using an expiring lease. Reclaims increment a fencing
token. The scheduler renews its lease during scans and before checkpoint or
completion writes. Stale workers cannot renew or write using an old fencing
token. Retry backoff and terminal failure follow the schedule's configured
\`max_attempts\`.

Candidate requests are validated against the exact scanned record/version,
scan timestamp, namespace, and memory kind. A proposal must use a new memory
ID; it cannot reuse the source record ID.

### Runtime lifecycle and API bootstrap

The runtime supports managed Tokio tasks and a shared shutdown signal.
\`shutdown_and_wait\` signals all managed tasks, waits up to the configured
deadline, aborts tasks that do not exit, and only then transitions the runtime
to Stopped.

The API bootstrap can open the configured SQLite store, idempotently create or
load the schedule, and register the scheduler as a managed runtime task.
Shutdown cancels a running scheduler tick; durable per-record checkpoints and
idempotent review IDs allow safe resume after lease expiry.

The feature is disabled by default. Existing installations do not open a
maintenance database or spawn a background worker unless it is explicitly
enabled in TOML.

## Configuration

The example configuration is in \`config/astra.example.toml\`. To activate it,
set the following:

\`\`\`toml
[memory_maintenance]
enabled = true
database_path = "data/astra.sqlite"
schedule_id = "memory-maintenance-default"
worker_id = "astra-api"
poll_interval_ms = 15000
interval_ms = 86400000
batch_size = 25
max_candidates_per_memory = 20
max_sources_per_plan = 5
lease_ttl_ms = 60000
max_attempts = 3
\`\`\`

The first newly created schedule is due immediately. Existing schedule
definitions are idempotent: their persisted next-run timestamp is retained.
A schedule ID is bound to its settings; changing schedule parameters while
reusing the same ID is rejected rather than silently mutating persisted state.
Use a new schedule ID to create a separately configured schedule. A dedicated
schedule-update API is not part of this milestone.

The configured database path should refer to the intended Astra memory SQLite
database. If it points to a new/empty database, the scheduler will scan that
database, not another application's private storage.

## Safety boundaries

The scheduler creates review proposals only. It does not automatically approve,
rewrite, archive, or delete active memories. Source memories are revalidated
inside the existing atomic approval transaction. Rejection leaves the source
memories unchanged.

The worker is runtime-managed; there is no detached scheduler task. A graceful
shutdown cancels an in-flight tick. An interrupted item may be retried after
lease expiry; deterministic review IDs and the durable cursor make that retry
idempotent.

## Tests and validation

GitHub Actions run #52972400177 on Rust 1.100.1:

- Ubuntu latest: formatting, workspace tests, and Clippy with \`-D warnings\`
  passed.
- Windows Server 2022: formatting, workspace tests, and Clippy with
  \`-D warnings\` passed.
- **214 tests passed, 0 failed on each platform**:
  API 3, astra-core 135, provider adapter 9, SQLite adapter 67.

[Successful Ubuntu + Windows CI run](https://github.com/madiajijah11/astra-core/actions/runs/52972400177).

## Deferred

- Semantic/vector candidate retrieval integration.
- Authenticated review management and HTTP endpoints.
- Dedicated schedule-update, pause/resume, and administrative control APIs.
- Multi-schedule worker supervisor and operational metrics endpoints.
- Windows local validation is not required for each commit while the Windows CI
  runner remains green; local validation remains useful for environment-specific
  diagnostics.
