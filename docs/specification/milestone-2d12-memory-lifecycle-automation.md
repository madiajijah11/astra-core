# Milestone 2D.12 — Memory Lifecycle Automation

## Objective

Automate the discovery and coordination of source-lifecycle reviews using the
existing durable memory-maintenance scheduler. Automation may create review
snapshots and queue reminders. It must never approve, reject, archive, overwrite,
or delete a memory automatically.

## Runtime integration

Lifecycle automation is an optional phase inside the existing
`MemoryMaintenanceScheduler` run. It uses the same managed runtime task,
SQLite store, schedule, maintenance lease, and fencing token; it does not start
a second worker or a competing scheduler.

The lifecycle phase runs after the normal active-memory maintenance scan. It
uses the maintenance run's stable `started_at_ms` as the review snapshot time.
Each source is processed in stable source-key order, and the phase renews the
parent lease while moving through sources and while creating reminders.

A source registry larger than the configured per-run limit fails closed rather
than silently processing a partial registry. Configure a higher limit (up to
99 sources per run) before retrying.

## Durable progress and retry

SQLite schema v17 adds a lifecycle automation checkpoint keyed to the parent
maintenance `run_id`. It records the last completed source key, source count,
case count, reminder count, completion flag, and update timestamp.

Checkpoint writes verify the parent maintenance run is still running under the
same fencing token and an unexpired lease. A retry resumes after the last
persisted source. Deterministic case IDs and reminder IDs make repeated
operations safe after a crash between case creation, reminder enqueue, and
checkpoint advancement.

A checkpoint remains associated with its parent maintenance run. A later
scheduled maintenance run gets an independent lifecycle checkpoint.

## Source processing

For each registered source:

- No retention policy means no lifecycle automation for that source.
- A Blocked source with `review_on_block = true` may open a
  `source_blocked` review case.
- Untrusted or Trusted sources with an age-retention policy may open a
  `retention_due` review case.
- Blocked sources do not enter the age-based path.
- Source fingerprints already present in prior lifecycle cases are excluded
  from new cases. This prevents already-reviewed source records from being
  repeatedly reintroduced.
- Empty review sets do not create empty cases.

Case contents remain limited to source fingerprints, Astra memory IDs, source
timestamps, and expected memory versions. No memory text is copied to the
automation checkpoint or reminder outbox.

## Reminder outbox

Automation queues at most one reminder per lifecycle case per configured
reminder window. The reminder ID is deterministic from the case ID and window
start. Duplicate enqueue is idempotent, including when a reviewer resolves
some items after the first enqueue.

Schema v17 adds:

- `memory_lifecycle_automation_checkpoints`
- `memory_lifecycle_review_reminders`
- `memory_lifecycle_review_reminder_acks`

Reminder rows and acknowledgement rows are immutable. Acknowledging a reminder
means only that an operator has seen it; it does not acknowledge the lifecycle
case, make a Retain/Archive decision, or modify a memory.

This milestone provides a durable local outbox and CLI visibility. It does not
send email, push, webhook, or third-party notifications. Delivery transports
remain a future integration.

## Configuration

Lifecycle automation is disabled by default and requires native maintenance
to be enabled:

```toml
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

lifecycle_automation_enabled = true
lifecycle_reminder_interval_ms = 604800000
lifecycle_max_sources_per_run = 99
```

- `lifecycle_automation_enabled`: explicit opt-in; default false.
- `lifecycle_reminder_interval_ms`: reminder cadence window from 1 minute to
  1 year; default 7 days.
- `lifecycle_max_sources_per_run`: bounded source registry scan from 1 to 99;
  default 99.

## CLI

List pending reminders:

```powershell
cargo run -p astra-cli -- memory lifecycle-reminders --database-path .\data\astra.sqlite --limit 50
```

Include previously acknowledged reminders:

```powershell
cargo run -p astra-cli -- memory lifecycle-reminders --database-path .\data\astra.sqlite --include-acknowledged --limit 50
```

Acknowledge a reminder without deciding the review:

```powershell
cargo run -p astra-cli -- memory acknowledge-lifecycle-reminder --database-path .\data\astra.sqlite --reminder-id lrm-<64-hex-digest> --actor-id operator --reason "Review notification seen"
```

Reviewers still use the explicit 2D.11 case and item commands to decide Retain
or Archive for each memory.

## Acceptance criteria

1. Lifecycle automation is opt-in and is rejected when native maintenance is disabled.
2. It runs within the existing managed worker and parent maintenance schedule.
3. Every automation operation that writes a checkpoint or queues a reminder is
   protected by the parent maintenance lease and fencing token.
4. The configured source limit is checked before partial scanning.
5. Sources are processed in stable order and progress is durable.
6. Retried runs resume after the last persisted source.
7. Blocked and retention-due policy paths are distinct and use existing
   source-governance and lifecycle engines.
8. Source fingerprints already represented in lifecycle cases are not added to
   a duplicate case.
9. Empty candidate sets do not create empty lifecycle cases.
10. Review reminders are idempotent per case and reminder window.
11. Reminder acknowledgement is immutable, auditable, and separate from review
    decisions.
12. Automation never changes a memory's active/archived state.
13. Memory content is not copied into automation checkpoints or reminders.
14. SQLite v17 upgrades v16 and preserves all existing memory/source/review data.
15. Formatting, workspace tests, and Clippy pass on Ubuntu and Windows.

## Explicitly deferred

- Email, mobile push, chat, webhook, or third-party notification delivery.
- Automatic Retain/Archive decisions or bulk approvals.
- Automatic archive or content deletion.
- Legal holds and user-defined multi-stage escalation policies.
- Independent scheduler workers, queue brokers, or external job services.
- A dashboard/UI for reminder acknowledgement and lifecycle case review.
