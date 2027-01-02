# Milestone 2D.18 — Data Operations and Deployment Runbook

## Objective

Make Astra Core V1 installations recoverable and repeatably deployable. The
database operations must respect SQLite WAL mode, preserve the current schema
version, verify real application data, never overwrite an existing file, and
make the schema upgrade/rollback boundary explicit.

## SQLite operation contract

### Verify

`verify_database(path)`:

- Opens the existing file without creating a new database.
- Uses a read-only connection and never changes journal mode or schema.
- If committed WAL frames exist, reads them through a normal read-only,
  WAL-aware connection. An offline file without committed WAL frames can be
  inspected in immutable read-only mode.
- Reads `PRAGMA user_version` and accepts only 0–18.
- Runs `PRAGMA integrity_check` and requires exactly one `ok` result.
- Runs `PRAGMA foreign_key_check` and rejects any violations.
- Reports schema version, file size, and verification summary.
- Does not open SqliteSessionStore and does not run migrations.

### Backup

`backup_database(source, destination)`:

- Verifies the source before taking a snapshot.
- Uses SQLite `VACUUM INTO` on the live file-backed database in WAL mode.
  It does not copy only the main .sqlite file and therefore includes
  committed content still present in WAL.
- Does not invoke the application schema migration dispatcher.
- Stages to a unique path in the destination directory, checks integrity and
  foreign keys, flushes the staged file, and checks schema-version equality.
- Publishes by a no-overwrite hard link. Existing output paths are rejected.
- Sets Unix backup file mode to 0600. Windows uses inherited destination
  directory ACLs; operators must restrict the backup directory.
- Produces a standalone SQLite backup without requiring a WAL sidecar.

### Restore

`restore_database(backup, destination)`:

- Verifies the source backup before copying.
- Rejects a non-empty -wal sidecar; the backup must be a standalone Astra
  snapshot created by `astra database backup`.
- Rejects an existing destination; no file is overwritten.
- Stages the copy in the destination directory, applies Unix 0600 permissions,
  flushes it, runs integrity and foreign-key checks, and verifies the schema
  version matches the backup.
- Publishes the verified result with a no-overwrite hard link.
- Does not change `PRAGMA user_version` and does not run migrations.

The application migration dispatcher still performs the normal additive
migration sequence on startup. Restore is never performed against a running
Astra process; the operator first stops the service, preserves the existing
database and WAL/SHM sidecars, and restores to a new/empty path.

## CLI

~~~text
astra database backup --database-path <live.sqlite> --output <new-backup.sqlite>
astra database verify --database-path <database-or-backup.sqlite>
astra database restore --backup-path <backup.sqlite> --database-path <new-database.sqlite> --confirm
~~~

All output paths are no-overwrite. Backup and verify are read/snapshot
operations and do not migrate. Restore requires explicit confirmation.

## Populated-data validation

Integration tests use an actual SQLite v18 schema created through
`SqliteSessionStore`, then populate and restore rows from 18 real tables:

- sessions, conversation messages, pending turn, and worker lease;
- private memory and tags;
- memory source registry, trust event history, and source lineage;
- lifecycle case, case item, decision, queued reminder, and reminder ack;
- durable conversation memory-context snapshot;
- tool execution ledger, batch checkpoint, and result checkpoint.

After backup and restore, tests query each actual table and verify its rows are
present. The source database remains open while the backup is taken so writes
remain in WAL; this proves the snapshot captures committed WAL data.

Additional tests cover:
- legacy schema v17 backup without migration/version advance;
- rejection of a database with foreign-key violations;
- rejection of a corrupt database and a database newer than schema v18;
- refusal to restore a live database with a non-empty WAL sidecar;
- refusal to overwrite an existing backup or restore destination.

## First-run configuration validation

The CLI `astra check-config` always validates TOML semantics. When
`conversation.enabled = true`, it also:

1. Requires a loopback API bind address for the V1 single-host deployment.
2. Loads and validates the configured AgentProfile and provider config.
3. Rejects placeholder model IDs such as `YOUR_MODEL_ID`,
   `your-model-name`, `placeholder`, and `replace_me`.
4. Requires the agent's `model.provider` to match the provider config's
   `provider_id`.
5. Requires the configured conversation API token environment variable and
   validates a minimum length of 32 bytes.
6. Requires the provider API-key environment variable to be present and
   non-empty. Secret values are never printed.

Tests exercise successful validation, placeholder rejection, provider
mismatch, missing secrets, short API tokens, and non-loopback bind addresses.
Secret reads are injected into the validation helper in unit tests; tests do
not mutate the process environment.

Remote clients reach the loopback-bound API only through a TLS reverse proxy.
The API does not trust X-Forwarded-For; behind the proxy per-IP limits see the
proxy peer address.

## Deployment target and runbook

The V1 production deployment target is Linux under systemd, with Nginx (or
another TLS reverse proxy) in front. The repository runbook includes a unit
file with pre-start config validation, service user/group, persistent
data/backup/log locations, restricted config/profile/secret permissions,
graceful SIGTERM shutdown, health/readiness probes, and SSE buffering guidance.

Windows is supported for local operations through PowerShell: set the required
environment variables, run the API binary, stop gracefully with Ctrl+C, and
use the same CLI backup/verify/restore commands. A Windows service wrapper
is not part of V1.

## Data security, retention, and rollback

- Astra does not encrypt SQLite files or backups at rest. Use owner-only
  permissions/ACLs and volume encryption where required.
- Database and backups contain private conversation, memory, provider tool
  results, source-governance, lifecycle, and context snapshot data.
- Protect database, WAL/SHM, configuration, secrets, and backup directories.
- The runbook suggests 7 daily, 4 weekly, and 6 monthly backups as a starting
  point; operators adjust policy to data sensitivity and recovery needs.
- Keep at least one backup outside the host and periodically restore into a
  separate path.
- Schema v18 is current. The migration dispatcher supports user_version 0–17
  and upgrades transactionally to 18. Future versions are rejected.
- Before upgrade: stop writers, verify, create and verify a WAL-safe backup,
  then deploy the reviewed binary and start it.
- Rollback is restore-based: stop the service, preserve the upgraded database,
  restore the pre-upgrade backup into an empty/new path, and run the previous
  binary against that restored database. Never run an older binary against a
  database already migrated to a newer schema.
- Backup/restore does not reconcile Unknown external tool calls. Use the
  existing operator reconciliation workflow and never automatically replay an
  uncertain external side effect.

## Acceptance criteria

1. Backup of a live WAL-mode SQLite DB captures committed WAL data.
2. Backup output is standalone, integrity-checked, foreign-key checked, and
   has the same schema version as the source.
3. Backup does not run or advance schema migrations.
4. Restore preserves data, foreign keys, and schema version and refuses
   overwrite or non-empty WAL sidecar sources.
5. Verification rejects corrupt files, foreign-key violations, and versions
   newer than 18.
6. Tests cover real populated Astra schema v18 data across conversation,
   memory, governance/lineage/lifecycle, memory snapshots, and tool checkpoint
   tables.
7. First-run config check rejects placeholder model IDs, provider mismatch,
   missing secrets, short API tokens, and non-loopback bind when conversation
   is enabled.
8. Linux systemd/TLS reverse-proxy and Windows PowerShell operating
   instructions document paths, permissions, secret injection, graceful
   shutdown, retention, no-at-rest-encryption, schema upgrade, and rollback.
9. Formatting, full workspace tests, and Clippy pass on Ubuntu and Windows.

## Explicitly deferred

- Online backup upload to remote object storage.
- Backup encryption or key management inside Astra Core.
- Automatic retention deletion and scheduled backup worker.
- Windows Service wrapper.
- Docker/Compose packaging and Kubernetes deployment.
- Automatic migration downgrade.
- Cross-host replication, PITR, and transaction-log shipping.
