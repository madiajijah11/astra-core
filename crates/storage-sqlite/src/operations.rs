use anyhow::{bail, Context, Result};
use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteConnection, SqliteJournalMode},
    Connection,
};
use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokio::fs;

use crate::CURRENT_SCHEMA_VERSION;

static STAGING_COUNTER: AtomicU64 = AtomicU64::new(1);
const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseVerification {
    pub schema_version: i64,
    pub file_size_bytes: u64,
    pub integrity_check: &'static str,
    pub foreign_key_violations: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupReport {
    pub source_path: PathBuf,
    pub backup_path: PathBuf,
    pub schema_version: i64,
    pub file_size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreReport {
    pub backup_path: PathBuf,
    pub database_path: PathBuf,
    pub schema_version: i64,
    pub file_size_bytes: u64,
}

/// Verify SQLite page integrity and foreign-key consistency without running migrations.
pub async fn verify_database(path: impl AsRef<Path>) -> Result<DatabaseVerification> {
    let path = fs::canonicalize(path.as_ref()).await.with_context(|| {
        format!(
            "failed to resolve SQLite database '{}'",
            path.as_ref().display()
        )
    })?;
    let file_name = path
        .file_name()
        .context("SQLite database path must include a file name")?
        .to_string_lossy();
    let wal_path = path.with_file_name(format!("{file_name}-wal"));
    let has_committed_wal = match fs::metadata(&wal_path).await {
        Ok(metadata) => metadata.len() > 0,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => {
            return Err(error).with_context(|| {
                format!(
                    "failed to inspect SQLite WAL sidecar '{}'",
                    wal_path.display()
                )
            });
        }
    };
    let mut connection = open_readonly_connection(&path, !has_committed_wal).await?;

    let schema_version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&mut connection)
        .await
        .context("failed to read SQLite schema version")?;
    validate_schema_version(schema_version)?;

    let integrity_rows: Vec<String> = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_all(&mut connection)
        .await
        .context("SQLite integrity_check failed to execute")?;
    if integrity_rows.len() != 1 || integrity_rows[0] != "ok" {
        let detail = integrity_rows
            .iter()
            .take(8)
            .cloned()
            .collect::<Vec<_>>()
            .join("; ");
        bail!("SQLite integrity check did not return 'ok': {detail}");
    }

    let foreign_key_rows = sqlx::query("PRAGMA foreign_key_check")
        .fetch_all(&mut connection)
        .await
        .context("SQLite foreign_key_check failed to execute")?;
    if !foreign_key_rows.is_empty() {
        bail!(
            "SQLite foreign-key check found {} violation(s)",
            foreign_key_rows.len()
        );
    }

    connection
        .close()
        .await
        .context("failed to close SQLite verification connection")?;

    let file_size_bytes = fs::metadata(&path)
        .await
        .with_context(|| {
            format!(
                "failed to read SQLite database metadata '{}'",
                path.display()
            )
        })?
        .len();

    Ok(DatabaseVerification {
        schema_version,
        file_size_bytes,
        integrity_check: "ok",
        foreign_key_violations: 0,
    })
}

/// Create a transactionally consistent SQLite snapshot using VACUUM INTO.
///
/// The operation reads the live database through SQLite itself, so committed WAL
/// frames are included. It does not open the Astra store and therefore does not
/// run or advance schema migrations.
pub async fn backup_database(
    source_path: impl AsRef<Path>,
    destination_path: impl AsRef<Path>,
) -> Result<BackupReport> {
    let source = fs::canonicalize(source_path.as_ref())
        .await
        .with_context(|| {
            format!(
                "failed to resolve source database '{}'",
                source_path.as_ref().display()
            )
        })?;
    let source_report = verify_database(&source).await?;
    let destination = prepare_new_destination(destination_path.as_ref()).await?;
    if source == destination {
        bail!("backup destination must be different from the source database");
    }

    let staging_path = next_staging_path(&destination).await?;
    let _staging_guard = StagingFile(staging_path.clone());
    let staging_text = staging_path
        .to_str()
        .context("SQLite backup staging path must be valid UTF-8")?;

    let mut connection = open_connection(&source).await?;
    sqlx::query("VACUUM INTO ?1")
        .bind(staging_text)
        .execute(&mut connection)
        .await
        .context("SQLite VACUUM INTO backup failed")?;
    connection
        .close()
        .await
        .context("failed to close SQLite backup connection")?;

    set_private_file_permissions(&staging_path).await?;
    sync_file(&staging_path).await?;
    let staged_report = verify_database(&staging_path).await?;
    if staged_report.schema_version != source_report.schema_version {
        bail!(
            "backup schema version changed during snapshot (source {}, backup {})",
            source_report.schema_version,
            staged_report.schema_version
        );
    }
    publish_without_overwrite(&staging_path, &destination).await?;

    let final_size = fs::metadata(&destination).await?.len();
    Ok(BackupReport {
        source_path: source,
        backup_path: destination,
        schema_version: staged_report.schema_version,
        file_size_bytes: final_size,
    })
}

/// Restore a self-contained Astra backup to a new path without overwriting files.
///
/// The source is verified before copying and the staged destination is verified
/// again before an atomic no-overwrite hard-link publishes it. Restore preserves
/// the backup's schema version; the next application startup performs normal
/// additive migrations.
pub async fn restore_database(
    backup_path: impl AsRef<Path>,
    destination_path: impl AsRef<Path>,
) -> Result<RestoreReport> {
    let backup = fs::canonicalize(backup_path.as_ref())
        .await
        .with_context(|| {
            format!(
                "failed to resolve backup file '{}'",
                backup_path.as_ref().display()
            )
        })?;
    ensure_no_live_wal_sidecar(&backup).await?;
    let backup_report = verify_database(&backup).await?;
    let destination = prepare_new_destination(destination_path.as_ref()).await?;
    if backup == destination {
        bail!("restore destination must be different from the backup file");
    }

    let staging_path = next_staging_path(&destination).await?;
    let _staging_guard = StagingFile(staging_path.clone());
    fs::copy(&backup, &staging_path)
        .await
        .with_context(|| format!("failed to stage restore from '{}'", backup.display()))?;
    set_private_file_permissions(&staging_path).await?;
    sync_file(&staging_path).await?;

    let restored_report = verify_database(&staging_path).await?;
    if restored_report.schema_version != backup_report.schema_version {
        bail!(
            "restore schema version mismatch (backup {}, staged {})",
            backup_report.schema_version,
            restored_report.schema_version
        );
    }
    publish_without_overwrite(&staging_path, &destination).await?;

    let file_size_bytes = fs::metadata(&destination).await?.len();
    Ok(RestoreReport {
        backup_path: backup,
        database_path: destination,
        schema_version: restored_report.schema_version,
        file_size_bytes,
    })
}

async fn open_readonly_connection(
    path: &Path,
    immutable_snapshot: bool,
) -> Result<SqliteConnection> {
    let options = SqliteConnectOptions::new()
        .filename(path)
        .read_only(true)
        .immutable(immutable_snapshot)
        .foreign_keys(true)
        .busy_timeout(SQLITE_BUSY_TIMEOUT);
    SqliteConnection::connect_with(&options)
        .await
        .with_context(|| {
            format!(
                "failed to open SQLite database read-only '{}'",
                path.display()
            )
        })
}

async fn open_connection(path: &Path) -> Result<SqliteConnection> {
    let options = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(false)
        .foreign_keys(true)
        .journal_mode(SqliteJournalMode::Wal)
        .busy_timeout(SQLITE_BUSY_TIMEOUT);
    SqliteConnection::connect_with(&options)
        .await
        .with_context(|| format!("failed to open SQLite database '{}'", path.display()))
}

fn validate_schema_version(version: i64) -> Result<()> {
    if !(0..=CURRENT_SCHEMA_VERSION).contains(&version) {
        bail!(
            "SQLite schema version {version} is outside the supported range 0..={CURRENT_SCHEMA_VERSION}"
        );
    }
    Ok(())
}

async fn prepare_new_destination(path: &Path) -> Result<PathBuf> {
    let file_name = path
        .file_name()
        .filter(|name| !name.is_empty())
        .context("database output path must include a file name")?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).await.with_context(|| {
        format!(
            "failed to create database output directory '{}'",
            parent.display()
        )
    })?;
    let canonical_parent = fs::canonicalize(parent).await.with_context(|| {
        format!(
            "failed to resolve database output directory '{}'",
            parent.display()
        )
    })?;
    let destination = canonical_parent.join(file_name);

    match fs::symlink_metadata(&destination).await {
        Ok(_) => bail!(
            "database output '{}' already exists; no file was overwritten",
            destination.display()
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error).with_context(|| {
                format!(
                    "failed to inspect database output '{}'",
                    destination.display()
                )
            });
        }
    }
    Ok(destination)
}

async fn next_staging_path(destination: &Path) -> Result<PathBuf> {
    let parent = destination
        .parent()
        .context("database destination must have a parent directory")?;
    for _ in 0..32 {
        let counter = STAGING_COUNTER.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(
            ".astra-db-stage-{}-{counter}.sqlite",
            std::process::id()
        ));
        match fs::symlink_metadata(&candidate).await {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(candidate),
            Ok(_) => continue,
            Err(error) => {
                return Err(error).with_context(|| {
                    format!(
                        "failed to inspect database staging path '{}'",
                        candidate.display()
                    )
                });
            }
        }
    }
    bail!("could not allocate a unique SQLite staging path")
}

async fn ensure_no_live_wal_sidecar(backup: &Path) -> Result<()> {
    let file_name = backup
        .file_name()
        .context("backup path must include a file name")?
        .to_string_lossy();
    let wal_path = backup.with_file_name(format!("{file_name}-wal"));
    match fs::metadata(&wal_path).await {
        Ok(metadata) if metadata.len() > 0 => {
            bail!(
                "restore source has a non-empty WAL sidecar '{}'; create a self-contained snapshot with 'astra database backup' first",
                wal_path.display()
            );
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error).with_context(|| {
                format!(
                    "failed to inspect backup WAL sidecar '{}'",
                    wal_path.display()
                )
            });
        }
    }
    Ok(())
}

async fn set_private_file_permissions(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .await
            .with_context(|| {
                format!(
                    "failed to restrict database file permissions '{}'",
                    path.display()
                )
            })?;
    }
    Ok(())
}

async fn sync_file(path: &Path) -> Result<()> {
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .await
        .with_context(|| format!("failed to open database staging file '{}'", path.display()))?;
    file.sync_all()
        .await
        .with_context(|| format!("failed to flush database staging file '{}'", path.display()))?;
    Ok(())
}

async fn publish_without_overwrite(staging: &Path, destination: &Path) -> Result<()> {
    fs::hard_link(staging, destination)
        .await
        .with_context(|| {
            format!(
                "could not atomically publish database output '{}' without overwriting; use a local filesystem that supports hard links",
                destination.display()
            )
        })?;
    let _ = fs::remove_file(staging).await;
    Ok(())
}

struct StagingFile(PathBuf);

impl Drop for StagingFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SqliteSessionStore, SqliteStoreOptions};
    use tempfile::tempdir;

    async fn insert_populated_fixture(path: &Path) -> SqliteConnection {
        let store = SqliteSessionStore::open(SqliteStoreOptions::new(path))
            .await
            .unwrap();
        store.close().await;

        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(false)
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal);
        let mut connection = SqliteConnection::connect_with(&options).await.unwrap();
        let case_id = format!("lcs-{}", "0".repeat(64));
        let hash = "0".repeat(64);

        sqlx::query(
            "INSERT INTO sessions (id, agent_id, title, status, created_at_ms, updated_at_ms, version) VALUES ('backup-session', 'backup-agent', 'Backup fixture', 'active', 1000, 1000, 1)"
        )
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO conversation_messages (id, session_id, sequence, role, content, created_at_ms, execution_json) VALUES ('backup-user', 'backup-session', 1, 'user', 'Backup fixture user message', 1000, NULL)"
        )
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO conversation_turns (turn_id, session_id, agent_id, user_message_id, assistant_message_id, status, created_at_ms, updated_at_ms, failure_code, version) VALUES ('backup-turn', 'backup-session', 'backup-agent', 'backup-user', NULL, 'pending', 1000, 1000, NULL, 1)"
        )
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO conversation_turn_leases (turn_id, owner_id, fencing_token, acquired_at_ms, expires_at_ms, updated_at_ms) VALUES ('backup-turn', 'backup-worker', 1, 1000, 2000, 1000)"
        )
        .execute(&mut connection)
        .await
        .unwrap();

        sqlx::query(
            "INSERT INTO memories (memory_id, namespace_kind, agent_id, kind, title, content, provenance_origin, provenance_reference, confidence, importance, status, created_at_ms, updated_at_ms, expires_at_ms, version) VALUES ('backup-memory', 'agent', 'backup-agent', 'fact', 'Backup memory', 'Private memory fixture for backup testing', 'user_provided', NULL, 95, 5, 'active', 1000, 1000, NULL, 1)"
        )
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO memory_tags (memory_id, tag) VALUES ('backup-memory', 'backup-fixture')",
        )
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO memory_sources (source_key, label, trust_status, registered_at_ms, updated_at_ms, updated_by, decision_reason, version) VALUES ('backup-source', 'Backup source', 'blocked', 1000, 1002, 'operator', 'blocked for backup fixture', 2)"
        )
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO memory_source_trust_events (source_key, version, previous_trust_status, trust_status, actor_id, reason, changed_at_ms) VALUES ('backup-source', 1, NULL, 'untrusted', 'operator', 'registered', 1000), ('backup-source', 2, 'untrusted', 'blocked', 'operator', 'blocked for fixture', 1002)"
        )
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO memory_lifecycle_cases (case_id, source_key, trigger, source_trust, source_trust_version, policy_version, created_at_ms) VALUES (?1, 'backup-source', 'source_blocked', 'blocked', 2, 1, 1003)"
        )
        .bind(&case_id)
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO memory_source_lineage (source_key, batch_id, object_kind, source_fingerprint, target_id, outcome, recorded_at_ms) VALUES ('backup-source', NULL, 'memory', 'srcm-0000000000000000000000000000000000000000000000000000000000000000', 'backup-memory', 'created', 1001)"
        )
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO memory_lifecycle_case_items (case_id, source_fingerprint, target_memory_id, expected_memory_version, source_recorded_at_ms) VALUES (?1, 'srcm-0000000000000000000000000000000000000000000000000000000000000000', 'backup-memory', 1, 1001)"
        )
        .bind(&case_id)
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO memory_lifecycle_decisions (case_id, source_fingerprint, target_memory_id, decision, actor_id, reason, decided_at_ms, resulting_memory_version) VALUES (?1, 'srcm-0000000000000000000000000000000000000000000000000000000000000000', 'backup-memory', 'retain', 'operator', 'kept during backup fixture', 1004, 1)"
        )
        .bind(&case_id)
        .execute(&mut connection)
        .await
        .unwrap();
        let reminder_id = format!("lrm-{}", "0".repeat(64));
        sqlx::query(
            "INSERT INTO memory_lifecycle_review_reminders (reminder_id, case_id, source_key, pending_items, window_start_ms, queued_at_ms) VALUES (?1, ?2, 'backup-source', 1, 1000, 1005)"
        )
        .bind(&reminder_id)
        .bind(&case_id)
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO memory_lifecycle_review_reminder_acks (reminder_id, actor_id, reason, acknowledged_at_ms) VALUES (?1, 'operator', 'acknowledged in backup fixture', 1006)"
        )
        .bind(&reminder_id)
        .execute(&mut connection)
        .await
        .unwrap();
        let reminder_id = format!("lrm-{}", "0".repeat(64));
        sqlx::query(
            "INSERT INTO conversation_memory_context_snapshots (turn_id, session_id, agent_id, query_sha256, retrieval_as_of_ms, system_message, memory_ids_json, estimated_tokens, format_version, created_at_ms, content_sha256) VALUES ('backup-turn', 'backup-session', 'backup-agent', ?1, 1000, NULL, '[]', 0, 1, 1000, ?1)"
        )
        .bind(&hash)
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO tool_execution_ledger (call_id, tool_id, agent_id, session_id, status, first_seen_at_ms, updated_at_ms, duration_ms, failure_code, execution_started, resolution) VALUES ('backup-call', 'memory.search', 'backup-agent', 'backup-session', 'completed', 1000, 1001, 1, NULL, 1, NULL)"
        )
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO tool_execution_batches (turn_id, round_index, agent_id, session_id, assistant_content, finish_reason, usage_json, calls_json, created_at_ms) VALUES ('backup-turn', 1, 'backup-agent', 'backup-session', '', 'other', NULL, '[]', 1001)"
        )
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO tool_execution_results (execution_call_id, turn_id, round_index, ordinal, tool_call_id, tool_name, result_content, checkpointed_at_ms) VALUES ('backup-call', 'backup-turn', 1, 1, 'provider-call', 'memory.search', '{\"records\":[]}', 1002)"
        )
        .execute(&mut connection)
        .await
        .unwrap();

        connection
    }

    #[tokio::test]
    async fn backup_snapshots_committed_wal_data_and_restore_preserves_all_fixture_categories() {
        let directory = tempdir().unwrap();
        let source = directory.path().join("source.sqlite");
        let backup = directory.path().join("backups").join("snapshot.sqlite");
        let restored = directory.path().join("restored").join("astra.sqlite");
        let writer = insert_populated_fixture(&source).await;

        let report = backup_database(&source, &backup).await.unwrap();
        assert_eq!(report.schema_version, CURRENT_SCHEMA_VERSION);
        let backup_verification = verify_database(&backup).await.unwrap();
        assert_eq!(backup_verification.integrity_check, "ok");
        assert_eq!(backup_verification.foreign_key_violations, 0);

        let restore_report = restore_database(&backup, &restored).await.unwrap();
        assert_eq!(restore_report.schema_version, CURRENT_SCHEMA_VERSION);
        let mut restored_connection = open_connection(&restored).await.unwrap();
        for table in [
            "sessions",
            "conversation_messages",
            "conversation_turns",
            "conversation_turn_leases",
            "memories",
            "memory_tags",
            "memory_sources",
            "memory_source_trust_events",
            "memory_source_lineage",
            "memory_lifecycle_cases",
            "memory_lifecycle_case_items",
            "memory_lifecycle_decisions",
            "memory_lifecycle_review_reminders",
            "memory_lifecycle_review_reminder_acks",
            "conversation_memory_context_snapshots",
            "tool_execution_ledger",
            "tool_execution_batches",
            "tool_execution_results",
        ] {
            let query = format!("SELECT COUNT(*) FROM {table}");
            let count: i64 = sqlx::query_scalar(&query)
                .fetch_one(&mut restored_connection)
                .await
                .unwrap();
            let expected = if table == "memory_source_trust_events" {
                2
            } else {
                1
            };
            assert_eq!(count, expected, "unexpected restored row count in {table}");
        }

        assert!(restore_database(&backup, &restored).await.is_err());
        assert!(backup_database(&source, &backup).await.is_err());
        restored_connection.close().await.unwrap();
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn restore_rejects_a_live_database_with_wal_sidecar() {
        let directory = tempdir().unwrap();
        let source = directory.path().join("source.sqlite");
        let target = directory.path().join("target.sqlite");
        let mut writer = insert_populated_fixture(&source).await;
        sqlx::query("UPDATE memories SET updated_at_ms = 1001, version = 2 WHERE memory_id = 'backup-memory'")
            .execute(&mut writer)
            .await
            .unwrap();
        let wal_path = directory.path().join("source.sqlite-wal");
        assert!(fs::metadata(&wal_path).await.unwrap().len() > 0);
        let result = restore_database(&source, &target).await;
        assert!(result.is_err());
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn verification_rejects_corrupt_or_newer_schema_files() {
        let directory = tempdir().unwrap();
        let corrupt = directory.path().join("corrupt.sqlite");
        fs::write(&corrupt, b"not a SQLite database").await.unwrap();
        assert!(verify_database(&corrupt).await.is_err());

        let newer = directory.path().join("newer.sqlite");
        let mut connection = insert_populated_fixture(&newer).await;
        sqlx::query(&format!(
            "PRAGMA user_version = {}",
            CURRENT_SCHEMA_VERSION + 1
        ))
        .execute(&mut connection)
        .await
        .unwrap();
        connection.close().await.unwrap();
        assert!(verify_database(&newer).await.is_err());
    }

    #[tokio::test]
    async fn backup_preserves_legacy_schema_version_without_running_migrations() {
        let directory = tempdir().unwrap();
        let source = directory.path().join("legacy-v17.sqlite");
        let backup = directory.path().join("legacy-v17-backup.sqlite");
        let options = SqliteConnectOptions::new()
            .filename(&source)
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal);
        let mut connection = SqliteConnection::connect_with(&options).await.unwrap();
        sqlx::query("CREATE TABLE legacy_marker (id INTEGER PRIMARY KEY, value TEXT NOT NULL)")
            .execute(&mut connection)
            .await
            .unwrap();
        sqlx::query("INSERT INTO legacy_marker(id, value) VALUES (1, 'pre-upgrade snapshot')")
            .execute(&mut connection)
            .await
            .unwrap();
        sqlx::query("PRAGMA user_version = 17")
            .execute(&mut connection)
            .await
            .unwrap();

        let report = backup_database(&source, &backup).await.unwrap();
        assert_eq!(report.schema_version, 17);
        assert_eq!(verify_database(&source).await.unwrap().schema_version, 17);
        assert_eq!(verify_database(&backup).await.unwrap().schema_version, 17);
        connection.close().await.unwrap();
    }

    #[tokio::test]
    async fn verification_rejects_foreign_key_violations() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("foreign-key-violation.sqlite");
        let options = SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true)
            .foreign_keys(false)
            .journal_mode(SqliteJournalMode::Wal);
        let mut connection = SqliteConnection::connect_with(&options).await.unwrap();
        sqlx::query("CREATE TABLE parents (id INTEGER PRIMARY KEY)")
            .execute(&mut connection)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE children (parent_id INTEGER REFERENCES parents(id))")
            .execute(&mut connection)
            .await
            .unwrap();
        sqlx::query("INSERT INTO children(parent_id) VALUES (999)")
            .execute(&mut connection)
            .await
            .unwrap();
        sqlx::query("PRAGMA user_version = 18")
            .execute(&mut connection)
            .await
            .unwrap();
        connection.close().await.unwrap();

        assert!(verify_database(&path).await.is_err());
    }
}
