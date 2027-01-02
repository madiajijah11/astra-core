use anyhow::{bail, Context, Result};
use astra_core::{
    AcknowledgeMemoryLifecycleReminderRequest, AgentProfile, AstraConfig,
    ConversationRecoveryCoordinator, ConversationTurnStore, HostMemoryWriteGate, MemoryEngine,
    MemoryExportRequest, MemoryExportScope, MemoryImportBatchId, MemoryImportJournalStore,
    MemoryImportListQuery, MemoryImportTarget, MemoryInterchangeBundle,
    MemoryInteroperabilityEngine, MemoryLifecycleAutomationStore, MemoryLifecycleCaseId,
    MemoryLifecycleCaseListQuery, MemoryLifecycleDecisionKind, MemoryLifecycleDecisionRequest,
    MemoryLifecycleReminderId, MemoryLifecycleReminderQuery, MemoryLifecycleTrigger,
    MemoryNamespace, MemoryOrigin, MemoryRelationStore, MemoryScanStore,
    MemorySourceEventListQuery, MemorySourceGovernanceEngine, MemorySourceGovernanceStore,
    MemorySourceLifecycleEngine, MemorySourceLifecycleStore, MemorySourceLineageEngine,
    MemorySourceLineageQuery, MemorySourceLineageStore, MemorySourceLineageTarget,
    MemorySourceListQuery, MemorySourceRetentionPolicy, MemorySourceTrust, MemoryStore,
    MemoryWritePolicy, ObsidianMemoryNote, PendingTurnQuery, RegisterMemorySourceRequest,
    SetMemorySourceRetentionPolicyRequest, SetMemorySourceTrustRequest, ToolCallId,
    ToolExecutionLedger, ToolExecutionResolution, TurnId, MAX_MEMORY_INTERCHANGE_BYTES,
    MAX_MEMORY_INTERCHANGE_RECORDS,
};
use astra_provider_openai_compatible::OpenAiCompatibleConfig;
use astra_storage_sqlite::{
    backup_database, restore_database, verify_database, SqliteSessionStore, SqliteStoreOptions,
    CURRENT_SCHEMA_VERSION,
};
use cap_primitives::fs::open_dir_nofollow;
use cap_std::{ambient_authority, fs::Dir as CapDir, fs::OpenOptions as CapOpenOptions};
use clap::{Parser, Subcommand, ValueEnum};
use std::{
    io::Write as _,
    path::{Component, Path, PathBuf},
    net::SocketAddr,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::io::AsyncWriteExt;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(name = "astra", version, about = "Astra Core command-line interface")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Display configuration and runtime status without starting the runtime.
    Status {
        /// Optional TOML configuration path.
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Validate a TOML configuration file.
    CheckConfig {
        #[arg(default_value = "config/astra.example.toml")]
        path: PathBuf,
    },
    /// Inspect and safely recover durable conversation state.
    Recovery {
        #[command(subcommand)]
        command: RecoveryCommands,
    },
    /// Inspect, export, preview, and explicitly import native memories.
    Memory {
        #[command(subcommand)]
        command: MemoryCommands,
    },
    /// Verify, back up, and restore Astra SQLite databases.
    #[command(alias = "db")]
    Database {
        #[command(subcommand)]
        command: DatabaseCommands,
    },
}

#[derive(Subcommand)]
enum DatabaseCommands {
    /// Create a WAL-consistent, integrity-checked backup without running migrations.
    Backup {
        /// Existing SQLite database path.
        #[arg(long)]
        database_path: PathBuf,
        /// New output file path; existing files are never overwritten.
        #[arg(long)]
        output: PathBuf,
    },
    /// Check SQLite integrity, foreign keys, and supported schema version without migrating.
    Verify {
        /// SQLite database or self-contained Astra backup path.
        #[arg(long)]
        database_path: PathBuf,
    },
    /// Restore a verified self-contained backup into a new path; never overwrites.
    Restore {
        /// Self-contained backup produced by the Astra database backup command.
        #[arg(long)]
        backup_path: PathBuf,
        /// New destination path; the application must be stopped.
        #[arg(long)]
        database_path: PathBuf,
        /// Required explicit confirmation.
        #[arg(long, required = true, action = clap::ArgAction::SetTrue)]
        confirm: bool,
    },
}

#[derive(Subcommand)]
enum RecoveryCommands {
    /// List pending turns that have no active worker lease.
    List {
        /// Explicit SQLite database path; no implicit default is used.
        #[arg(long)]
        database_path: PathBuf,
        /// Maximum number of candidates to display.
        #[arg(long, default_value_t = 50)]
        limit: u32,
    },
    /// Claim an expired turn, fence its prior worker, and classify stale Started calls as Unknown.
    Prepare {
        /// Explicit SQLite database path.
        #[arg(long)]
        database_path: PathBuf,
        /// Stable durable turn identifier.
        turn_id: String,
        /// Unique recovery worker identifier. A unique per-invocation value is generated if omitted.
        #[arg(long)]
        owner_id: Option<String>,
        /// Recovery lease duration in milliseconds.
        #[arg(long, default_value_t = 30_000)]
        lease_ttl_ms: i64,
    },
    /// Reconcile an Unknown execution after an operator has investigated the external outcome.
    Reconcile {
        /// Explicit SQLite database path.
        #[arg(long)]
        database_path: PathBuf,
        /// Stable tool execution call identifier.
        call_id: String,
        /// Confirmed outcome; this does not make the call ID reusable.
        #[arg(long, value_enum)]
        resolution: RecoveryResolutionArg,
        /// Explicit confirmation that the external operation has been investigated.
        #[arg(long, required = true, action = clap::ArgAction::SetTrue)]
        confirm: bool,
    },
}

#[derive(Subcommand)]
enum MemoryCommands {
    /// Export an explicitly selected active-memory scope.
    Export {
        #[arg(long)]
        database_path: PathBuf,
        /// Output format: canonical JSON bundle or Obsidian Markdown directory.
        #[arg(long, value_enum)]
        format: MemoryFormatArg,
        /// Output file for JSON, or a new directory for Obsidian notes.
        #[arg(long)]
        output: PathBuf,
        /// Agent scope by default; Shared must be selected explicitly.
        #[arg(long, value_enum, default_value_t = MemoryScopeArg::Agent)]
        scope: MemoryScopeArg,
        /// Required when --scope agent.
        #[arg(long)]
        agent_id: Option<String>,
        /// Include Shared records alongside this agent's private records.
        #[arg(long, default_value_t = false)]
        include_shared: bool,
        /// Refuse partial export if the selected scope exceeds this limit.
        #[arg(long, default_value_t = 500)]
        max_records: u32,
    },
    /// Produce a no-write import plan and display creates, duplicates, and conflicts.
    PreviewImport {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long, value_enum)]
        format: MemoryFormatArg,
        /// JSON bundle file or Obsidian Markdown directory.
        #[arg(long)]
        input: PathBuf,
        /// Stable host-defined source identity, e.g. obsidian-main-vault.
        #[arg(long)]
        source_key: String,
        /// Trusted agent identity performing the import.
        #[arg(long)]
        agent_id: String,
        /// Import to Shared rather than this agent's private namespace.
        #[arg(long, default_value_t = false)]
        target_shared: bool,
    },
    /// Apply an import plan after explicit confirmation. Insert-only and retry-safe.
    Import {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long, value_enum)]
        format: MemoryFormatArg,
        /// JSON bundle file or Obsidian Markdown directory.
        #[arg(long)]
        input: PathBuf,
        /// Stable host-defined source identity, e.g. obsidian-main-vault.
        #[arg(long)]
        source_key: String,
        /// Trusted agent identity performing the import.
        #[arg(long)]
        agent_id: String,
        /// Import to Shared rather than this agent's private namespace.
        #[arg(long, default_value_t = false)]
        target_shared: bool,
        /// Required before any memory or relationship is written.
        #[arg(long, required = true, action = clap::ArgAction::SetTrue)]
        confirm: bool,
    },
    /// List durable import batches without displaying imported memory content.
    ImportBatches {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        source_key: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: u32,
    },
    /// Inspect one import batch and its immutable item receipts.
    ImportBatch {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        batch_id: String,
    },
    /// List registered memory sources and their current trust status.
    Sources {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long, default_value_t = 50)]
        limit: u32,
    },
    /// Register a source. New sources always begin as Untrusted.
    RegisterSource {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        source_key: String,
        #[arg(long)]
        label: String,
        #[arg(long)]
        actor_id: String,
        #[arg(long)]
        reason: String,
    },
    /// Change source trust with an optimistic version and an auditable reason.
    SetSourceTrust {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        source_key: String,
        #[arg(long, value_enum)]
        trust: SourceTrustArg,
        #[arg(long)]
        expected_version: u64,
        #[arg(long)]
        actor_id: String,
        #[arg(long)]
        reason: String,
    },
    /// Show the immutable trust-decision history for one source.
    SourceHistory {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        source_key: String,
        #[arg(long, default_value_t = 50)]
        limit: u32,
    },
    /// List imported Astra objects first mapped from one registered source.
    SourceLineage {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        source_key: String,
        #[arg(long, default_value_t = 50)]
        limit: u32,
    },
    /// Find the external source mapping for one Astra memory ID.
    MemoryLineage {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        memory_id: String,
        #[arg(long, default_value_t = 20)]
        limit: u32,
    },
    /// List lineage mappings associated with one durable import batch.
    BatchLineage {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        batch_id: String,
        #[arg(long, default_value_t = 100)]
        limit: u32,
    },
    /// Create or update a source retention policy using optimistic concurrency.
    SetSourceRetentionPolicy {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        source_key: String,
        /// Age-based review window in days; omit to disable age-based review.
        #[arg(long)]
        retention_days: Option<u32>,
        /// Whether a Blocked source may open a review case (not an archive action).
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        review_on_block: bool,
        /// Omit for first creation; required when updating an existing policy.
        #[arg(long)]
        expected_version: Option<u64>,
        #[arg(long)]
        actor_id: String,
        #[arg(long)]
        reason: String,
    },
    /// Inspect a source retention policy and its immutable change history.
    SourceRetentionPolicy {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        source_key: String,
        #[arg(long, default_value_t = 50)]
        event_limit: u32,
    },
    /// Open a read-only lifecycle review for a Blocked source or retention-due memories.
    OpenSourceLifecycleReview {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        source_key: String,
        #[arg(long, value_enum)]
        trigger: LifecycleTriggerArg,
    },
    /// List lifecycle review cases for one source.
    SourceLifecycleCases {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        source_key: String,
        #[arg(long, default_value_t = 20)]
        limit: u32,
    },
    /// Inspect one lifecycle review case without displaying memory content.
    SourceLifecycleCase {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        case_id: String,
    },
    /// Explicitly retain or archive one item from a lifecycle review case.
    DecideSourceLifecycleItem {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        case_id: String,
        #[arg(long)]
        source_fingerprint: String,
        #[arg(long)]
        expected_memory_version: u64,
        #[arg(long, value_enum)]
        decision: LifecycleDecisionArg,
        #[arg(long)]
        actor_id: String,
        #[arg(long)]
        reason: String,
    },
    /// List durable lifecycle review reminders from the local outbox.
    LifecycleReminders {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        source_key: Option<String>,
        #[arg(long, default_value_t = false, action = clap::ArgAction::SetTrue)]
        include_acknowledged: bool,
        #[arg(long, default_value_t = 50)]
        limit: u32,
    },
    /// Acknowledge that a lifecycle reminder has been seen. This does not decide its review case.
    AcknowledgeLifecycleReminder {
        #[arg(long)]
        database_path: PathBuf,
        #[arg(long)]
        reminder_id: String,
        #[arg(long)]
        actor_id: String,
        #[arg(long)]
        reason: String,
    },
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum LifecycleTriggerArg {
    SourceBlocked,
    RetentionDue,
}

impl From<LifecycleTriggerArg> for MemoryLifecycleTrigger {
    fn from(value: LifecycleTriggerArg) -> Self {
        match value {
            LifecycleTriggerArg::SourceBlocked => Self::SourceBlocked,
            LifecycleTriggerArg::RetentionDue => Self::RetentionDue,
        }
    }
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum LifecycleDecisionArg {
    Retain,
    Archive,
}

impl From<LifecycleDecisionArg> for MemoryLifecycleDecisionKind {
    fn from(value: LifecycleDecisionArg) -> Self {
        match value {
            LifecycleDecisionArg::Retain => Self::Retain,
            LifecycleDecisionArg::Archive => Self::Archive,
        }
    }
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum RecoveryResolutionArg {
    Completed,
    Failed,
    NotExecuted,
}

impl From<RecoveryResolutionArg> for ToolExecutionResolution {
    fn from(value: RecoveryResolutionArg) -> Self {
        match value {
            RecoveryResolutionArg::Completed => Self::ConfirmedCompleted,
            RecoveryResolutionArg::Failed => Self::ConfirmedFailed,
            RecoveryResolutionArg::NotExecuted => Self::ConfirmedNotExecuted,
        }
    }
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum MemoryFormatArg {
    Json,
    Obsidian,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum MemoryScopeArg {
    Agent,
    Shared,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum SourceTrustArg {
    Untrusted,
    Trusted,
    Blocked,
}

impl From<SourceTrustArg> for MemorySourceTrust {
    fn from(value: SourceTrustArg) -> Self {
        match value {
            SourceTrustArg::Untrusted => Self::Untrusted,
            SourceTrustArg::Trusted => Self::Trusted,
            SourceTrustArg::Blocked => Self::Blocked,
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Status { config } => {
            let loaded = load_config(config.as_deref())?;
            init_logging(&loaded.observability.log_filter);
            let version = env!("CARGO_PKG_VERSION");
            let runtime_name = &loaded.runtime.name;
            let environment = &loaded.runtime.environment;
            println!("Astra Core {version}");
            println!("Runtime: {runtime_name}");
            println!("Environment: {environment}");
            println!("Configuration: valid");
            println!("Runtime state: not started");
        }
        Commands::CheckConfig { path } => {
            let loaded = AstraConfig::load(&path)?;
            init_logging(&loaded.observability.log_filter);
            validate_first_run_config(&loaded)?;
            let runtime_name = &loaded.runtime.name;
            let bind_addr = &loaded.api.bind_addr;
            println!("Configuration OK: {runtime_name}");
            println!("API bind address: {bind_addr}");
            if loaded.conversation.enabled {
                println!("Conversation agent/provider configuration: valid");
                println!("Secret environment variables: present (values redacted)");
            }
        }
        Commands::Recovery { command } => run_recovery(command).await?,
        Commands::Memory { command } => run_memory(command).await?,
        Commands::Database { command } => run_database(command).await?,
    }

    Ok(())
}

async fn run_database(command: DatabaseCommands) -> Result<()> {
    match command {
        DatabaseCommands::Backup {
            database_path,
            output,
        } => {
            let report = backup_database(&database_path, &output)
                .await
                .context("SQLite backup failed")?;
            println!("Backup complete.");
            println!("Source: {}", report.source_path.display());
            println!("Backup: {}", report.backup_path.display());
            println!("Schema version: {}", report.schema_version);
            println!("Size: {} bytes", report.file_size_bytes);
            println!("Integrity: ok; foreign-key violations: 0");
        }
        DatabaseCommands::Verify { database_path } => {
            let report = verify_database(&database_path)
                .await
                .context("SQLite verification failed")?;
            println!("Database verification passed.");
            println!("Path: {}", database_path.display());
            println!("Schema version: {}", report.schema_version);
            println!("Supported schema versions: 0..={CURRENT_SCHEMA_VERSION}");
            println!("Integrity: {}", report.integrity_check);
            println!("Foreign-key violations: {}", report.foreign_key_violations);
            println!("Size: {} bytes", report.file_size_bytes);
        }
        DatabaseCommands::Restore {
            backup_path,
            database_path,
            confirm,
        } => {
            if !confirm {
                bail!("database restore requires explicit --confirm");
            }
            let report = restore_database(&backup_path, &database_path)
                .await
                .context("SQLite restore failed")?;
            println!("Restore complete. The backup was not modified.");
            println!("Restored database: {}", report.database_path.display());
            println!("Source backup: {}", report.backup_path.display());
            println!("Schema version preserved: {}", report.schema_version);
            println!("Size: {} bytes", report.file_size_bytes);
            println!(
                "The next Astra startup will validate and apply any additive schema migrations."
            );
        }
    }
    Ok(())
}

fn validate_first_run_config(config: &AstraConfig) -> Result<()> {
    validate_first_run_config_with(config, |name| std::env::var(name).ok())
}

fn validate_first_run_config_with(
    config: &AstraConfig,
    mut read_environment: impl FnMut(&str) -> Option<String>,
) -> Result<()> {
    config.validate()?;
    if !config.conversation.enabled {
        return Ok(());
    }

    let bind_addr: SocketAddr = config.api.bind_addr.parse()?;
    if !bind_addr.ip().is_loopback() {
        bail!(
            "V1 conversation API must bind to a loopback address; expose it remotely through a TLS reverse proxy"
        );
    }

    let profile = AgentProfile::load(&config.conversation.agent_profile_path)?;
    if is_placeholder_model_id(&profile.model.model) {
        bail!(
            "agent profile contains a placeholder model ID; replace it with the exact model ID supported by the configured endpoint"
        );
    }

    let provider = OpenAiCompatibleConfig::load(&config.conversation.provider_config_path)?;
    if profile.model.provider != provider.provider_id {
        bail!(
            "agent model provider '{}' does not match provider config ID '{}'",
            profile.model.provider,
            provider.provider_id
        );
    }

    let api_token = read_environment(&config.conversation.api_token_env).with_context(|| {
        format!(
            "required environment variable '{}' is not set",
            config.conversation.api_token_env
        )
    })?;
    if api_token.as_bytes().len() < 32 {
        bail!("conversation API token must contain at least 32 bytes");
    }

    let provider_key = read_environment(&provider.api_key_env).with_context(|| {
        format!(
            "required provider secret environment variable '{}' is not set",
            provider.api_key_env
        )
    })?;
    if provider_key.trim().is_empty() {
        bail!("provider secret environment variable is empty");
    }

    Ok(())
}

fn is_placeholder_model_id(value: &str) -> bool {
    let model = value.trim().to_ascii_lowercase();
    model.is_empty()
        || model.starts_with("your_")
        || model.starts_with("your-")
        || model.contains("placeholder")
        || model == "changeme"
        || model == "replace_me"
        || model.starts_with('<')
        || model.ends_with('>')
}

async fn run_recovery(command: RecoveryCommands) -> Result<()> {
    match command {
        RecoveryCommands::List {
            database_path,
            limit,
        } => {
            let now_ms = unix_now_ms()?;
            let store = open_store(&database_path).await?;
            let coordinator = recovery_coordinator(store.clone());
            let candidates = coordinator
                .list_recoverable(
                    PendingTurnQuery {
                        agent_id: None,
                        after_created_at_ms: None,
                        after_turn_id: None,
                        limit,
                    },
                    now_ms,
                )
                .await?;

            if candidates.is_empty() {
                println!("No recoverable pending conversation turns.");
            }
            for candidate in candidates {
                println!(
                    "turn={} session={} agent={} status={:?} created_at_ms={}",
                    candidate.turn.id,
                    candidate.turn.session_id,
                    candidate.turn.agent_id,
                    candidate.turn.status,
                    candidate.turn.created_at_ms
                );
                match candidate.previous_lease {
                    Some(lease) => println!(
                        "  previous_lease owner={} fencing_token={} expires_at_ms={}",
                        lease.owner_id, lease.fencing_token, lease.expires_at_ms
                    ),
                    None => println!("  previous_lease none"),
                }
                for record in candidate.execution_records {
                    println!(
                        "  execution call_id={} tool_id={} status={:?}",
                        record.call_id, record.tool_id, record.status
                    );
                }
            }
            store.close().await;
        }
        RecoveryCommands::Prepare {
            database_path,
            turn_id,
            owner_id,
            lease_ttl_ms,
        } => {
            let now_ms = unix_now_ms()?;
            let turn_id = TurnId::new(turn_id)?;
            let owner_id = owner_id.unwrap_or_else(|| {
                let invocation_nonce = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|elapsed| elapsed.as_nanos())
                    .unwrap_or_default();
                format!("cli-{}-{invocation_nonce}", std::process::id())
            });
            let store = open_store(&database_path).await?;
            let coordinator = recovery_coordinator(store.clone());
            let report = coordinator
                .prepare_turn(turn_id, owner_id.clone(), now_ms, lease_ttl_ms)
                .await?;

            println!("Recovery prepared.");
            println!("Turn: {}", report.turn.id);
            println!("Recovery owner: {}", report.recovery_owner_id);
            println!("Fencing token: {}", report.fencing_token);
            println!(
                "Interrupted Started calls: {}",
                report.interrupted_call_ids.len()
            );
            for call_id in &report.interrupted_call_ids {
                println!("  Unknown: {call_id}");
            }
            println!(
                "Operator attention required: {}",
                report.operator_attention_required
            );
            for record in report.execution_records {
                println!(
                    "  call_id={} status={:?} resolution={:?}",
                    record.call_id, record.status, record.resolution
                );
            }
            store.close().await;
        }
        RecoveryCommands::Reconcile {
            database_path,
            call_id,
            resolution,
            confirm,
        } => {
            if !confirm {
                bail!("reconciliation requires explicit --confirm");
            }
            let store = open_store(&database_path).await?;
            let call_id = ToolCallId::new(call_id)?;
            let record = ToolExecutionLedger::reconcile_unknown(
                store.as_ref(),
                call_id,
                resolution.into(),
                unix_now_ms()? as u64,
            )
            .await
            .context("execution reconciliation was rejected")?;
            println!(
                "Execution reconciled: call_id={} status={:?} resolution={:?}",
                record.call_id, record.status, record.resolution
            );
            println!("The execution identity remains consumed; no automatic replay was performed.");
            store.close().await;
        }
    }
    Ok(())
}

async fn run_memory(command: MemoryCommands) -> Result<()> {
    match command {
        MemoryCommands::Export {
            database_path,
            format,
            output,
            scope,
            agent_id,
            include_shared,
            max_records,
        } => {
            let scope = match scope {
                MemoryScopeArg::Agent => {
                    let agent_id = agent_id.context("--agent-id is required for --scope agent")?;
                    MemoryExportScope::Agent {
                        agent_id,
                        include_shared,
                    }
                }
                MemoryScopeArg::Shared => {
                    if include_shared {
                        bail!("--include-shared applies only to --scope agent");
                    }
                    MemoryExportScope::Shared
                }
            };
            let store = open_store(&database_path).await?;
            let interop = build_interoperability_engine(store.clone(), false);
            let bundle = interop
                .export_bundle(
                    MemoryExportRequest {
                        scope,
                        as_of_ms: unix_now_ms()?,
                        max_records,
                    },
                    unix_now_ms()?,
                )
                .await?;
            write_export(format, &output, &bundle).await?;
            println!(
                "Export complete: {} records, {} relationships, format={:?}, output={}",
                bundle.records.len(),
                bundle.relationships.len(),
                format,
                output.display()
            );
            store.close().await;
        }
        MemoryCommands::PreviewImport {
            database_path,
            format,
            input,
            source_key,
            agent_id,
            target_shared,
        } => {
            let bundle = read_import(format, &input).await?;
            let store = open_store(&database_path).await?;
            let interop = build_interoperability_engine(store.clone(), target_shared);
            let target = import_target(source_key.clone(), agent_id, target_shared)?;
            let plan = interop.plan_import(&bundle, target).await?;
            print_import_plan(&plan);
            let governance = memory_source_governance(store.clone());
            match governance.get(&source_key).await? {
                Some(source) => println!(
                    "Source trust: {:?} (version={})",
                    source.trust, source.version
                ),
                None => println!("Source trust: Unregistered (import apply will be denied)"),
            }
            println!("Preview only: no database writes were performed.");
            store.close().await;
        }
        MemoryCommands::ImportBatches {
            database_path,
            source_key,
            limit,
        } => {
            let store = open_store(&database_path).await?;
            let batches = store
                .list_memory_import_batches(MemoryImportListQuery {
                    source_key,
                    namespace: None,
                    limit,
                })
                .await?;
            if batches.is_empty() {
                println!("No memory import batches found.");
            }
            for batch in batches {
                println!(
                    "batch={} status={:?} source={} agent={} namespace={:?} format_version={} bundle_sha256={}",
                    batch.manifest.id,
                    batch.status,
                    batch.manifest.source_key,
                    batch.manifest.agent_id,
                    batch.manifest.namespace,
                    batch.manifest.format_version,
                    batch.manifest.bundle_sha256
                );
                println!(
                    "  memories: created={} already_present={} conflicts={} expected={}",
                    batch.created_count,
                    batch.already_present_count,
                    batch.conflict_count,
                    batch.manifest.expected_memory_count
                );
                println!(
                    "  relationships: created={} already_present={} expected={} started_at_ms={} completed_at_ms={:?} last_error={:?}",
                    batch.relationships_created_count,
                    batch.relationships_already_present_count,
                    batch.manifest.expected_relationship_count,
                    batch.manifest.started_at_ms,
                    batch.completed_at_ms,
                    batch.last_error_code
                );
            }
            store.close().await;
        }
        MemoryCommands::ImportBatch {
            database_path,
            batch_id,
        } => {
            let id = MemoryImportBatchId::new(batch_id)?;
            let store = open_store(&database_path).await?;
            let details = store
                .get_memory_import_details(id.clone())
                .await?
                .with_context(|| format!("memory import batch '{}' does not exist", id))?;
            let batch = details.batch;
            println!(
                "batch={} status={:?} source={} agent={} namespace={:?}",
                batch.manifest.id,
                batch.status,
                batch.manifest.source_key,
                batch.manifest.agent_id,
                batch.manifest.namespace
            );
            println!(
                "bundle_sha256={} format_version={} started_at_ms={} completed_at_ms={:?} last_error={:?}",
                batch.manifest.bundle_sha256,
                batch.manifest.format_version,
                batch.manifest.started_at_ms,
                batch.completed_at_ms,
                batch.last_error_code
            );
            println!(
                "memory receipts: created={} already_present={} conflicts={} expected={}",
                batch.created_count,
                batch.already_present_count,
                batch.conflict_count,
                batch.manifest.expected_memory_count
            );
            println!(
                "relationship receipts: created={} already_present={} expected={}",
                batch.relationships_created_count,
                batch.relationships_already_present_count,
                batch.manifest.expected_relationship_count
            );
            for receipt in details.memory_items {
                println!(
                    "  memory source_id={} target_id={} outcome={:?} conflict={:?}",
                    receipt.source_id, receipt.target_id, receipt.outcome, receipt.conflict_code
                );
            }
            for receipt in details.relationships {
                println!(
                    "  relationship source_id={} target_id={} outcome={:?}",
                    receipt.source_id, receipt.target_id, receipt.outcome
                );
            }
            store.close().await;
        }
        MemoryCommands::Import {
            database_path,
            format,
            input,
            source_key,
            agent_id,
            target_shared,
            confirm,
        } => {
            if !confirm {
                bail!("memory import requires explicit --confirm");
            }
            let bundle = read_import(format, &input).await?;
            let store = open_store(&database_path).await?;
            let interop = build_interoperability_engine(store.clone(), target_shared);
            let target = import_target(source_key, agent_id, target_shared)?;
            let plan = interop.plan_import(&bundle, target).await?;
            print_import_plan(&plan);
            let report = interop.apply_import_plan(plan).await?;
            println!(
                "Import complete: created={}, already_present={}, relationships_applied={}, relationships_skipped={}",
                report.memories_created,
                report.memories_already_present,
                report.relationships_applied,
                report.relationships_skipped
            );
            store.close().await;
        }
        MemoryCommands::Sources {
            database_path,
            limit,
        } => {
            let store = open_store(&database_path).await?;
            let governance = memory_source_governance(store.clone());
            let sources = governance.list(MemorySourceListQuery { limit }).await?;
            if sources.is_empty() {
                println!("No memory sources are registered.");
            }
            for source in sources {
                println!(
                    "source={} label={:?} trust={:?} version={} updated_at_ms={} updated_by={:?} reason={:?}",
                    source.source_key,
                    source.label,
                    source.trust,
                    source.version,
                    source.updated_at_ms,
                    source.updated_by,
                    source.decision_reason
                );
            }
            store.close().await;
        }
        MemoryCommands::RegisterSource {
            database_path,
            source_key,
            label,
            actor_id,
            reason,
        } => {
            let store = open_store(&database_path).await?;
            let governance = memory_source_governance(store.clone());
            let source = governance
                .register(RegisterMemorySourceRequest {
                    source_key,
                    label,
                    actor_id,
                    reason,
                    registered_at_ms: unix_now_ms()?,
                })
                .await?;
            println!(
                "Source registered: {} trust={:?} version={}. It cannot import until explicitly trusted.",
                source.source_key, source.trust, source.version
            );
            store.close().await;
        }
        MemoryCommands::SetSourceTrust {
            database_path,
            source_key,
            trust,
            expected_version,
            actor_id,
            reason,
        } => {
            let store = open_store(&database_path).await?;
            let governance = memory_source_governance(store.clone());
            let source = governance
                .set_trust(SetMemorySourceTrustRequest {
                    source_key,
                    expected_version,
                    trust: trust.into(),
                    actor_id,
                    reason,
                    changed_at_ms: unix_now_ms()?,
                })
                .await?;
            println!(
                "Source trust updated: {} trust={:?} version={}.",
                source.source_key, source.trust, source.version
            );
            store.close().await;
        }
        MemoryCommands::SourceHistory {
            database_path,
            source_key,
            limit,
        } => {
            let store = open_store(&database_path).await?;
            let governance = memory_source_governance(store.clone());
            let events = governance
                .events(MemorySourceEventListQuery { source_key, limit })
                .await?;
            if events.is_empty() {
                println!("No trust events found for this source.");
            }
            for event in events {
                println!(
                    "source={} version={} previous={:?} trust={:?} at={} actor={:?} reason={:?}",
                    event.source_key,
                    event.version,
                    event.previous_trust,
                    event.trust,
                    event.changed_at_ms,
                    event.actor_id,
                    event.reason
                );
            }
            store.close().await;
        }
        MemoryCommands::SourceLineage {
            database_path,
            source_key,
            limit,
        } => {
            let store = open_store(&database_path).await?;
            let lineage = memory_source_lineage_engine(store.clone());
            let records = lineage
                .list(MemorySourceLineageQuery {
                    source_key: Some(source_key),
                    batch_id: None,
                    target: None,
                    limit,
                })
                .await?;
            print_source_lineage(&records);
            store.close().await;
        }
        MemoryCommands::MemoryLineage {
            database_path,
            memory_id,
            limit,
        } => {
            let target = MemorySourceLineageTarget::Memory(astra_core::MemoryId::new(memory_id)?);
            let store = open_store(&database_path).await?;
            let lineage = memory_source_lineage_engine(store.clone());
            let records = lineage
                .list(MemorySourceLineageQuery {
                    source_key: None,
                    batch_id: None,
                    target: Some(target),
                    limit,
                })
                .await?;
            print_source_lineage(&records);
            store.close().await;
        }
        MemoryCommands::BatchLineage {
            database_path,
            batch_id,
            limit,
        } => {
            let store = open_store(&database_path).await?;
            let lineage = memory_source_lineage_engine(store.clone());
            let records = lineage
                .list(MemorySourceLineageQuery {
                    source_key: None,
                    batch_id: Some(MemoryImportBatchId::new(batch_id)?),
                    target: None,
                    limit,
                })
                .await?;
            print_source_lineage(&records);
            store.close().await;
        }
        MemoryCommands::SetSourceRetentionPolicy {
            database_path,
            source_key,
            retention_days,
            review_on_block,
            expected_version,
            actor_id,
            reason,
        } => {
            let retention_ms = match retention_days {
                Some(days) => Some(
                    i64::from(days)
                        .checked_mul(24 * 60 * 60 * 1_000)
                        .context("retention days exceed the supported range")?,
                ),
                None => None,
            };
            if retention_days == Some(0) {
                bail!("--retention-days must be greater than zero; omit it to disable age-based review");
            }
            let store = open_store(&database_path).await?;
            let lifecycle = memory_source_lifecycle_engine(store.clone());
            let policy = lifecycle
                .set_policy(SetMemorySourceRetentionPolicyRequest {
                    source_key,
                    retention_ms,
                    review_on_block,
                    expected_version,
                    actor_id,
                    reason,
                    updated_at_ms: unix_now_ms()?,
                })
                .await?;
            print_source_retention_policy(&policy);
            store.close().await;
        }
        MemoryCommands::SourceRetentionPolicy {
            database_path,
            source_key,
            event_limit,
        } => {
            let store = open_store(&database_path).await?;
            let lifecycle = memory_source_lifecycle_engine(store.clone());
            match lifecycle.get_policy(&source_key).await? {
                Some(policy) => print_source_retention_policy(&policy),
                None => println!("No retention policy configured for source={source_key}"),
            }
            let events = lifecycle.policy_events(&source_key, event_limit).await?;
            for event in events {
                println!(
                    "  event version={} retention_ms={:?} review_on_block={} at={} actor={} reason={}",
                    event.version, event.retention_ms, event.review_on_block,
                    event.changed_at_ms, event.actor_id, event.reason
                );
            }
            store.close().await;
        }
        MemoryCommands::OpenSourceLifecycleReview {
            database_path,
            source_key,
            trigger,
        } => {
            let store = open_store(&database_path).await?;
            let lifecycle = memory_source_lifecycle_engine(store.clone());
            let case = lifecycle
                .open_review(&source_key, trigger.into(), unix_now_ms()?)
                .await?;
            print_memory_lifecycle_case(&case);
            println!("Review snapshot created. No memory was changed.");
            store.close().await;
        }
        MemoryCommands::SourceLifecycleCases {
            database_path,
            source_key,
            limit,
        } => {
            let store = open_store(&database_path).await?;
            let lifecycle = memory_source_lifecycle_engine(store.clone());
            let cases = lifecycle
                .list_cases(MemoryLifecycleCaseListQuery { source_key, limit })
                .await?;
            for case in cases {
                print_memory_lifecycle_case(&case);
            }
            store.close().await;
        }
        MemoryCommands::SourceLifecycleCase {
            database_path,
            case_id,
        } => {
            let id = MemoryLifecycleCaseId::new(case_id)?;
            let store = open_store(&database_path).await?;
            let lifecycle = memory_source_lifecycle_engine(store.clone());
            let case = lifecycle
                .get_case(id.clone())
                .await?
                .with_context(|| format!("memory lifecycle case '{id}' does not exist"))?;
            print_memory_lifecycle_case(&case);
            store.close().await;
        }
        MemoryCommands::DecideSourceLifecycleItem {
            database_path,
            case_id,
            source_fingerprint,
            expected_memory_version,
            decision,
            actor_id,
            reason,
        } => {
            let id = MemoryLifecycleCaseId::new(case_id)?;
            let store = open_store(&database_path).await?;
            let lifecycle = memory_source_lifecycle_engine(store.clone());
            let result = lifecycle
                .decide(MemoryLifecycleDecisionRequest {
                    case_id: id,
                    source_fingerprint,
                    expected_memory_version,
                    decision: decision.into(),
                    actor_id,
                    reason,
                    decided_at_ms: unix_now_ms()?,
                })
                .await?;
            println!(
                "Lifecycle decision recorded: case={} memory={} decision={:?} resulting_version={} actor={} at={}",
                result.case_id, result.target_memory_id, result.decision,
                result.resulting_memory_version, result.actor_id, result.decided_at_ms
            );
            store.close().await;
        }
        MemoryCommands::LifecycleReminders {
            database_path,
            source_key,
            include_acknowledged,
            limit,
        } => {
            let store = open_store(&database_path).await?;
            let automation: Arc<dyn MemoryLifecycleAutomationStore> = store.clone();
            let reminders = automation
                .list_lifecycle_reminders(MemoryLifecycleReminderQuery {
                    source_key,
                    include_acknowledged,
                    limit,
                })
                .await?;
            if reminders.is_empty() {
                println!("No lifecycle review reminders found.");
            }
            for record in reminders {
                let reminder = record.reminder;
                println!(
                    "reminder={} case={} source={} pending_items={} window_start_ms={} queued_at_ms={} acknowledged={}",
                    reminder.id,
                    reminder.case_id,
                    reminder.source_key,
                    reminder.pending_items,
                    reminder.window_start_ms,
                    reminder.queued_at_ms,
                    record.acknowledgement.is_some()
                );
                if let Some(acknowledgement) = record.acknowledgement {
                    println!(
                        "  acknowledged_at_ms={} actor={} reason={}",
                        acknowledgement.acknowledged_at_ms,
                        acknowledgement.actor_id,
                        acknowledgement.reason
                    );
                }
            }
            store.close().await;
        }
        MemoryCommands::AcknowledgeLifecycleReminder {
            database_path,
            reminder_id,
            actor_id,
            reason,
        } => {
            let store = open_store(&database_path).await?;
            let automation: Arc<dyn MemoryLifecycleAutomationStore> = store.clone();
            let acknowledgement = automation
                .acknowledge_lifecycle_reminder(AcknowledgeMemoryLifecycleReminderRequest {
                    reminder_id: MemoryLifecycleReminderId::new(reminder_id)?,
                    actor_id,
                    reason,
                    acknowledged_at_ms: unix_now_ms()?,
                })
                .await?;
            println!(
                "Lifecycle reminder acknowledged: reminder={} actor={} at={}",
                acknowledgement.reminder_id,
                acknowledgement.actor_id,
                acknowledgement.acknowledged_at_ms
            );
            println!(
                "The review case remains pending until each item receives an explicit decision."
            );
            store.close().await;
        }
    }
    Ok(())
}

fn memory_source_governance(store: Arc<SqliteSessionStore>) -> MemorySourceGovernanceEngine {
    let governance_store: Arc<dyn MemorySourceGovernanceStore> = store;
    MemorySourceGovernanceEngine::new(governance_store)
}

fn memory_source_lineage_engine(store: Arc<SqliteSessionStore>) -> MemorySourceLineageEngine {
    let lineage_store: Arc<dyn MemorySourceLineageStore> = store;
    MemorySourceLineageEngine::new(lineage_store)
}

fn memory_source_lifecycle_engine(store: Arc<SqliteSessionStore>) -> MemorySourceLifecycleEngine {
    let lifecycle_store: Arc<dyn MemorySourceLifecycleStore> = store.clone();
    let memory_store: Arc<dyn MemoryStore> = store.clone();
    MemorySourceLifecycleEngine::new(
        lifecycle_store,
        memory_source_governance(store.clone()),
        memory_source_lineage_engine(store),
        MemoryEngine::new(memory_store),
    )
}

fn print_source_retention_policy(policy: &MemorySourceRetentionPolicy) {
    println!(
        "source={} retention_ms={:?} review_on_block={} version={} updated_at_ms={} updated_by={} reason={}",
        policy.source_key, policy.retention_ms, policy.review_on_block,
        policy.version, policy.updated_at_ms, policy.updated_by, policy.reason
    );
}

fn print_memory_lifecycle_case(case: &astra_core::MemoryLifecycleCase) {
    println!(
        "case={} source={} trigger={:?} trust={:?} trust_version={} policy_version={} created_at_ms={} items={} pending={} resolved={}",
        case.manifest.id, case.manifest.source_key, case.manifest.trigger,
        case.manifest.source_trust, case.manifest.source_trust_version,
        case.manifest.policy_version, case.manifest.created_at_ms, case.items.len(),
        case.pending_count(), case.resolved_count()
    );
    for item in &case.items {
        match &item.decision {
            Some(decision) => println!(
                "  memory={} source_fingerprint={} expected_version={} decision={:?} resulting_version={} actor={} at={}",
                item.memory_id, item.source_fingerprint, item.expected_memory_version,
                decision.decision, decision.resulting_memory_version, decision.actor_id,
                decision.decided_at_ms
            ),
            None => println!(
                "  memory={} source_fingerprint={} expected_version={} decision=pending",
                item.memory_id, item.source_fingerprint, item.expected_memory_version
            ),
        }
    }
}

fn print_source_lineage(records: &[astra_core::MemorySourceLineageRecord]) {
    if records.is_empty() {
        println!("No source lineage mappings found.");
    }
    for record in records {
        println!(
            "source={} kind={:?} source_fingerprint={} target={} outcome={:?} first_batch={} recorded_at_ms={}",
            record.source_key,
            record.target.object_kind(),
            record.source_fingerprint,
            record.target.id(),
            record.outcome,
            record.batch_id
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_else(|| "none".to_owned()),
            record.recorded_at_ms
        );
    }
}

fn build_interoperability_engine(
    store: Arc<SqliteSessionStore>,
    allow_shared_import: bool,
) -> MemoryInteroperabilityEngine {
    let memory_store: Arc<dyn MemoryStore> = store.clone();
    let scan_store: Arc<dyn MemoryScanStore> = store.clone();
    let relation_store: Arc<dyn MemoryRelationStore> = store.clone();
    let memory = MemoryEngine::new(memory_store);
    let write_gate = HostMemoryWriteGate::new(
        memory.clone(),
        MemoryWritePolicy {
            allow_agent_private: !allow_shared_import,
            allow_shared: allow_shared_import,
            allowed_origins: vec![MemoryOrigin::Imported],
        },
    );
    let journal: Arc<dyn MemoryImportJournalStore> = store.clone();
    let governance = memory_source_governance(store.clone());
    let lineage: Arc<dyn MemorySourceLineageStore> = store;
    MemoryInteroperabilityEngine::new(memory, scan_store, Some(relation_store), write_gate)
        .with_import_journal(journal)
        .with_source_governance(governance)
        .with_source_lineage(lineage)
}

fn import_target(
    source_key: String,
    agent_id: String,
    target_shared: bool,
) -> Result<MemoryImportTarget> {
    let namespace = if target_shared {
        MemoryNamespace::Shared
    } else {
        MemoryNamespace::agent(agent_id.clone())?
    };
    Ok(MemoryImportTarget {
        source_key,
        agent_id,
        namespace,
    })
}

async fn write_export(
    format: MemoryFormatArg,
    output: &Path,
    bundle: &MemoryInterchangeBundle,
) -> Result<()> {
    match format {
        MemoryFormatArg::Json => {
            if tokio::fs::try_exists(output).await? {
                bail!(
                    "refusing to overwrite existing export file '{}'",
                    output.display()
                );
            }
            if let Some(parent) = output.parent().filter(|path| !path.as_os_str().is_empty()) {
                tokio::fs::create_dir_all(parent).await?;
            }
            let content = bundle.to_json()?;
            write_new_file(output, content.as_bytes()).await?;
        }
        MemoryFormatArg::Obsidian => {
            let notes = MemoryInteroperabilityEngine::to_obsidian_notes(bundle)?;
            let output = output.to_path_buf();
            tokio::task::spawn_blocking(move || write_obsidian_notes(&output, notes))
                .await
                .context("Obsidian export worker failed")??;
        }
    }
    Ok(())
}

fn open_export_directory(output: &Path) -> Result<CapDir> {
    let directory_name = output
        .file_name()
        .context("Obsidian export destination must name a directory")?;
    let directory_name = Path::new(directory_name);
    let parent_path = output
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    let parent = CapDir::open_ambient_dir(parent_path, ambient_authority())
        .with_context(|| format!("failed to open export parent '{}'", parent_path.display()))?;

    match parent.create_dir(directory_name) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => {
            return Err(error).with_context(|| {
                format!(
                    "failed to create Obsidian export directory '{}'",
                    output.display()
                )
            });
        }
    }

    // Open the final component without following symlinks. Keep the returned
    // directory handle and perform every note write relative to that handle.
    // A later rename or symlink replacement of the path cannot redirect writes.
    let parent_handle = parent.into_std_file();
    let directory_handle =
        open_dir_nofollow(&parent_handle, directory_name).with_context(|| {
            format!(
                "refusing to export into a symlink or non-directory '{}'",
                output.display()
            )
        })?;

    Ok(CapDir::from_std_file(directory_handle))
}

fn write_new_file_in_dir(directory: &CapDir, path: &Path, content: &[u8]) -> Result<()> {
    let mut options = CapOpenOptions::new();
    options.write(true).create_new(true);
    let mut file = directory.open_with(path, &options)?;
    file.write_all(content)?;
    file.sync_all()?;
    Ok(())
}

fn write_obsidian_notes(output: &Path, notes: Vec<ObsidianMemoryNote>) -> Result<()> {
    let directory = open_export_directory(output)?;

    for note in notes {
        let path = Path::new(&note.filename);
        let mut components = path.components();
        if !matches!(components.next(), Some(Component::Normal(_))) || components.next().is_some() {
            bail!("Obsidian export note filename must be a single path component");
        }

        write_new_file_in_dir(&directory, path, note.markdown.as_bytes())
            .with_context(|| format!("failed to create Obsidian note '{}'", note.filename))?;
    }

    Ok(())
}

async fn read_import(format: MemoryFormatArg, input: &Path) -> Result<MemoryInterchangeBundle> {
    match format {
        MemoryFormatArg::Json => {
            let metadata = tokio::fs::metadata(input).await?;
            if metadata.len() > MAX_MEMORY_INTERCHANGE_BYTES as u64 {
                bail!("JSON import file exceeds the configured byte limit");
            }
            let content = tokio::fs::read_to_string(input).await?;
            MemoryInterchangeBundle::from_json(&content)
        }
        MemoryFormatArg::Obsidian => {
            let metadata = tokio::fs::symlink_metadata(input).await?;
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                bail!("Obsidian import root must be a real directory, not a symlink");
            }
            let mut notes = Vec::new();
            let mut total_bytes = 0_usize;
            collect_markdown_notes(input, input, &mut notes, &mut total_bytes).await?;
            MemoryInteroperabilityEngine::from_obsidian_notes(&notes, unix_now_ms()?)
        }
    }
}

async fn collect_markdown_notes(
    root: &Path,
    directory: &Path,
    notes: &mut Vec<ObsidianMemoryNote>,
    total_bytes: &mut usize,
) -> Result<()> {
    let mut pending = vec![directory.to_path_buf()];
    while let Some(current) = pending.pop() {
        let mut entries = tokio::fs::read_dir(&current).await?;
        while let Some(entry) = entries.next_entry().await? {
            let file_type = entry.file_type().await?;
            let path = entry.path();
            if file_type.is_symlink() {
                continue;
            }
            if file_type.is_dir() {
                pending.push(path);
                continue;
            }
            if !file_type.is_file()
                || path.extension().and_then(|value| value.to_str()) != Some("md")
            {
                continue;
            }
            if notes.len() >= MAX_MEMORY_INTERCHANGE_RECORDS {
                bail!(
                    "Obsidian import exceeds the maximum of {MAX_MEMORY_INTERCHANGE_RECORDS} notes"
                );
            }
            let metadata = entry.metadata().await?;
            let size = usize::try_from(metadata.len()).unwrap_or(usize::MAX);
            *total_bytes = total_bytes.saturating_add(size);
            if *total_bytes > MAX_MEMORY_INTERCHANGE_BYTES {
                bail!("Obsidian import directory exceeds the configured byte limit");
            }
            let markdown = tokio::fs::read_to_string(&path).await?;
            let filename = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            notes.push(ObsidianMemoryNote { filename, markdown });
        }
    }
    notes.sort_by(|left, right| left.filename.cmp(&right.filename));
    Ok(())
}

async fn write_new_file(path: &Path, content: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent().filter(|value| !value.as_os_str().is_empty()) {
        tokio::fs::create_dir_all(parent).await?;
    }
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .await
        .with_context(|| format!("refusing to overwrite or create '{}'", path.display()))?;
    file.write_all(content).await?;
    file.flush().await?;
    Ok(())
}

fn print_import_plan(plan: &astra_core::MemoryImportPlan) {
    println!("Import source: {}", plan.source_key);
    println!("Target namespace: {:?}", plan.namespace);
    println!("Records to create: {}", plan.create_count());
    println!("Already present: {}", plan.already_present_count());
    println!("Conflicts: {}", plan.conflict_count());
    println!(
        "Relationships to apply: {}, skipped: {}",
        plan.relationships.len(),
        plan.skipped_relationships
    );
    for item in &plan.items {
        if let Some(reason) = &item.conflict_reason {
            println!(
                "  CONFLICT source_id={} target_id={} reason={}",
                item.source_id, item.target_id, reason
            );
        }
    }
}

async fn open_store(database_path: &Path) -> Result<Arc<SqliteSessionStore>> {
    let store = SqliteSessionStore::open(SqliteStoreOptions::new(database_path))
        .await
        .with_context(|| {
            format!(
                "failed to open Astra SQLite database '{}'",
                database_path.display()
            )
        })?;
    Ok(Arc::new(store))
}

fn recovery_coordinator(store: Arc<SqliteSessionStore>) -> ConversationRecoveryCoordinator {
    let conversation_store: Arc<dyn ConversationTurnStore> = store.clone();
    let execution_ledger: Arc<dyn ToolExecutionLedger> = store;
    ConversationRecoveryCoordinator::new(conversation_store, execution_ledger)
}

fn unix_now_ms() -> Result<i64> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system clock is before Unix epoch")?;
    i64::try_from(elapsed.as_millis()).context("system timestamp exceeds signed 64-bit range")
}

fn load_config(path: Option<&Path>) -> Result<AstraConfig> {
    match path {
        Some(path) => AstraConfig::load(path),
        None => {
            let config = AstraConfig::default();
            config.validate()?;
            Ok(config)
        }
    }
}

fn init_logging(filter: &str) {
    let filter = EnvFilter::try_new(filter).unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();
}

#[cfg(all(test, unix))]
mod tests {
    use super::{open_export_directory, write_new_file_in_dir};
    use anyhow::Result;
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };

    fn test_root(label: &str) -> std::path::PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock should be after Unix epoch")
            .as_nanos();
        std::env::temp_dir().join(format!("astra-cli-{label}-{}-{nonce}", std::process::id()))
    }

    #[test]
    fn obsidian_export_rejects_a_symlinked_destination() -> Result<()> {
        use std::os::unix::fs::symlink;

        let root = test_root("symlink-root");
        fs::create_dir_all(&root)?;
        let target = root.join("target");
        let output = root.join("export");
        fs::create_dir(&target)?;
        symlink(&target, &output)?;

        let result = open_export_directory(&output);
        assert!(result.is_err(), "a symlinked export root must be rejected");
        assert!(fs::read_dir(&target)?.next().is_none());

        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn obsidian_export_writes_to_the_pinned_directory_after_path_replacement() -> Result<()> {
        use std::os::unix::fs::symlink;

        let root = test_root("pinned-root");
        fs::create_dir_all(&root)?;
        let output = root.join("export");
        let pinned = root.join("pinned");
        let redirected = root.join("redirected");
        fs::create_dir(&redirected)?;

        let directory = open_export_directory(&output)?;
        fs::rename(&output, &pinned)?;
        symlink(&redirected, &output)?;

        write_new_file_in_dir(
            &directory,
            std::path::Path::new("private-memory.md"),
            b"private memory",
        )?;

        assert_eq!(
            fs::read(pinned.join("private-memory.md"))?,
            b"private memory"
        );
        assert!(
            !redirected.join("private-memory.md").exists(),
            "replacing the path must not redirect the export"
        );

        fs::remove_dir_all(root)?;
        Ok(())
    }
}

#[cfg(test)]
mod database_operation_tests {
    use super::*;
    use tempfile::TempDir;

    struct FirstRunFixture {
        _directory: TempDir,
        config: AstraConfig,
        token_env: String,
        provider_key_env: String,
    }

    fn first_run_fixture(model_id: &str, model_provider: &str, bind_addr: &str) -> FirstRunFixture {
        let directory = tempfile::tempdir().unwrap();
        let sequence = directory.path().file_name().unwrap().to_string_lossy();
        let safe_sequence = sequence
            .chars()
            .filter(|character| character.is_ascii_alphanumeric())
            .collect::<String>();
        let prefix = format!("ASTRA_TEST_{safe_sequence}");
        let token_env = format!("{prefix}_API_TOKEN");
        let provider_key_env = format!("{prefix}_PROVIDER_KEY");

        let agent_path = directory.path().join("agent.toml");
        std::fs::write(
            &agent_path,
            format!(
                "id = 'assistant'\nname = 'Assistant'\nsystem_prompt = 'Test prompt'\n[model]\nprovider = '{model_provider}'\nmodel = '{model_id}'\n"
            ),
        )
        .unwrap();

        let provider_path = directory.path().join("provider.toml");
        std::fs::write(
            &provider_path,
            format!(
                "provider_id = 'openai-compatible'\nbase_url = 'https://api.example.com/v1'\napi_key_env = '{provider_key_env}'\nrequest_timeout_seconds = 30\n"
            ),
        )
        .unwrap();

        let database_path = directory.path().join("astra.sqlite");
        let config_raw = format!(
            "[api]\nbind_addr = '{bind_addr}'\n[conversation]\nenabled = true\ndatabase_path = '{}'\nagent_profile_path = '{}'\nprovider_config_path = '{}'\napi_token_env = '{token_env}'\n",
            database_path.display(),
            agent_path.display(),
            provider_path.display()
        );
        let config = toml::from_str(&config_raw).unwrap();

        FirstRunFixture {
            _directory: directory,
            config,
            token_env,
            provider_key_env,
        }
    }

    fn validate_with_secrets(
        fixture: &FirstRunFixture,
        api_token: Option<&str>,
        provider_key: Option<&str>,
    ) -> Result<()> {
        validate_first_run_config_with(&fixture.config, |name| match name {
            value if value == fixture.token_env => api_token.map(str::to_owned),
            value if value == fixture.provider_key_env => provider_key.map(str::to_owned),
            _ => None,
        })
    }

    #[test]
    fn placeholder_model_ids_are_rejected() {
        for value in [
            "",
            "YOUR_MODEL_ID",
            "your-model-name",
            "placeholder-model",
            "replace_me",
            "<model-id>",
        ] {
            assert!(
                is_placeholder_model_id(value),
                "expected placeholder: {value}"
            );
        }
        assert!(!is_placeholder_model_id("gpt-4.1-mini"));
        assert!(!is_placeholder_model_id("deepseek-chat"));
    }

    #[test]
    fn first_run_config_accepts_matching_profiles_and_present_secrets() {
        let fixture = first_run_fixture("deepseek-chat", "openai-compatible", "127.0.0.1:8787");
        validate_with_secrets(
            &fixture,
            Some("test-api-token-value-that-is-at-least-32-bytes"),
            Some("test-provider-key"),
        )
        .unwrap();
    }

    #[test]
    fn first_run_config_rejects_placeholder_model_and_provider_mismatch() {
        let placeholder = first_run_fixture("YOUR_MODEL_ID", "openai-compatible", "127.0.0.1:8787");
        assert!(validate_with_secrets(
            &placeholder,
            Some("test-api-token-value-that-is-at-least-32-bytes"),
            Some("test-provider-key"),
        )
        .is_err());

        let mismatch = first_run_fixture("deepseek-chat", "another-provider", "127.0.0.1:8787");
        assert!(validate_with_secrets(
            &mismatch,
            Some("test-api-token-value-that-is-at-least-32-bytes"),
            Some("test-provider-key"),
        )
        .is_err());
    }

    #[test]
    fn first_run_config_rejects_missing_secrets_and_non_loopback_bind() {
        let missing_secrets =
            first_run_fixture("deepseek-chat", "openai-compatible", "127.0.0.1:8787");
        assert!(validate_with_secrets(&missing_secrets, None, None).is_err());

        let non_loopback = first_run_fixture("deepseek-chat", "openai-compatible", "0.0.0.0:8787");
        assert!(validate_with_secrets(
            &non_loopback,
            Some("test-api-token-value-that-is-at-least-32-bytes"),
            Some("test-provider-key"),
        )
        .is_err());
    }

    #[test]
    fn first_run_config_rejects_short_api_token() {
        let fixture = first_run_fixture("deepseek-chat", "openai-compatible", "127.0.0.1:8787");
        assert!(
            validate_with_secrets(&fixture, Some("too-short"), Some("test-provider-key")).is_err()
        );
    }

    #[test]
    fn first_run_binding_requires_a_loopback_address() {
        assert!("127.0.0.1:8787"
            .parse::<SocketAddr>()
            .unwrap()
            .ip()
            .is_loopback());
        assert!("[::1]:8787"
            .parse::<SocketAddr>()
            .unwrap()
            .ip()
            .is_loopback());
        assert!(!"0.0.0.0:8787"
            .parse::<SocketAddr>()
            .unwrap()
            .ip()
            .is_loopback());
    }
}
