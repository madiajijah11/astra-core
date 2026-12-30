use anyhow::{bail, Context};
use astra_core::{
    AstraConfig, ConversationRecoveryCoordinator, ConversationTurnStore, PendingTurnQuery,
    ToolCallId, ToolExecutionLedger, ToolExecutionResolution, TurnId,
};
use astra_storage_sqlite::{SqliteSessionStore, SqliteStoreOptions};
use clap::{Parser, Subcommand, ValueEnum};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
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

#[derive(Clone, Copy, Debug, ValueEnum)]
enum RecoveryResolutionArg {
    ConfirmedCompleted,
    ConfirmedFailed,
    ConfirmedNotExecuted,
}

impl From<RecoveryResolutionArg> for ToolExecutionResolution {
    fn from(value: RecoveryResolutionArg) -> Self {
        match value {
            RecoveryResolutionArg::ConfirmedCompleted => Self::ConfirmedCompleted,
            RecoveryResolutionArg::ConfirmedFailed => Self::ConfirmedFailed,
            RecoveryResolutionArg::ConfirmedNotExecuted => Self::ConfirmedNotExecuted,
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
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
            let runtime_name = &loaded.runtime.name;
            let bind_addr = &loaded.api.bind_addr;
            println!("Configuration OK: {runtime_name}");
            println!("API bind address: {bind_addr}");
        }
        Commands::Recovery { command } => {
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
        }
    }

    Ok(())
}

async fn open_store(database_path: &std::path::Path) -> anyhow::Result<Arc<SqliteSessionStore>> {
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

fn unix_now_ms() -> anyhow::Result<i64> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system clock is before Unix epoch")?;
    i64::try_from(elapsed.as_millis()).context("system timestamp exceeds signed 64-bit range")
}

fn load_config(path: Option<&std::path::Path>) -> anyhow::Result<AstraConfig> {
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
