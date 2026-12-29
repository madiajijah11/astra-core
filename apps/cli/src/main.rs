use astra_core::AstraConfig;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(name = "astra", version, about = "Astra Core command-line interface")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Display runtime and build status.
    Status,
    /// Validate a TOML configuration file.
    CheckConfig {
        #[arg(default_value = "config/astra.example.toml")]
        path: String,
    },
}

fn main() -> anyhow::Result<()> {
    let cfg = AstraConfig::default();
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_new(&cfg.observability.log_filter)
                .unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    match Cli::parse().command {
        Commands::Status => {
            println!("Astra Core {}", env!("CARGO_PKG_VERSION"));
            println!("Runtime: {}", cfg.runtime.name);
            println!("Environment: {}", cfg.runtime.environment);
            println!("Status: initialized");
        }
        Commands::CheckConfig { path } => {
            let parsed = AstraConfig::load(&path)?;
            println!("Configuration OK: {}", parsed.runtime.name);
        }
    }

    Ok(())
}
