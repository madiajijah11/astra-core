use astra_core::AstraConfig;
use clap::{Parser, Subcommand};
use std::path::PathBuf;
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
}

fn main() -> anyhow::Result<()> {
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
    }

    Ok(())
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
