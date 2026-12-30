use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "crucible", about = "CoW-Forked JIT Service Engine on Virtax")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the Crucible control plane and shadow-mirroring proxy
    Serve {
        #[arg(long, default_value = "127.0.0.1:8080")]
        listen: String,
    },
    /// Show current promotion state and metrics
    Status,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let cli = Cli::parse();

    match cli.command {
        Commands::Serve { listen } => {
            tracing::info!(%listen, "starting crucible control plane");
        }
        Commands::Status => {
            println!("phase: Idle");
        }
    }
    Ok(())
}
