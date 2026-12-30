use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Result, bail};
use clap::{Parser, Subcommand};
use crucible_oracle::{DiffOracle, OracleConfig};
use crucible_proxy::{CrucibleProxy, ProxyConfig, RouteMode, RoutingState};
use crucible_virtax::{MachineSpec, MockVirtaxBackend, VirtaxBackend};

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
        /// Backend implementation: `mock` or `virtax` (defaults to `CRUCIBLE_BACKEND` or `mock`)
        #[arg(long)]
        backend: Option<String>,
        /// Path to the service binary to boot as the incumbent VM
        #[arg(long)]
        binary: Option<PathBuf>,
        /// Health check path exposed by the service
        #[arg(long, default_value = "/health")]
        health_path: String,
    },
    /// Show current promotion state and metrics
    Status,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let cli = Cli::parse();

    match cli.command {
        Commands::Serve {
            listen,
            backend,
            binary,
            health_path,
        } => {
            let selected = backend
                .or_else(|| std::env::var("CRUCIBLE_BACKEND").ok())
                .unwrap_or_else(|| "mock".to_string());
            match selected.to_lowercase().as_str() {
                "mock" => {
                    let backend = Arc::new(MockVirtaxBackend::new_temp()?);
                    serve_with_backend(backend, &listen, binary, &health_path).await?;
                }
                "virtax" | "real" => {
                    #[cfg(feature = "real-virtax")]
                    {
                        let cfg = crucible_virtax::RealVirtaxConfig::default();
                        let backend =
                            Arc::new(crucible_virtax::RealVirtaxBackend::from_env(cfg).await?);
                        let res =
                            serve_with_backend(Arc::clone(&backend), &listen, binary, &health_path)
                                .await;
                        let _ = backend.cleanup().await;
                        res?;
                    }
                    #[cfg(not(feature = "real-virtax"))]
                    {
                        let _ = (listen, binary, health_path);
                        bail!(
                            "CRUCIBLE_BACKEND=virtax requires compiling with `--features real-virtax`"
                        );
                    }
                }
                other => bail!("unknown backend '{other}' (expected 'mock' or 'virtax')"),
            }
        }
        Commands::Status => {
            println!("phase: Idle");
        }
    }
    Ok(())
}

async fn serve_with_backend<B: VirtaxBackend>(
    backend: Arc<B>,
    listen: &str,
    binary: Option<PathBuf>,
    health_path: &str,
) -> Result<()> {
    let Some(bin) = binary else {
        tracing::info!(%listen, "starting crucible control plane (no --binary provided)");
        return Ok(());
    };

    let spec = MachineSpec::new("incumbent", bin).with_health_path(health_path);
    let incumbent = backend.create_machine(spec).await?;
    let proxy = CrucibleProxy::new(
        RoutingState {
            incumbent_url: incumbent.endpoint.clone(),
            mode: RouteMode::IncumbentOnly,
        },
        DiffOracle::new(OracleConfig::default()),
        ProxyConfig::default(),
    )?;

    let listener = tokio::net::TcpListener::bind(listen).await?;
    tracing::info!(
        %listen,
        vm_id = %incumbent.id,
        endpoint = %incumbent.endpoint,
        "crucible proxy serving live traffic"
    );
    axum::serve(listener, proxy.router())
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
