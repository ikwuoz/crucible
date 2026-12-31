use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use crucible_oracle::{DiffOracle, OracleConfig};
use crucible_proxy::{CrucibleProxy, ProxyConfig, RouteMode, RoutingState};
use crucible_virtax::{MachineSpec, MockVirtaxBackend, VirtaxBackend};
use crucibled::agent::{AgentLoopConfig, AgentMode, run_agent_loop};
use crucibled::api::{ControlApiConfig, ProposeRequest, control_router_with_config};
use crucibled::dashboard::Dashboard;
use crucibled::{ControlPlane, PromotionPolicy, StatusSnapshot};

#[derive(Parser)]
#[command(name = "crucible", about = "CoW-Forked JIT Service Engine on Virtax")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the Crucible L7 shadow-mirroring proxy and HTTP control plane API
    Serve {
        /// L7 proxy listen address for live client traffic
        #[arg(long, default_value = "127.0.0.1:8080")]
        listen: String,
        /// Control plane HTTP API listen address (GET /status, POST /propose, GET /events)
        #[arg(long, default_value = "127.0.0.1:9090")]
        control_listen: String,
        /// Backend implementation: `mock` or `virtax` (defaults to `CRUCIBLE_BACKEND` or `mock`)
        #[arg(long)]
        backend: Option<String>,
        /// Path to the service binary to boot as the incumbent VM
        #[arg(long)]
        binary: PathBuf,
        /// Health check path exposed by the service
        #[arg(long, default_value = "/health")]
        health_path: String,
        /// Invariant probe path exposed by the service
        #[arg(long, default_value = "/__invariant")]
        invariant_path: String,
        /// Number of passing shadow requests required before Canary ramp
        #[arg(long, default_value_t = 20)]
        shadow_threshold: u64,
        /// Bearer token required on mutating control API endpoints (or `CRUCIBLE_CONTROL_TOKEN`)
        #[arg(long)]
        control_token: Option<String>,
        /// Allowlisted directory for custom candidate binaries proposed over HTTP
        #[arg(long)]
        allowed_binary_dir: Option<PathBuf>,
        /// Extra environment variables for the incumbent VM (`KEY=VALUE`, repeatable)
        #[arg(long = "env", value_parser = parse_key_val)]
        env_vars: Vec<(String, String)>,
    },
    /// Query live promotion phase, timings, and metrics from a running `crucible serve` daemon
    Status {
        #[arg(long, default_value = "http://127.0.0.1:9090")]
        control_url: String,
        /// Bearer token for authenticated control APIs (or `CRUCIBLE_CONTROL_TOKEN`)
        #[arg(long)]
        control_token: Option<String>,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        no_color: bool,
    },
    /// Propose a new candidate rewrite against a running `crucible serve` control plane
    Propose {
        #[arg(long, default_value = "http://127.0.0.1:9090")]
        control_url: String,
        #[arg(long)]
        name: String,
        #[arg(long)]
        binary: Option<PathBuf>,
        #[arg(long = "env", value_parser = parse_key_val)]
        env_vars: Vec<(String, String)>,
        /// Bearer token for authenticated control APIs (or `CRUCIBLE_CONTROL_TOKEN`)
        #[arg(long)]
        control_token: Option<String>,
        /// Wait for the promotion cycle to finish before returning
        #[arg(long)]
        wait: bool,
        /// Shadow evaluation timeout in seconds
        #[arg(long, default_value_t = 60)]
        shadow_timeout_secs: u64,
        /// Canary settle window in milliseconds per step
        #[arg(long, default_value_t = 500)]
        canary_settle_ms: u64,
    },
    /// Run the self-healing agent demo loop with live background traffic and terminal dashboard
    AgentLoop {
        /// Backend implementation: `mock` or `virtax` (defaults to `CRUCIBLE_BACKEND` or `mock`)
        #[arg(long)]
        backend: Option<String>,
        /// Path to the `demo-service` binary
        #[arg(long)]
        binary: PathBuf,
        /// L7 proxy listen address (`127.0.0.1:0` picks a free port)
        #[arg(long, default_value = "127.0.0.1:0")]
        listen: String,
        /// Control API listen address (`127.0.0.1:0` picks a free port)
        #[arg(long, default_value = "127.0.0.1:0")]
        control_listen: String,
        /// Baseline `/report` delay in milliseconds
        #[arg(long, default_value_t = 80)]
        report_delay_ms: u64,
        /// Number of passing shadow requests required before Canary ramp
        #[arg(long, default_value_t = 20)]
        shadow_threshold: u64,
        /// Canary settle window in milliseconds per step (10% -> 50% -> 100%)
        #[arg(long, default_value_t = 250)]
        canary_settle_ms: u64,
        /// Maximum candidate attempts before stopping
        #[arg(long, default_value_t = 3)]
        max_attempts: usize,
        /// Optional external agent executable (receives JSON on stdin, emits AgentProposal JSON)
        #[arg(long)]
        agent_program: Option<String>,
        /// Arguments passed to `--agent-program` (repeatable)
        #[arg(long = "agent-arg", allow_hyphen_values = true)]
        agent_args: Vec<String>,
        /// Timeout in seconds for each `--agent-program` invocation (covers LLM + cargo build)
        #[arg(long, default_value_t = 180)]
        agent_timeout_secs: u64,
        /// Disable ANSI colors in dashboard output
        #[arg(long)]
        no_color: bool,
    },
}

fn parse_key_val(s: &str) -> Result<(String, String), String> {
    let Some((k, v)) = s.split_once('=') else {
        return Err(format!("expected KEY=VALUE, got '{s}'"));
    };
    if k.is_empty() {
        return Err("environment variable key cannot be empty".to_string());
    }
    Ok((k.to_string(), v.to_string()))
}

fn resolve_backend_name(cli_backend: Option<String>) -> String {
    cli_backend
        .or_else(|| std::env::var("CRUCIBLE_BACKEND").ok())
        .unwrap_or_else(|| "mock".to_string())
        .to_lowercase()
}

fn resolve_control_token(cli_token: Option<String>) -> Option<String> {
    cli_token
        .or_else(|| std::env::var("CRUCIBLE_CONTROL_TOKEN").ok())
        .filter(|t| !t.is_empty())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = term {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let default_filter = match &cli.command {
        Commands::Serve { .. } => "info",
        _ => "warn",
    };
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_filter)),
        )
        .init();

    match cli.command {
        Commands::Serve {
            listen,
            control_listen,
            backend,
            binary,
            health_path,
            invariant_path,
            shadow_threshold,
            control_token,
            allowed_binary_dir,
            env_vars,
        } => {
            let selected = resolve_backend_name(backend);
            let auth_token = resolve_control_token(control_token);
            match selected.as_str() {
                "mock" => {
                    let backend = Arc::new(MockVirtaxBackend::new_temp()?);
                    serve_with_backend(
                        backend,
                        &listen,
                        &control_listen,
                        binary,
                        &health_path,
                        &invariant_path,
                        shadow_threshold,
                        auth_token,
                        allowed_binary_dir,
                        env_vars,
                    )
                    .await?;
                }
                "virtax" | "real" => {
                    #[cfg(feature = "real-virtax")]
                    {
                        let cfg = crucible_virtax::RealVirtaxConfig::default();
                        let backend =
                            Arc::new(crucible_virtax::RealVirtaxBackend::from_env(cfg).await?);
                        let res = serve_with_backend(
                            Arc::clone(&backend),
                            &listen,
                            &control_listen,
                            binary,
                            &health_path,
                            &invariant_path,
                            shadow_threshold,
                            auth_token,
                            allowed_binary_dir,
                            env_vars,
                        )
                        .await;
                        let _ = backend.cleanup().await;
                        res?;
                    }
                    #[cfg(not(feature = "real-virtax"))]
                    {
                        let _ = (
                            listen,
                            control_listen,
                            binary,
                            health_path,
                            invariant_path,
                            shadow_threshold,
                            auth_token,
                            allowed_binary_dir,
                            env_vars,
                        );
                        bail!(
                            "CRUCIBLE_BACKEND=virtax requires compiling with `--features real-virtax`"
                        );
                    }
                }
                other => bail!("unknown backend '{other}' (expected 'mock' or 'virtax')"),
            }
        }
        Commands::Status {
            control_url,
            control_token,
            json,
            no_color,
        } => {
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .redirect(reqwest::redirect::Policy::none())
                .build()?;
            let url = format!("{}/status", control_url.trim_end_matches('/'));
            let mut builder = client.get(&url);
            if let Some(token) = resolve_control_token(control_token) {
                builder = builder.bearer_auth(token);
            }
            let resp = builder
                .send()
                .await
                .with_context(|| format!("failed to reach crucible control API at {url}"))?;
            if !resp.status().is_success() {
                bail!("control API returned {}", resp.status());
            }
            let status: StatusSnapshot = resp.json().await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&status)?);
            } else {
                Dashboard::auto(no_color).render_status_snapshot(&status);
            }
        }
        Commands::Propose {
            control_url,
            name,
            binary,
            env_vars,
            control_token,
            wait,
            shadow_timeout_secs,
            canary_settle_ms,
        } => {
            let env: BTreeMap<String, String> = env_vars.into_iter().collect();
            let req = ProposeRequest {
                candidate_name: name,
                binary,
                args: None,
                env,
                auto_promote: true,
                wait,
                shadow_timeout_secs: Some(shadow_timeout_secs),
                canary_settle_ms: Some(canary_settle_ms),
            };
            let timeout = if wait {
                Duration::from_secs(shadow_timeout_secs.saturating_add(60))
            } else {
                Duration::from_secs(15)
            };
            let client = reqwest::Client::builder()
                .timeout(timeout)
                .redirect(reqwest::redirect::Policy::none())
                .build()?;
            let url = format!("{}/propose", control_url.trim_end_matches('/'));
            let mut builder = client.post(&url).json(&req);
            if let Some(token) = resolve_control_token(control_token) {
                builder = builder.bearer_auth(token);
            }
            let resp = builder
                .send()
                .await
                .with_context(|| format!("failed to POST {url}"))?;
            let status = resp.status();
            let body: serde_json::Value = resp.json().await?;
            println!("{}", serde_json::to_string_pretty(&body)?);
            if !status.is_success() {
                bail!("propose failed with HTTP {status}");
            }
        }
        Commands::AgentLoop {
            backend,
            binary,
            listen,
            control_listen,
            report_delay_ms,
            shadow_threshold,
            canary_settle_ms,
            max_attempts,
            agent_program,
            agent_args,
            agent_timeout_secs,
            no_color,
        } => {
            let selected = resolve_backend_name(backend);
            let agent_mode = match agent_program {
                Some(program) => AgentMode::ExternalCommand {
                    program,
                    args: agent_args,
                    timeout: Duration::from_secs(agent_timeout_secs),
                },
                None => AgentMode::ScriptedDemo,
            };
            let mut loop_cfg = AgentLoopConfig {
                backend_name: selected.clone(),
                binary,
                proxy_listen: listen,
                control_listen,
                report_delay_ms,
                shadow_threshold,
                canary_steps: vec![10, 50, 100],
                canary_settle_ms,
                shadow_timeout_secs: 45,
                max_attempts,
                traffic_interval_ms: 40,
                agent_mode,
                no_color,
            };

            let report = match selected.as_str() {
                "mock" => {
                    loop_cfg.backend_name = "MockVirtaxBackend (local)".to_string();
                    let backend = Arc::new(MockVirtaxBackend::new_temp()?);
                    run_agent_loop(backend, loop_cfg).await?
                }
                "virtax" | "real" => {
                    #[cfg(feature = "real-virtax")]
                    {
                        loop_cfg.backend_name =
                            "RealVirtaxBackend (KVM microVMs + CoW Points + eBPF Networks)"
                                .to_string();
                        let cfg = crucible_virtax::RealVirtaxConfig::default();
                        let backend =
                            Arc::new(crucible_virtax::RealVirtaxBackend::from_env(cfg).await?);
                        let res = tokio::select! {
                            r = run_agent_loop(Arc::clone(&backend), loop_cfg) => r,
                            _ = shutdown_signal() => {
                                Err(anyhow::anyhow!("interrupted by shutdown signal"))
                            }
                        };
                        let _ = backend.cleanup().await;
                        res?
                    }
                    #[cfg(not(feature = "real-virtax"))]
                    {
                        let _ = loop_cfg;
                        bail!(
                            "CRUCIBLE_BACKEND=virtax requires compiling with `--features real-virtax`"
                        );
                    }
                }
                other => bail!("unknown backend '{other}' (expected 'mock' or 'virtax')"),
            };

            if !report.promoted {
                bail!(
                    "agent loop finished {} attempt(s) without promoting a candidate",
                    report.attempts
                );
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn serve_with_backend<B: VirtaxBackend + 'static>(
    backend: Arc<B>,
    listen: &str,
    control_listen: &str,
    binary: PathBuf,
    health_path: &str,
    invariant_path: &str,
    shadow_threshold: u64,
    auth_token: Option<String>,
    allowed_binary_dir: Option<PathBuf>,
    env_vars: Vec<(String, String)>,
) -> Result<()> {
    // Register shutdown signal handler BEFORE `create_machine` so SIGINT/SIGTERM during initial
    // VM boot returns cleanly and runs `backend.cleanup().await` instead of leaking cluster VMs.
    let (tx, rx) = tokio::sync::watch::channel(false);
    let signal_tx = tx.clone();
    tokio::spawn(async move {
        shutdown_signal().await;
        tracing::info!("shutdown signal received; cancelling active operations and draining servers");
        let _ = signal_tx.send(true);
    });

    let mut spec = MachineSpec::new("incumbent", binary).with_health_path(health_path);
    for (k, v) in env_vars {
        spec = spec.with_env(k, v);
    }
    let mut startup_rx = rx.clone();
    let incumbent = tokio::select! {
        res = backend.create_machine(spec) => res?,
        _ = startup_rx.wait_for(|v| *v) => {
            bail!("interrupted by shutdown signal during incumbent startup");
        }
    };

    let oracle_cfg = OracleConfig::default();
    let proxy = CrucibleProxy::new(
        RoutingState {
            incumbent_url: incumbent.endpoint.clone(),
            mode: RouteMode::IncumbentOnly,
        },
        DiffOracle::new(oracle_cfg.clone()),
        ProxyConfig {
            candidate_timeout: Duration::from_secs(5),
            ..Default::default()
        },
    )?;

    let policy = PromotionPolicy {
        shadow_pass_threshold: shadow_threshold,
        canary_steps: vec![10, 50, 100],
        invariant_path: invariant_path.to_string(),
    };
    let control = Arc::new(ControlPlane::new(
        backend,
        proxy.clone(),
        incumbent.clone(),
        oracle_cfg,
        policy,
    )?);

    // Cancel any active promotion (e.g. `POST /propose` with `wait: true`) immediately on shutdown
    // so in-flight HTTP handlers unblock and graceful server shutdown cannot deadlock.
    let mut cancel_rx = rx.clone();
    let shutdown_control = Arc::clone(&control);
    tokio::spawn(async move {
        if cancel_rx.wait_for(|v| *v).await.is_ok() {
            let _ = shutdown_control.rollback_active().await;
        }
    });

    let proxy_listener = tokio::net::TcpListener::bind(listen).await?;
    let control_listener = tokio::net::TcpListener::bind(control_listen).await?;
    let proxy_addr = proxy_listener.local_addr()?;
    let control_addr = control_listener.local_addr()?;

    tracing::info!(
        %proxy_addr,
        %control_addr,
        vm_id = %incumbent.id,
        endpoint = %incumbent.endpoint,
        auth_enabled = auth_token.is_some(),
        "crucible proxy + control API serving"
    );

    let mut wait_shutdown_rx = rx.clone();
    let mut proxy_rx = rx.clone();
    let proxy_fut = axum::serve(proxy_listener, proxy.router()).with_graceful_shutdown(async move {
        let _ = proxy_rx.wait_for(|v| *v).await;
    });

    let mut ctrl_rx = rx.clone();
    let ctrl_router = control_router_with_config(
        Arc::clone(&control),
        ControlApiConfig {
            auth_token,
            allowed_binary_dir,
            shutdown: Some(rx),
        },
    );
    let ctrl_fut = axum::serve(control_listener, ctrl_router).with_graceful_shutdown(async move {
        let _ = ctrl_rx.wait_for(|v| *v).await;
    });

    let mut serve_task = tokio::spawn(async move {
        let (proxy_res, ctrl_res) = tokio::join!(proxy_fut, ctrl_fut);
        proxy_res?;
        ctrl_res?;
        Ok::<(), anyhow::Error>(())
    });

    // Run servers indefinitely until shutdown signal; bound ONLY the post-shutdown drain window
    // so stalled client connections can never prevent VM cleanup.
    tokio::select! {
        res = &mut serve_task => {
            control
                .drain_active_promotion(Duration::from_secs(10))
                .await;
            res??;
        }
        _ = wait_shutdown_rx.wait_for(|v| *v) => {
            match tokio::time::timeout(Duration::from_secs(10), &mut serve_task).await {
                Ok(res) => {
                    control
                        .drain_active_promotion(Duration::from_secs(10))
                        .await;
                    res??;
                }
                Err(_) => {
                    serve_task.abort();
                    tracing::warn!("timed out draining HTTP connections during shutdown; proceeding to VM cleanup");
                    control
                        .drain_active_promotion(Duration::from_secs(10))
                        .await;
                }
            }
        }
    }
    Ok(())
}
