use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use crucible_oracle::{DiffOracle, FailureTrace, OracleConfig};
use crucible_proxy::{CrucibleProxy, ProxyConfig, RouteMode, RoutingState};
use crucible_virtax::{ExecSpec, MachineSpec, VirtaxBackend};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::sync::watch;

use crate::api::{ControlApiConfig, control_router_with_config};
use crate::dashboard::Dashboard;
use crate::{ControlPlane, PromotionOutcome, PromotionPolicy, StatusSnapshot};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentProposal {
    pub candidate_name: String,
    #[serde(default)]
    pub binary: Option<PathBuf>,
    #[serde(default)]
    pub args: Option<Vec<String>>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub summary: String,
}

#[derive(Debug, Clone)]
pub enum AgentMode {
    /// Built-in deterministic demo agent: Attempt 1 proposes the buggy fast variant, inspects
    /// the returned `FailureTrace`, and Attempt 2 proposes the fixed optimized variant.
    ScriptedDemo,
    /// Invokes an external program with `{ "attempt", "previous_failure" }` on stdin and parses
    /// an `AgentProposal` JSON object from stdout.
    ExternalCommand {
        program: String,
        args: Vec<String>,
        timeout: Duration,
    },
}

#[derive(Debug, Clone)]
pub struct AgentLoopConfig {
    pub backend_name: String,
    pub binary: PathBuf,
    pub proxy_listen: String,
    pub control_listen: String,
    pub report_delay_ms: u64,
    pub shadow_threshold: u64,
    pub canary_steps: Vec<u8>,
    pub canary_settle_ms: u64,
    pub shadow_timeout_secs: u64,
    pub max_attempts: usize,
    pub traffic_interval_ms: u64,
    pub agent_mode: AgentMode,
    pub no_color: bool,
}

#[derive(Debug, Clone)]
pub struct AgentLoopReport {
    pub attempts: usize,
    pub promoted: bool,
    pub live_requests: u64,
    pub live_errors: u64,
    pub final_status: StatusSnapshot,
}

#[derive(Serialize)]
struct ExternalAgentInput<'a> {
    attempt: usize,
    previous_failure: Option<&'a FailureTrace>,
}

async fn next_proposal(
    mode: &AgentMode,
    attempt: usize,
    previous_failure: Option<&FailureTrace>,
) -> Result<AgentProposal> {
    match mode {
        AgentMode::ScriptedDemo => {
            if attempt == 1 {
                let mut env = BTreeMap::new();
                env.insert("DEMO_VARIANT".to_string(), "buggy".to_string());
                env.insert("DEMO_REPORT_DELAY_MS".to_string(), "0".to_string());
                Ok(AgentProposal {
                    candidate_name: "cand-v1-buggy".to_string(),
                    binary: None,
                    args: None,
                    env,
                    summary: "Attempt 1: optimized /report (0ms) with subtle off-by-1 debit regression in /transfer".to_string(),
                })
            } else {
                let diagnosis = match previous_failure {
                    Some(trace) => format!(
                        "Diagnosed {:?} on {} {} ({}); fixing debit leak while preserving fast /report",
                        trace.kind, trace.method, trace.path, trace.reason
                    ),
                    None => "Proposing fixed + optimized variant".to_string(),
                };
                let mut env = BTreeMap::new();
                env.insert("DEMO_VARIANT".to_string(), "optimized".to_string());
                env.insert("DEMO_REPORT_DELAY_MS".to_string(), "0".to_string());
                Ok(AgentProposal {
                    candidate_name: format!("cand-v{attempt}-optimized"),
                    binary: None,
                    args: None,
                    env,
                    summary: diagnosis,
                })
            }
        }
        AgentMode::ExternalCommand {
            program,
            args,
            timeout,
        } => {
            let input_json = serde_json::to_vec(&ExternalAgentInput {
                attempt,
                previous_failure,
            })?;
            let mut child = Command::new(program)
                .args(args)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .with_context(|| format!("failed to spawn external agent '{program}'"))?;

            if let Some(mut stdin) = child.stdin.take() {
                stdin.write_all(&input_json).await?;
                drop(stdin);
            }

            let timeout_secs = timeout.as_secs();
            let output = tokio::time::timeout(*timeout, child.wait_with_output())
                .await
                .with_context(|| format!("external agent timed out after {timeout_secs}s"))??;

            if !output.status.success() {
                let stderr = String::from_utf8_lossy(&output.stderr);
                bail!(
                    "external agent exited with {}: {}",
                    output.status,
                    stderr.trim()
                );
            }

            let proposal: AgentProposal = serde_json::from_slice(&output.stdout).with_context(
                || {
                    format!(
                        "failed to parse AgentProposal JSON from external agent stdout: {}",
                        String::from_utf8_lossy(&output.stdout)
                    )
                },
            )?;
            Ok(proposal)
        }
    }
}

pub async fn run_agent_loop<B: VirtaxBackend + 'static>(
    backend: Arc<B>,
    cfg: AgentLoopConfig,
) -> Result<AgentLoopReport> {
    let dashboard = Dashboard::auto(cfg.no_color);

    // 1. Boot incumbent VM running baseline demo-service.
    let incumbent_spec = MachineSpec::new("incumbent", &cfg.binary)
        .with_env("DEMO_VARIANT", "baseline")
        .with_env("DEMO_REPORT_DELAY_MS", cfg.report_delay_ms.to_string());
    let incumbent = backend
        .create_machine(incumbent_spec)
        .await
        .context("failed to boot incumbent VM")?;

    let oracle_cfg = OracleConfig {
        ignore_paths: vec!["$.timestamp".into(), "$.request_id".into()],
        max_latency_ratio: 1.25,
        min_latency_floor_ms: 5,
        min_samples_for_p95: 5,
        fail_on_candidate_5xx: true,
    };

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
        shadow_pass_threshold: cfg.shadow_threshold,
        canary_steps: cfg.canary_steps.clone(),
        invariant_path: "/__invariant".to_string(),
    };
    let control = Arc::new(ControlPlane::new(
        Arc::clone(&backend),
        proxy.clone(),
        incumbent.clone(),
        oracle_cfg,
        policy,
    )?);

    // 2. Bind proxy and control plane HTTP listeners.
    let proxy_listener = TcpListener::bind(&cfg.proxy_listen)
        .await
        .with_context(|| format!("failed to bind proxy listener on {}", cfg.proxy_listen))?;
    let proxy_url = format!("http://{}", proxy_listener.local_addr()?);

    let control_listener = TcpListener::bind(&cfg.control_listen)
        .await
        .with_context(|| format!("failed to bind control listener on {}", cfg.control_listen))?;
    let control_url = format!("http://{}", control_listener.local_addr()?);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let proxy_router = proxy.router();
    let mut proxy_shutdown = shutdown_rx.clone();
    let proxy_task = tokio::spawn(async move {
        let _ = axum::serve(proxy_listener, proxy_router)
            .with_graceful_shutdown(async move {
                let _ = proxy_shutdown.wait_for(|v| *v).await;
            })
            .await;
    });

    let ctrl_router = control_router_with_config(
        Arc::clone(&control),
        ControlApiConfig {
            shutdown: Some(shutdown_rx.clone()),
            ..Default::default()
        },
    );
    let mut ctrl_shutdown = shutdown_rx.clone();
    let ctrl_task = tokio::spawn(async move {
        let _ = axum::serve(control_listener, ctrl_router)
            .with_graceful_shutdown(async move {
                let _ = ctrl_shutdown.wait_for(|v| *v).await;
            })
            .await;
    });

    dashboard.render_banner(&cfg.backend_name, &proxy_url, &control_url, &incumbent);

    // 3. Seed live SQLite mutation before any Point capture.
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let seed = client
        .post(format!("{proxy_url}/transfer"))
        .json(&json!({ "from": "alice", "to": "bob", "amount": 500 }))
        .send()
        .await
        .context("failed to seed initial transfer")?;
    if !seed.status().is_success() {
        let _ = shutdown_tx.send(true);
        bail!("seed transfer failed with status {}", seed.status());
    }

    // 4. Subscribe live dashboard renderer to ControlEvents.
    let mut dash_rx = control.subscribe_control_events();
    let mut dash_shutdown = shutdown_rx.clone();
    let dash_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = dash_shutdown.wait_for(|v| *v) => break,
                evt = dash_rx.recv() => {
                    match evt {
                        Ok(e) => dashboard.render_event(&e),
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        }
    });

    // 5. Start live background traffic generator hitting the proxy continuously.
    let live_total = Arc::new(AtomicU64::new(0));
    let live_errors = Arc::new(AtomicU64::new(0));
    let (traffic_stop_tx, mut traffic_stop_rx) = watch::channel(false);
    let traffic_task = {
        let client = client.clone();
        let proxy_url = proxy_url.clone();
        let live_total = Arc::clone(&live_total);
        let live_errors = Arc::clone(&live_errors);
        let interval = Duration::from_millis(cfg.traffic_interval_ms.max(5));
        tokio::spawn(async move {
            let mut seq = 0u64;
            loop {
                if *traffic_stop_rx.borrow() {
                    break;
                }
                let res = if seq % 5 == 0 {
                    client
                        .post(format!("{proxy_url}/transfer"))
                        .json(&json!({ "from": "bob", "to": "charlie", "amount": 10 }))
                        .send()
                        .await
                } else if seq % 5 == 1 {
                    client
                        .get(format!("{proxy_url}/balance/alice"))
                        .send()
                        .await
                } else {
                    client.get(format!("{proxy_url}/report")).send().await
                };

                live_total.fetch_add(1, Ordering::Relaxed);
                match res {
                    Ok(r) if r.status().is_success() => {}
                    _ => {
                        live_errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
                seq += 1;

                tokio::select! {
                    _ = traffic_stop_rx.wait_for(|v| *v) => break,
                    _ = tokio::time::sleep(interval) => {}
                }
            }
        })
    };

    // 6. Execute the agent retry loop until promoted or max_attempts reached.
    let mut last_failure: Option<FailureTrace> = None;
    let mut promoted = false;
    let mut attempts_done = 0usize;

    let loop_result: Result<()> = async {
        for attempt in 1..=cfg.max_attempts.max(1) {
            attempts_done = attempt;
            let proposal =
                next_proposal(&cfg.agent_mode, attempt, last_failure.as_ref()).await?;
            dashboard.render_attempt_header(
                attempt,
                cfg.max_attempts,
                &proposal.candidate_name,
                &proposal.summary,
            );

            let patch = ExecSpec::RestartService {
                binary: proposal.binary,
                args: proposal.args,
                env: proposal.env,
            };

            let outcome = control
                .run_promotion_cycle(
                    &proposal.candidate_name,
                    patch,
                    Duration::from_secs(cfg.shadow_timeout_secs),
                    Duration::from_millis(cfg.canary_settle_ms),
                )
                .await?;

            match outcome {
                PromotionOutcome::RolledBack { trace, .. } => {
                    last_failure = trace;
                    // Allow async dashboard event printer to flush rollback trace before printing next attempt.
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                PromotionOutcome::Promoted { .. } => {
                    promoted = true;
                    break;
                }
            }
        }
        Ok(())
    }
    .await;

    // 7. Stop background traffic cleanly and verify post-cutover health + invariant.
    let _ = traffic_stop_tx.send(true);
    let _ = traffic_task.await;

    // Small flush pause so final ControlEvents finish printing before summary.
    tokio::time::sleep(Duration::from_millis(50)).await;

    let final_status = control.status().await;
    let total_reqs = live_total.load(Ordering::Relaxed);
    let total_errs = live_errors.load(Ordering::Relaxed);

    if loop_result.is_ok() && promoted {
        let health: Value = client
            .get(format!("{proxy_url}/health"))
            .send()
            .await?
            .json()
            .await?;
        let invariant: Value = client
            .get(format!("{proxy_url}/__invariant"))
            .send()
            .await?
            .json()
            .await?;
        dashboard.render_final_summary(total_reqs, total_errs, &final_status, &health, &invariant);
    }

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        let _ = dash_task.await;
        let _ = proxy_task.await;
        let _ = ctrl_task.await;
    })
    .await;

    loop_result?;

    Ok(AgentLoopReport {
        attempts: attempts_done,
        promoted,
        live_requests: total_reqs,
        live_errors: total_errs,
        final_status,
    })
}
