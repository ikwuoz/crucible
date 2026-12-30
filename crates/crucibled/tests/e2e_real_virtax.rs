#![cfg(feature = "real-virtax")]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use crucible_oracle::{DiffOracle, FailureKind, OracleConfig};
use crucible_proxy::{CrucibleProxy, ProxyConfig, RouteMode, RoutingState};
use crucible_virtax::mock::env_patch;
use crucible_virtax::{
    EgressPolicy, ExecSpec, MachineSpec, RealVirtaxBackend, RealVirtaxConfig, VirtaxBackend,
};
use crucibled::{ControlPlane, PromotionPhase, PromotionPolicy, ShadowDecision};
use serde_json::{Value, json};
use tokio::net::TcpListener;

fn demo_service_binary() -> PathBuf {
    static BIN_PATH: OnceLock<PathBuf> = OnceLock::new();
    BIN_PATH
        .get_or_init(|| {
            let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
            let workspace_root = manifest_dir
                .parent()
                .and_then(|p| p.parent())
                .expect("workspace root")
                .to_path_buf();

            let status = Command::new("cargo")
                .args(["build", "-p", "demo-service", "--bin", "demo-service"])
                .current_dir(&workspace_root)
                .status()
                .expect("failed to invoke cargo build for demo-service");
            assert!(status.success(), "cargo build -p demo-service failed");

            let bin = workspace_root
                .join("target")
                .join("debug")
                .join(format!("demo-service{}", std::env::consts::EXE_SUFFIX));
            assert!(
                bin.exists(),
                "demo-service binary not found at {}",
                bin.display()
            );
            bin
        })
        .clone()
}

async fn spawn_proxy(proxy: &CrucibleProxy) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = proxy.router();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn real_virtax_e2e_cow_fork_ebpf_fence_rollback_and_promote() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .try_init();

    let backend = Arc::new(
        RealVirtaxBackend::from_env(RealVirtaxConfig::default())
            .await
            .expect("failed to connect RealVirtaxBackend (ensure VIRTAX_API & VIRTAX_API_KEY are set)"),
    );

    let test_result = run_real_e2e(Arc::clone(&backend)).await;
    let cleanup_result = backend.cleanup().await;

    if let Err(err) = cleanup_result {
        eprintln!("warning: cleanup failed: {err}");
    }
    test_result.expect("real Virtax E2E test failed");
}

async fn run_real_e2e(backend: Arc<RealVirtaxBackend>) -> Result<()> {
    let bin = demo_service_binary();

    // 1. Boot real Virtax incumbent microVM running stateful `demo-service` (baseline, 80ms /report).
    let t0 = Instant::now();
    let incumbent_spec = MachineSpec::new("incumbent", &bin)
        .with_env("DEMO_VARIANT", "baseline")
        .with_env("DEMO_REPORT_DELAY_MS", "80");
    let incumbent = backend.create_machine(incumbent_spec).await?;
    let inc_ip = backend
        .machine_net_ip(&incumbent.id)
        .await
        .ok_or_else(|| anyhow::anyhow!("incumbent should have a Virtax network IP"))?;
    let inc_net = backend
        .machine_network_id(&incumbent.id)
        .await
        .ok_or_else(|| anyhow::anyhow!("incumbent should have a Virtax network ID"))?;
    println!(
        "[e2e] incumbent VM {} running at {} (net_ip={inc_ip}, net={inc_net}) in {:?}",
        incumbent.id,
        incumbent.endpoint,
        t0.elapsed()
    );
    ensure!(
        backend.live_egress_policy(&incumbent.id).await? == EgressPolicy::AllowAll,
        "expected AllowAll egress on incumbent"
    );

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
    let proxy_url = spawn_proxy(&proxy).await;

    let policy = PromotionPolicy {
        shadow_pass_threshold: 20,
        canary_steps: vec![10, 50, 100],
        invariant_path: "/__invariant".to_string(),
    };
    let control = Arc::new(ControlPlane::new(
        Arc::clone(&backend),
        proxy.clone(),
        incumbent.clone(),
        oracle_cfg,
        policy,
    )?);

    let client = reqwest::Client::new();

    // Mutate live SQLite state inside the incumbent microVM before Point capture.
    let pre_tx = client
        .post(format!("{proxy_url}/transfer"))
        .json(&json!({ "from": "alice", "to": "bob", "amount": 500 }))
        .send()
        .await?;
    ensure!(pre_tx.status() == 200, "pre_tx status {}", pre_tx.status());
    let pre_body: Value = pre_tx.json().await?;
    ensure!(pre_body["from_balance"] == 9500);
    ensure!(pre_body["to_balance"] == 10500);

    // =========================================================================
    // PHASE A: Buggy candidate -> Real CoW Point + Fork + eBPF Fence -> Rollback
    // =========================================================================
    let fork_t0 = Instant::now();
    let mut buggy_run = control
        .propose_candidate(
            "cand-buggy",
            env_patch([
                ("DEMO_VARIANT".to_string(), "buggy".to_string()),
                ("DEMO_REPORT_DELAY_MS".to_string(), "0".to_string()),
            ]),
        )
        .await?;
    println!(
        "[e2e] Phase A: CoW-forked + patched buggy candidate {} from point {} in {:?}",
        buggy_run.candidate.id,
        buggy_run.source_point.0,
        fork_t0.elapsed()
    );

    ensure!(control.phase().await == PromotionPhase::Shadowing);
    ensure!(
        backend.live_egress_policy(&buggy_run.candidate.id).await? == EgressPolicy::DenyAll,
        "Virtax control API must confirm Egress::Nothing on shadow candidate"
    );
    let cand_net = backend
        .machine_network_id(&buggy_run.candidate.id)
        .await
        .ok_or_else(|| anyhow::anyhow!("candidate network id missing"))?;
    ensure!(
        cand_net != inc_net,
        "shadow candidate must be placed on an isolated Virtax shadow network"
    );

    // Verify real Virtax eBPF enforcement from INSIDE the shadow candidate microVM:
    // 1) Outbound internet TCP (1.1.1.1:80) must be dropped by eBPF Egress::Nothing.
    let ext_probe = backend
        .exec_in_vm(
            &buggy_run.candidate.id,
            &ExecSpec::Command {
                program: "/usr/bin/timeout".to_string(),
                args: vec![
                    "2".to_string(),
                    "/bin/bash".to_string(),
                    "-c".to_string(),
                    "exec 3<>/dev/tcp/1.1.1.1/80".to_string(),
                ],
                env: BTreeMap::new(),
            },
        )
        .await?;
    println!(
        "[e2e] eBPF external egress probe exit_code={} (expected non-zero)",
        ext_probe.exit_code
    );
    ensure!(
        ext_probe.exit_code != 0,
        "shadow candidate should NOT be able to reach external internet (1.1.1.1:80)"
    );

    // 2) Cross-network TCP to incumbent VM must be dropped by eBPF network isolation.
    let inc_probe = backend
        .exec_in_vm(
            &buggy_run.candidate.id,
            &ExecSpec::Command {
                program: "/usr/bin/timeout".to_string(),
                args: vec![
                    "2".to_string(),
                    "/bin/bash".to_string(),
                    "-c".to_string(),
                    format!("exec 3<>/dev/tcp/{inc_ip}/9001"),
                ],
                env: BTreeMap::new(),
            },
        )
        .await?;
    println!(
        "[e2e] eBPF cross-network incumbent probe exit_code={} (expected non-zero)",
        inc_probe.exit_code
    );
    ensure!(
        inc_probe.exit_code != 0,
        "shadow candidate on shadow network should NOT reach incumbent VM on prod network"
    );

    // Drive live traffic through proxy while shadow evaluation runs.
    let eval_control = Arc::clone(&control);
    let eval_task = tokio::spawn(async move {
        eval_control
            .evaluate_shadow_until_decision(&mut buggy_run, Duration::from_secs(20))
            .await
    });

    // Live user requests must succeed with 0% user error rate.
    let r1 = client
        .get(format!("{proxy_url}/balance/alice"))
        .send()
        .await?;
    ensure!(r1.status() == 200);
    let r1_body: Value = r1.json().await?;
    ensure!(r1_body["balance"] == 9500);

    let r2 = client
        .post(format!("{proxy_url}/transfer"))
        .json(&json!({ "from": "alice", "to": "bob", "amount": 100 }))
        .send()
        .await?;
    ensure!(r2.status() == 200);
    let r2_body: Value = r2.json().await?;
    ensure!(r2_body["from_balance"] == 9400);
    ensure!(r2_body["to_balance"] == 10600);

    let decision = eval_task.await??;
    match decision {
        ShadowDecision::RolledBack(trace) => {
            println!(
                "[e2e] Phase A caught bug & rolled back with 0% user errors: {}",
                trace.reason
            );
            ensure!(trace.kind == FailureKind::JsonDiff);
            ensure!(
                trace.diffs.iter().any(|d| d.path == "$.from_balance"),
                "expected $.from_balance diff, got {:?}",
                trace.diffs
            );
        }
        ShadowDecision::Passed(summary) => {
            anyhow::bail!("buggy candidate should have been rolled back, got {summary:?}");
        }
    }

    ensure!(control.phase().await == PromotionPhase::RolledBack);
    ensure!(proxy.routing_state().mode == RouteMode::IncumbentOnly);
    ensure!(backend.machine_count().await == 1);

    // =========================================================================
    // PHASE B: Optimized candidate -> Shadow passes -> Canary 10->50->100 -> Promoted
    // =========================================================================
    let fork2_t0 = Instant::now();
    let mut opt_run = control
        .propose_candidate(
            "cand-optimized",
            env_patch([
                ("DEMO_VARIANT".to_string(), "optimized".to_string()),
                ("DEMO_REPORT_DELAY_MS".to_string(), "0".to_string()),
            ]),
        )
        .await?;
    println!(
        "[e2e] Phase B: CoW-forked + patched optimized candidate {} from point {} in {:?}",
        opt_run.candidate.id,
        opt_run.source_point.0,
        fork2_t0.elapsed()
    );
    ensure!(control.phase().await == PromotionPhase::Shadowing);
    ensure!(
        backend.live_egress_policy(&opt_run.candidate.id).await? == EgressPolicy::DenyAll
    );

    let eval_control = Arc::clone(&control);
    let eval_task = tokio::spawn(async move {
        let res = eval_control
            .evaluate_shadow_until_decision(&mut opt_run, Duration::from_secs(30))
            .await;
        (res, opt_run.candidate)
    });

    for i in 0..20 {
        if i % 5 == 0 {
            let resp = client
                .post(format!("{proxy_url}/transfer"))
                .json(&json!({ "from": "bob", "to": "charlie", "amount": 50 }))
                .send()
                .await?;
            ensure!(resp.status() == 200);
        } else {
            let resp = client.get(format!("{proxy_url}/report")).send().await?;
            ensure!(resp.status() == 200);
        }
    }

    let (opt_decision, mut opt_candidate) = eval_task.await?;
    match opt_decision? {
        ShadowDecision::Passed(summary) => {
            println!(
                "[e2e] Phase B shadow PASSED: passed={} inc_p50={:?}ms inc_p95={:?}ms cand_p50={:?}ms cand_p95={:?}ms speedup={:?}x",
                summary.passed,
                summary.incumbent_p50_ms,
                summary.incumbent_p95_ms,
                summary.candidate_p50_ms,
                summary.candidate_p95_ms,
                summary.p95_speedup
            );
            ensure!(summary.passed == 20);
            ensure!(summary.failed == 0);
            let inc_p95 = summary.incumbent_p95_ms.unwrap();
            let cand_p95 = summary.candidate_p95_ms.unwrap();
            ensure!(
                cand_p95 < inc_p95,
                "expected optimized candidate p95 ({cand_p95}ms) < incumbent p95 ({inc_p95}ms)"
            );
        }
        ShadowDecision::RolledBack(trace) => {
            anyhow::bail!("optimized candidate unexpectedly rolled back: {trace:?}");
        }
    }

    // Progressive canary ramp: 10% -> 50% -> 100%, confirming eBPF egress fence is lifted live.
    for weight in [10u8, 50, 100] {
        let mut canary_events = control.advance_canary(&mut opt_candidate, weight).await?;
        ensure!(control.phase().await == PromotionPhase::Canary { weight_pct: weight });
        ensure!(
            backend.live_egress_policy(&opt_candidate.id).await? == EgressPolicy::AllowAll,
            "eBPF egress policy should be lifted to Egress::Everything during canary"
        );

        for _ in 0..5 {
            let resp = client.get(format!("{proxy_url}/report")).send().await?;
            ensure!(resp.status() == 200);
        }

        let err = control
            .check_canary_health(
                &opt_candidate.id,
                &mut canary_events,
                Duration::from_millis(50),
            )
            .await?;
        ensure!(err.is_none(), "unexpected canary error at {weight}%: {err:?}");
    }

    // Promote winning candidate: captures new golden Point, swaps incumbent, destroys old VM.
    let golden_point = control.promote(opt_candidate.clone()).await?;
    println!(
        "[e2e] PROMOTED candidate {} -> golden Virtax point {}",
        opt_candidate.id, golden_point.0
    );
    ensure!(!golden_point.0.is_empty());
    ensure!(control.phase().await == PromotionPhase::Promoted);
    ensure!(backend.machine_count().await == 1);
    ensure!(proxy.routing_state().incumbent_url == opt_candidate.endpoint);
    ensure!(proxy.routing_state().mode == RouteMode::IncumbentOnly);

    // Verify promoted Virtax microVM serves optimized variant with intact SQLite ledger state!
    let health: Value = client
        .get(format!("{proxy_url}/health"))
        .send()
        .await?
        .json()
        .await?;
    ensure!(health["variant"] == "optimized");

    let inv: Value = client
        .get(format!("{proxy_url}/__invariant"))
        .send()
        .await?
        .json()
        .await?;
    ensure!(inv["ok"] == true);
    ensure!(inv["total_balance"] == 30000);

    let alice: Value = client
        .get(format!("{proxy_url}/balance/alice"))
        .send()
        .await?
        .json()
        .await?;
    ensure!(alice["balance"] == 9400);

    // =========================================================================
    // PHASE C (Cycle 2 Post-Promotion Isolation Proof):
    // Fork a new shadow candidate from the PROMOTED incumbent and prove it gets
    // a distinct per-VM Virtax eBPF network and CANNOT reach the promoted incumbent.
    // =========================================================================
    let promoted_net = backend
        .machine_network_id(&opt_candidate.id)
        .await
        .ok_or_else(|| anyhow::anyhow!("promoted incumbent missing network id"))?;
    let promoted_ip = backend
        .machine_net_ip(&opt_candidate.id)
        .await
        .ok_or_else(|| anyhow::anyhow!("promoted incumbent missing net ip"))?;

    let cycle2_run = control
        .propose_candidate(
            "cand-cycle2-shadow",
            env_patch([("DEMO_VARIANT".to_string(), "optimized".to_string())]),
        )
        .await?;
    let cycle2_net = backend
        .machine_network_id(&cycle2_run.candidate.id)
        .await
        .ok_or_else(|| anyhow::anyhow!("cycle 2 candidate missing network id"))?;
    ensure!(
        cycle2_net != promoted_net,
        "Cycle 2 shadow candidate MUST NOT share Virtax network with promoted incumbent"
    );
    let cycle2_probe = backend
        .exec_in_vm(
            &cycle2_run.candidate.id,
            &ExecSpec::Command {
                program: "/usr/bin/timeout".to_string(),
                args: vec![
                    "2".to_string(),
                    "/bin/bash".to_string(),
                    "-c".to_string(),
                    format!("exec 3<>/dev/tcp/{promoted_ip}/9001"),
                ],
                env: BTreeMap::new(),
            },
        )
        .await?;
    println!(
        "[e2e] Phase C (Cycle 2 post-promotion) eBPF cross-network probe exit_code={} (expected non-zero)",
        cycle2_probe.exit_code
    );
    ensure!(
        cycle2_probe.exit_code != 0,
        "Cycle 2 shadow candidate MUST NOT reach promoted incumbent ({promoted_ip}:9001)"
    );
    control.rollback_active().await?;

    Ok(())
}
