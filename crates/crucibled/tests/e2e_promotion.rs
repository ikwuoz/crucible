use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use crucible_oracle::{DiffOracle, FailureKind, OracleConfig};
use crucible_proxy::{CrucibleProxy, ProxyConfig, RouteMode, RoutingState};
use crucible_virtax::mock::env_patch;
use crucible_virtax::{EgressPolicy, MachineSpec, MockVirtaxBackend, VirtaxBackend};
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
            assert!(bin.exists(), "demo-service binary not found at {}", bin.display());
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
async fn full_milestone_1_loop_rollback_then_promote() {
    let bin = demo_service_binary();
    let backend = Arc::new(MockVirtaxBackend::new_temp().unwrap());

    // 1. Start incumbent demo-service (`baseline`, slow /report at 40ms).
    let incumbent_spec = MachineSpec::new("incumbent", &bin)
        .with_env("DEMO_VARIANT", "baseline")
        .with_env("DEMO_REPORT_DELAY_MS", "40");
    let incumbent = backend.create_machine(incumbent_spec).await.unwrap();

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
        ProxyConfig::default(),
    )
    .unwrap();
    let proxy_url = spawn_proxy(&proxy).await;

    let policy = PromotionPolicy {
        shadow_pass_threshold: 8,
        canary_steps: vec![10, 50, 100],
        invariant_path: "/__invariant".to_string(),
    };
    let control = Arc::new(
        ControlPlane::new(
            Arc::clone(&backend),
            proxy.clone(),
            incumbent.clone(),
            oracle_cfg,
            policy,
        )
        .unwrap(),
    );

    let client = reqwest::Client::new();

    // Mutate live SQLite state before forking so CoW snapshot carries non-default balances.
    let pre_tx = client
        .post(format!("{proxy_url}/transfer"))
        .json(&json!({ "from": "alice", "to": "bob", "amount": 500 }))
        .send()
        .await
        .unwrap();
    assert_eq!(pre_tx.status(), 200);
    let pre_body: Value = pre_tx.json().await.unwrap();
    assert_eq!(pre_body["from_balance"], 9500);
    assert_eq!(pre_body["to_balance"], 10500);

    // =========================================================================
    // PHASE A: Buggy candidate -> Shadow diff catches bug (0% user errors) -> Rollback
    // =========================================================================
    let mut buggy_run = control
        .propose_candidate(
            "cand-buggy",
            env_patch([
                ("DEMO_VARIANT".to_string(), "buggy".to_string()),
                ("DEMO_REPORT_DELAY_MS".to_string(), "0".to_string()),
            ]),
        )
        .await
        .unwrap();

    assert_eq!(control.phase().await, PromotionPhase::Shadowing);
    assert_eq!(
        backend.egress_policy(&buggy_run.candidate.id).await,
        Some(EgressPolicy::DenyAll)
    );

    // Send live traffic through proxy while shadow evaluation runs.
    let eval_control = Arc::clone(&control);
    let eval_task = tokio::spawn(async move {
        eval_control
            .evaluate_shadow_until_decision(&mut buggy_run, Duration::from_secs(10))
            .await
    });

    // Live user requests: must all succeed (0% user error rate) even though candidate is buggy.
    let r1 = client
        .get(format!("{proxy_url}/balance/alice"))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let r2 = client
        .post(format!("{proxy_url}/transfer"))
        .json(&json!({ "from": "alice", "to": "bob", "amount": 100 }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    let r2_body: Value = r2.json().await.unwrap();
    assert_eq!(r2_body["from_balance"], 9400);
    assert_eq!(r2_body["to_balance"], 10600);

    let decision = eval_task.await.unwrap().unwrap();
    match decision {
        ShadowDecision::RolledBack(trace) => {
            assert_eq!(trace.kind, FailureKind::JsonDiff);
            assert!(
                trace.diffs.iter().any(|d| d.path == "$.from_balance"),
                "expected $.from_balance diff, got {:?}",
                trace.diffs
            );
            // Ensure structured FailureTrace JSON is valid for coding agents.
            let trace_json = trace.to_json_pretty().unwrap();
            assert!(trace_json.contains("from_balance"));
        }
        ShadowDecision::Passed(summary) => {
            panic!("buggy candidate should have been rolled back, got {summary:?}");
        }
    }

    assert_eq!(control.phase().await, PromotionPhase::RolledBack);
    assert_eq!(proxy.routing_state().mode, RouteMode::IncumbentOnly);
    assert_eq!(backend.machine_count().await, 1);

    // =========================================================================
    // PHASE B: Optimized candidate -> Shadow passes -> Canary 10->50->100 -> Promoted
    // =========================================================================
    let mut opt_run = control
        .propose_candidate(
            "cand-optimized",
            env_patch([
                ("DEMO_VARIANT".to_string(), "optimized".to_string()),
                ("DEMO_REPORT_DELAY_MS".to_string(), "0".to_string()),
            ]),
        )
        .await
        .unwrap();

    assert_eq!(control.phase().await, PromotionPhase::Shadowing);
    assert_eq!(
        backend.egress_policy(&opt_run.candidate.id).await,
        Some(EgressPolicy::DenyAll)
    );

    let eval_control = Arc::clone(&control);
    let eval_task = tokio::spawn(async move {
        let res = eval_control
            .evaluate_shadow_until_decision(&mut opt_run, Duration::from_secs(15))
            .await;
        (res, opt_run.candidate)
    });

    // Send 8 mixed stateful & report requests (strict FIFO replay keeps candidate DB in sync).
    for i in 0..8 {
        if i % 3 == 0 {
            let resp = client
                .post(format!("{proxy_url}/transfer"))
                .json(&json!({ "from": "bob", "to": "charlie", "amount": 50 }))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
        } else {
            let resp = client
                .get(format!("{proxy_url}/report"))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
        }
    }

    let (opt_decision, mut opt_candidate) = eval_task.await.unwrap();
    match opt_decision.unwrap() {
        ShadowDecision::Passed(summary) => {
            assert_eq!(summary.passed, 8);
            assert_eq!(summary.failed, 0);
            let inc_p95 = summary.incumbent_p95_ms.unwrap();
            let cand_p95 = summary.candidate_p95_ms.unwrap();
            assert!(
                cand_p95 < inc_p95,
                "expected optimized candidate p95 ({cand_p95}ms) < incumbent p95 ({inc_p95}ms)"
            );
        }
        ShadowDecision::RolledBack(trace) => {
            panic!("optimized candidate unexpectedly rolled back: {trace:?}");
        }
    }

    // Progressive canary ramp: 10% -> 50% -> 100%, verifying egress fence is lifted.
    for weight in [10u8, 50, 100] {
        let mut canary_events = control
            .advance_canary(&mut opt_candidate, weight)
            .await
            .unwrap();
        assert_eq!(
            control.phase().await,
            PromotionPhase::Canary { weight_pct: weight }
        );
        assert_eq!(
            backend.egress_policy(&opt_candidate.id).await,
            Some(EgressPolicy::AllowAll)
        );

        for _ in 0..5 {
            let resp = client
                .get(format!("{proxy_url}/report"))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
        }

        let err = control
            .check_canary_health(
                &opt_candidate.id,
                &mut canary_events,
                Duration::from_millis(50),
            )
            .await
            .unwrap();
        assert!(err.is_none(), "unexpected canary error at {weight}%: {err:?}");
    }

    // Promote winning candidate -> snapshots golden point, swaps incumbent, retires old VM.
    let golden_point = control.promote(opt_candidate.clone()).await.unwrap();
    assert!(!golden_point.0.is_empty());
    assert_eq!(control.phase().await, PromotionPhase::Promoted);
    assert_eq!(backend.machine_count().await, 1);
    assert_eq!(proxy.routing_state().incumbent_url, opt_candidate.endpoint);
    assert_eq!(proxy.routing_state().mode, RouteMode::IncumbentOnly);

    // Live traffic now hits the promoted `optimized` service with preserved SQLite state.
    let health: Value = client
        .get(format!("{proxy_url}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["variant"], "optimized");

    let inv: Value = client
        .get(format!("{proxy_url}/__invariant"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(inv["ok"], true);
    assert_eq!(inv["total_balance"], 30000);
}

#[tokio::test]
async fn canary_auto_rollback_on_candidate_failure() {
    let bin = demo_service_binary();
    let backend = Arc::new(MockVirtaxBackend::new_temp().unwrap());

    let incumbent = backend
        .create_machine(
            MachineSpec::new("incumbent", &bin)
                .with_env("DEMO_VARIANT", "baseline")
                .with_env("DEMO_REPORT_DELAY_MS", "0"),
        )
        .await
        .unwrap();

    let proxy = CrucibleProxy::new(
        RoutingState {
            incumbent_url: incumbent.endpoint.clone(),
            mode: RouteMode::IncumbentOnly,
        },
        DiffOracle::new(OracleConfig::default()),
        ProxyConfig::default(),
    )
    .unwrap();
    let proxy_url = spawn_proxy(&proxy).await;

    let control = ControlPlane::new(
        Arc::clone(&backend),
        proxy.clone(),
        incumbent.clone(),
        OracleConfig::default(),
        PromotionPolicy::default(),
    )
    .unwrap();

    let pt = backend
        .snapshot_point(&incumbent.id, "pre-canary-fail")
        .await
        .unwrap();
    let mut cand = backend
        .fork_from_point(&pt, "cand-crash", true)
        .await
        .unwrap();

    let mut canary_events = control.advance_canary(&mut cand, 100).await.unwrap();
    // Simulate candidate crash mid-canary.
    backend.destroy_vm(&cand.id).await.unwrap();

    let client = reqwest::Client::new();
    let resp = client
        .get(format!("{proxy_url}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 502);

    let rolled_back = control
        .check_canary_health(&cand.id, &mut canary_events, Duration::from_secs(2))
        .await
        .unwrap();
    assert!(rolled_back.is_some(), "expected canary auto-rollback");
    assert_eq!(control.phase().await, PromotionPhase::RolledBack);
    assert_eq!(proxy.routing_state().mode, RouteMode::IncumbentOnly);

    // Subsequent live traffic succeeds via incumbent.
    let ok_resp = client
        .get(format!("{proxy_url}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), 200);
}
