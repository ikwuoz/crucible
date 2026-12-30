use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use crucible_oracle::{DiffOracle, OracleConfig};
use crucible_proxy::{CrucibleProxy, ProxyConfig, RouteMode, RoutingState};
use crucible_virtax::{MachineSpec, MockVirtaxBackend, VirtaxBackend};
use crucibled::agent::{AgentLoopConfig, AgentMode, run_agent_loop};
use crucibled::api::{ControlApiConfig, ProposeRequest, control_router, control_router_with_config};
use crucibled::{ControlPlane, PromotionPhase, PromotionPolicy, StatusSnapshot};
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

            workspace_root
                .join("target")
                .join("debug")
                .join(format!("demo-service{}", std::env::consts::EXE_SUFFIX))
        })
        .clone()
}

async fn spawn_router(router: axum::Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn control_api_propose_conflict_rollback_and_sse_events() {
    let bin = demo_service_binary();
    let backend = Arc::new(MockVirtaxBackend::new_temp().unwrap());
    let incumbent = backend
        .create_machine(
            MachineSpec::new("incumbent", &bin)
                .with_env("DEMO_VARIANT", "baseline")
                .with_env("DEMO_REPORT_DELAY_MS", "30"),
        )
        .await
        .unwrap();

    let oracle_cfg = OracleConfig::default();
    let proxy = CrucibleProxy::new(
        RoutingState {
            incumbent_url: incumbent.endpoint.clone(),
            mode: RouteMode::IncumbentOnly,
        },
        DiffOracle::new(oracle_cfg.clone()),
        ProxyConfig::default(),
    )
    .unwrap();
    let proxy_url = spawn_router(proxy.router()).await;

    let policy = PromotionPolicy {
        shadow_pass_threshold: 6,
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
    let ctrl_url = spawn_router(control_router(Arc::clone(&control))).await;

    let client = reqwest::Client::new();

    // 1. Check initial /status
    let status: StatusSnapshot = client
        .get(format!("{ctrl_url}/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status.phase, PromotionPhase::Idle);
    assert_eq!(status.incumbent.id, incumbent.id);

    // 2. Reject invalid candidate_name with 400
    let bad = client
        .post(format!("{ctrl_url}/propose"))
        .json(&json!({ "candidate_name": "../bad;name" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 400);

    // 3. Connect SSE /events stream before proposing
    let sse_resp = client
        .get(format!("{ctrl_url}/events"))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), 200);

    // 4. Async propose optimized candidate -> 202 Accepted, second overlapping propose -> 409 Conflict
    let mut env = BTreeMap::new();
    env.insert("DEMO_VARIANT".to_string(), "optimized".to_string());
    env.insert("DEMO_REPORT_DELAY_MS".to_string(), "0".to_string());
    let prop_req = ProposeRequest {
        candidate_name: "cand-api-opt".to_string(),
        binary: None,
        args: None,
        env,
        auto_promote: true,
        wait: false,
        shadow_timeout_secs: Some(15),
        canary_settle_ms: Some(40),
    };

    let accepted = client
        .post(format!("{ctrl_url}/propose"))
        .json(&prop_req)
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 202);

    // Immediate second propose must be rejected with 409 Conflict while promotion is active.
    let conflict = client
        .post(format!("{ctrl_url}/propose"))
        .json(&prop_req)
        .send()
        .await
        .unwrap();
    assert_eq!(conflict.status(), 409);

    // Wait briefly for Shadowing phase, then send live requests through the proxy until Promoted.
    for _ in 0..40 {
        let st: StatusSnapshot = client
            .get(format!("{ctrl_url}/status"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if st.phase == PromotionPhase::Shadowing {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    for i in 0..12 {
        let resp = if i % 4 == 0 {
            client
                .post(format!("{proxy_url}/transfer"))
                .json(&json!({ "from": "alice", "to": "bob", "amount": 25 }))
                .send()
                .await
                .unwrap()
        } else {
            client.get(format!("{proxy_url}/report")).send().await.unwrap()
        };
        assert_eq!(resp.status(), 200);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Wait for promotion to complete via /status
    let mut promoted = false;
    for _ in 0..60 {
        let st: StatusSnapshot = client
            .get(format!("{ctrl_url}/status"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if st.phase == PromotionPhase::Promoted {
            assert_eq!(st.promotions_completed, 1);
            assert!(st.latest_point_id.is_some());
            promoted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(promoted, "expected candidate to reach Promoted via HTTP control API");

    // Verify promoted incumbent serves optimized variant
    let health: Value = client
        .get(format!("{proxy_url}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["variant"], "optimized");

    // Verify SSE stream received real event data chunks
    let sse_chunk = tokio::time::timeout(Duration::from_secs(2), async {
        let mut resp = sse_resp;
        resp.chunk().await
    })
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    let sse_text = String::from_utf8_lossy(&sse_chunk);
    assert!(
        sse_text.contains("event: control"),
        "expected SSE control event, got: {sse_text:?}"
    );
}

#[tokio::test]
async fn agent_loop_runs_rollback_then_promote_with_zero_user_errors() {
    let bin = demo_service_binary();
    let backend = Arc::new(MockVirtaxBackend::new_temp().unwrap());
    let report = run_agent_loop(
        backend,
        AgentLoopConfig {
            backend_name: "MockVirtaxBackend".to_string(),
            binary: bin,
            proxy_listen: "127.0.0.1:0".to_string(),
            control_listen: "127.0.0.1:0".to_string(),
            report_delay_ms: 40,
            shadow_threshold: 8,
            canary_steps: vec![10, 50, 100],
            canary_settle_ms: 60,
            shadow_timeout_secs: 15,
            max_attempts: 3,
            traffic_interval_ms: 15,
            agent_mode: AgentMode::ScriptedDemo,
            no_color: true,
        },
    )
    .await
    .unwrap();

    assert!(report.promoted);
    assert_eq!(report.attempts, 2);
    assert_eq!(report.live_errors, 0);
    assert!(report.live_requests >= 10);
    assert_eq!(report.final_status.rollbacks_completed, 1);
    assert_eq!(report.final_status.promotions_completed, 1);
}

#[tokio::test]
async fn control_api_enforces_auth_env_blocklist_binary_sandbox_and_clean_sse_shutdown() {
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

    let control = Arc::new(
        ControlPlane::new(
            Arc::clone(&backend),
            proxy,
            incumbent,
            OracleConfig::default(),
            PromotionPolicy::default(),
        )
        .unwrap(),
    );

    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let router = control_router_with_config(
        Arc::clone(&control),
        ControlApiConfig {
            auth_token: Some("super-secret-token".to_string()),
            allowed_binary_dir: None,
            shutdown: Some(shutdown_rx.clone()),
        },
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.wait_for(|v| *v).await;
            })
            .await;
    });
    let ctrl_url = format!("http://{addr}");
    let client = reqwest::Client::new();

    // Missing token -> 401
    let r = client
        .post(format!("{ctrl_url}/propose"))
        .json(&json!({ "candidate_name": "c1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    // Wrong token -> 401
    let r = client
        .post(format!("{ctrl_url}/rollback"))
        .bearer_auth("wrong")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    // Forbidden env var (LD_PRELOAD) -> 400
    let r = client
        .post(format!("{ctrl_url}/propose"))
        .bearer_auth("super-secret-token")
        .json(&json!({
            "candidate_name": "c-evil",
            "env": { "LD_PRELOAD": "/tmp/evil.so" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);

    // Custom binary without allowed_binary_dir -> 403
    let r = client
        .post(format!("{ctrl_url}/propose"))
        .bearer_auth("super-secret-token")
        .json(&json!({
            "candidate_name": "c-bin",
            "binary": "/etc/passwd"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);

    // Missing token on /status and /events -> 401
    let r = client
        .get(format!("{ctrl_url}/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    let r = client
        .get(format!("{ctrl_url}/events"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    // Open an active authenticated SSE stream, then trigger shutdown -> server must terminate promptly (no deadlock).
    let sse_resp = client
        .get(format!("{ctrl_url}/events"))
        .bearer_auth("super-secret-token")
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), 200);

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(2), server_task)
        .await
        .expect("server with active SSE stream deadlocked on shutdown")
        .unwrap();
}

#[tokio::test]
async fn partial_canary_preserves_all_stateful_writes_through_promotion() {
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
    let proxy_url = spawn_router(proxy.router()).await;

    let control = Arc::new(
        ControlPlane::new(
            Arc::clone(&backend),
            proxy.clone(),
            incumbent,
            OracleConfig::default(),
            PromotionPolicy {
                shadow_pass_threshold: 5,
                canary_steps: vec![10, 50, 100],
                invariant_path: "/__invariant".to_string(),
            },
        )
        .unwrap(),
    );

    let client = reqwest::Client::new();
    let mut run = control
        .propose_candidate(
            "cand-stateful",
            crucible_virtax::mock::env_patch([("DEMO_VARIANT".to_string(), "optimized".to_string())]),
        )
        .await
        .unwrap();

    // Pass shadow phase with 5 reads.
    for _ in 0..5 {
        let r = client.get(format!("{proxy_url}/report")).send().await.unwrap();
        assert_eq!(r.status(), 200);
    }
    let decision = control
        .evaluate_shadow_until_decision(&mut run, Duration::from_secs(5))
        .await
        .unwrap();
    assert!(matches!(decision, crucibled::ShadowDecision::Passed(_)));

    // Perform 6 stateful transfers during partial canary (50% weight): NONE may be lost on promote!
    let mut cand = run.candidate;
    let mut canary_events = control.advance_canary(&mut cand, 50).await.unwrap();
    for _ in 0..6 {
        let r = client
            .post(format!("{proxy_url}/transfer"))
            .json(&json!({ "from": "alice", "to": "bob", "amount": 100 }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
    }
    assert!(
        control
            .check_canary_health(&cand.id, &mut canary_events, Duration::from_millis(100))
            .await
            .unwrap()
            .is_none()
    );

    // Advance to 100% and send 2 more transfers.
    let mut canary_events = control.advance_canary(&mut cand, 100).await.unwrap();
    for _ in 0..2 {
        let r = client
            .post(format!("{proxy_url}/transfer"))
            .json(&json!({ "from": "alice", "to": "bob", "amount": 100 }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
    }
    assert!(
        control
            .check_canary_health(&cand.id, &mut canary_events, Duration::from_millis(100))
            .await
            .unwrap()
            .is_none()
    );

    control.promote(cand).await.unwrap();

    // All 8 transfers (8 * 100 = 800) must be present on the promoted incumbent!
    let alice: Value = client
        .get(format!("{proxy_url}/balance/alice"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let bob: Value = client
        .get(format!("{proxy_url}/balance/bob"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(alice["balance"], 9200);
    assert_eq!(bob["balance"], 10800);
}
