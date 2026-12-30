use std::collections::BTreeMap;
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::{get, post};
use axum::{Json, Router};
use crucible_virtax::{ExecSpec, VirtaxBackend};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_stream::wrappers::ReceiverStream;

use crate::{ControlPlane, PromotionOutcome, StatusSnapshot};

const MAX_BINARY_FILE_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Debug, Clone, Default)]
pub struct ControlApiConfig {
    /// Optional bearer token required on `/status`, `/events`, `/propose`, and `/rollback`
    /// (leaving only `/health` unauthenticated).
    pub auth_token: Option<String>,
    /// Optional allowlisted directory for `ProposeRequest::binary`. When `None`, custom binary
    /// paths over HTTP are rejected (`403 Forbidden`) to prevent arbitrary host file reads or
    /// host binary execution.
    pub allowed_binary_dir: Option<PathBuf>,
    /// Shutdown signal so active SSE `/events` streams terminate cleanly on server shutdown.
    pub shutdown: Option<watch::Receiver<bool>>,
}

struct ApiState<B: VirtaxBackend> {
    control: Arc<ControlPlane<B>>,
    config: ControlApiConfig,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ProposeRequest {
    pub candidate_name: String,
    #[serde(default)]
    pub binary: Option<PathBuf>,
    #[serde(default)]
    pub args: Option<Vec<String>>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// When true (default), run the full Shadow -> Canary -> Promote loop automatically.
    #[serde(default = "default_true")]
    pub auto_promote: bool,
    /// When true, hold the HTTP request until the promotion cycle finishes and return its outcome.
    /// When false (default), return `202 Accepted` immediately while progress streams on `/events`.
    #[serde(default)]
    pub wait: bool,
    /// Maximum seconds to wait for shadow evaluation (default 60s).
    #[serde(default)]
    pub shadow_timeout_secs: Option<u64>,
    /// Milliseconds to settle at each canary step (default 500ms).
    #[serde(default)]
    pub canary_settle_ms: Option<u64>,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProposeAccepted {
    pub accepted: bool,
    pub candidate_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RollbackResponse {
    pub rolled_back: bool,
}

pub fn control_router<B: VirtaxBackend + 'static>(control: Arc<ControlPlane<B>>) -> Router {
    control_router_with_config(control, ControlApiConfig::default())
}

pub fn control_router_with_config<B: VirtaxBackend + 'static>(
    control: Arc<ControlPlane<B>>,
    config: ControlApiConfig,
) -> Router {
    let state = Arc::new(ApiState { control, config });
    Router::new()
        .route("/health", get(health))
        .route("/status", get(get_status::<B>))
        .route("/propose", post(post_propose::<B>))
        .route("/rollback", post(post_rollback::<B>))
        .route("/events", get(get_events::<B>))
        .with_state(state)
}

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok", "service": "crucibled" }))
}

async fn get_status<B: VirtaxBackend + 'static>(
    State(state): State<Arc<ApiState<B>>>,
    headers: HeaderMap,
) -> Result<Json<StatusSnapshot>, (StatusCode, Json<Value>)> {
    verify_auth(&headers, state.config.auth_token.as_deref())?;
    Ok(Json(state.control.status().await))
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn verify_auth(headers: &HeaderMap, expected: Option<&str>) -> Result<(), (StatusCode, Json<Value>)> {
    let Some(expected) = expected else {
        return Ok(());
    };
    let Some(auth) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "missing Authorization: Bearer <token> header" })),
        ));
    };
    let Some(provided) = auth.strip_prefix("Bearer ") else {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "Authorization header must use Bearer scheme" })),
        ));
    };
    if !constant_time_eq(provided.as_bytes(), expected.as_bytes()) {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "invalid control API token" })),
        ));
    }
    Ok(())
}

fn validate_candidate_name(name: &str) -> Result<(), &'static str> {
    if name.is_empty() || name.len() > 64 {
        return Err("candidate_name must be 1..=64 characters");
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err("candidate_name may only contain ASCII letters, digits, '-', or '_'");
    }
    Ok(())
}

fn is_forbidden_env_key(key: &str) -> bool {
    if key.is_empty()
        || key.contains('=')
        || key.contains('\0')
        || key.chars().any(char::is_whitespace)
    {
        return true;
    }
    let upper = key.to_ascii_uppercase();
    if upper.starts_with("LD_") || upper.starts_with("DYLD_") {
        return true;
    }
    matches!(
        upper.as_str(),
        "PATH"
            | "ENV"
            | "BASH_ENV"
            | "IFS"
            | "SHELLOPTS"
            | "PS4"
            | "DEMO_LISTEN"
            | "DEMO_DB_PATH"
            | "CRUCIBLE_EGRESS_FENCED"
    )
}

fn validate_env(env: &BTreeMap<String, String>) -> Result<(), String> {
    for (k, v) in env {
        if is_forbidden_env_key(k) {
            return Err(format!("environment variable '{k}' is forbidden via control API"));
        }
        if v.contains('\0') {
            return Err(format!("environment variable '{k}' contains NUL byte"));
        }
    }
    Ok(())
}

fn validate_binary_path(
    binary: Option<&Path>,
    allowed_dir: Option<&Path>,
) -> Result<Option<PathBuf>, (StatusCode, Json<Value>)> {
    let Some(path) = binary else {
        return Ok(None);
    };
    let Some(allowed_dir) = allowed_dir else {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": "custom binary paths over HTTP are disabled unless --allowed-binary-dir is configured"
            })),
        ));
    };

    let canonical_root = std::fs::canonicalize(allowed_dir).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("invalid allowed_binary_dir: {e}") })),
        )
    })?;
    let canonical_bin = std::fs::canonicalize(path).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("binary path not accessible: {e}") })),
        )
    })?;
    if !canonical_bin.starts_with(&canonical_root) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "binary path escapes allowed_binary_dir" })),
        ));
    }
    let meta = std::fs::metadata(&canonical_bin).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("failed to stat binary: {e}") })),
        )
    })?;
    if !meta.is_file() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "binary path must be a regular file" })),
        ));
    }
    if meta.len() > MAX_BINARY_FILE_BYTES {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(json!({ "error": "binary exceeds 256 MiB size limit" })),
        ));
    }
    Ok(Some(canonical_bin))
}

async fn post_propose<B: VirtaxBackend + 'static>(
    State(state): State<Arc<ApiState<B>>>,
    headers: HeaderMap,
    Json(req): Json<ProposeRequest>,
) -> (StatusCode, Json<Value>) {
    if let Err(resp) = verify_auth(&headers, state.config.auth_token.as_deref()) {
        return resp;
    }
    if let Err(msg) = validate_candidate_name(&req.candidate_name) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": msg })));
    }
    if let Err(msg) = validate_env(&req.env) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": msg })));
    }
    if let Some(args) = &req.args
        && args.iter().any(|a| a.contains('\0'))
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "args must not contain NUL bytes" })),
        );
    }

    let validated_binary = match validate_binary_path(
        req.binary.as_deref(),
        state.config.allowed_binary_dir.as_deref(),
    ) {
        Ok(b) => b,
        Err(resp) => return resp,
    };

    let Some(guard) = state.control.try_acquire_promotion() else {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": "another promotion cycle is already in progress" })),
        );
    };
    if state.control.has_active_candidate().await {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": "an active candidate VM already exists; POST /rollback first" })),
        );
    }

    let patch = ExecSpec::RestartService {
        binary: validated_binary,
        args: req.args.clone(),
        env: req.env.clone(),
    };
    let shadow_timeout = Duration::from_secs(req.shadow_timeout_secs.unwrap_or(60).clamp(1, 3600));
    let canary_settle = Duration::from_millis(req.canary_settle_ms.unwrap_or(500).clamp(10, 60_000));

    if !req.auto_promote {
        let ctrl = Arc::clone(&state.control);
        let name = req.candidate_name.clone();
        // Run inside a spawned task so an HTTP client disconnect never drops the lifecycle midway.
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let _guard = guard;
            let res = ctrl.propose_candidate(&name, patch).await;
            let _ = tx.send(res);
        });
        return match rx.await {
            Ok(Ok(run)) => (
                StatusCode::OK,
                Json(json!({
                    "candidate": run.candidate,
                    "source_point": run.source_point,
                    "point_capture_ms": run.point_capture_ms,
                    "cow_fork_ms": run.cow_fork_ms,
                    "patch_ms": run.patch_ms,
                })),
            ),
            Ok(Err(err)) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": err.to_string() })),
            ),
            Err(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "propose task terminated unexpectedly" })),
            ),
        };
    }

    let name = req.candidate_name.clone();
    let ctrl = Arc::clone(&state.control);

    if req.wait {
        // Spawn detached task so client disconnect cannot orphan VMs or leave routing stuck.
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let _guard = guard;
            let outcome = ctrl
                .run_promotion_cycle(&name, patch, shadow_timeout, canary_settle)
                .await;
            let _ = tx.send(outcome);
        });
        return match rx.await {
            Ok(Ok(out @ PromotionOutcome::Promoted { .. })) => (StatusCode::OK, Json(json!(out))),
            Ok(Ok(out @ PromotionOutcome::RolledBack { .. })) => (StatusCode::OK, Json(json!(out))),
            Ok(Err(err)) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": err.to_string() })),
            ),
            Err(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "promotion task terminated unexpectedly" })),
            ),
        };
    }

    tokio::spawn(async move {
        let _guard = guard;
        if let Err(err) = ctrl
            .run_promotion_cycle(&name, patch, shadow_timeout, canary_settle)
            .await
        {
            tracing::error!(candidate = %name, %err, "background promotion cycle failed");
        }
    });

    (
        StatusCode::ACCEPTED,
        Json(json!(ProposeAccepted {
            accepted: true,
            candidate_name: req.candidate_name,
        })),
    )
}

async fn post_rollback<B: VirtaxBackend + 'static>(
    State(state): State<Arc<ApiState<B>>>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    if let Err(resp) = verify_auth(&headers, state.config.auth_token.as_deref()) {
        return resp;
    }
    match state.control.rollback_active().await {
        Ok(rolled_back) => (
            StatusCode::OK,
            Json(json!(RollbackResponse { rolled_back })),
        ),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": err.to_string() })),
        ),
    }
}

async fn get_events<B: VirtaxBackend + 'static>(
    State(state): State<Arc<ApiState<B>>>,
    headers: HeaderMap,
) -> Result<Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>>, (StatusCode, Json<Value>)>
{
    verify_auth(&headers, state.config.auth_token.as_deref())?;
    let mut rx = state.control.subscribe_control_events();
    let mut shutdown = state.config.shutdown.clone();
    let (tx, stream_rx) = mpsc::channel::<Result<Event, Infallible>>(64);

    tokio::spawn(async move {
        loop {
            let next_evt = match shutdown.as_mut() {
                Some(sd) => {
                    if *sd.borrow() {
                        break;
                    }
                    tokio::select! {
                        _ = tx.closed() => break,
                        _ = sd.wait_for(|v| *v) => break,
                        res = rx.recv() => res,
                    }
                }
                None => {
                    tokio::select! {
                        _ = tx.closed() => break,
                        res = rx.recv() => res,
                    }
                }
            };

            match next_evt {
                Ok(evt) => {
                    let payload = serde_json::to_string(&evt).unwrap_or_else(|_| "{}".to_string());
                    if tx
                        .send(Ok(Event::default().event("control").data(payload)))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    Ok(Sse::new(ReceiverStream::new(stream_rx)).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(10))
            .text("keep-alive"),
    ))
}
