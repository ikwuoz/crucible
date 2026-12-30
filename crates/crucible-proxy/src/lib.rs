use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use crucible_oracle::{DiffOracle, FailureTrace, RequestMeta, ResponseSample};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{Mutex, broadcast, mpsc};
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum ProxyError {
    #[error("failed to build http client: {0}")]
    ClientBuild(#[from] reqwest::Error),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RouteMode {
    IncumbentOnly,
    ShadowMirror { candidate_url: String },
    Canary { candidate_url: String, weight_pct: u8 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingState {
    pub incumbent_url: String,
    pub mode: RouteMode,
}

#[derive(Debug, Clone)]
pub struct ProxyConfig {
    /// Bounded queue capacity for async shadow mirroring. When full, new mirror jobs are dropped
    /// rather than blocking live client traffic.
    pub shadow_queue_capacity: usize,
    /// Number of background shadow workers. Defaults to `1` for strict FIFO replay so stateful
    /// writes (`POST /transfer` followed by `GET /balance/...`) execute in order on the candidate.
    pub shadow_workers: usize,
    pub incumbent_timeout: Duration,
    pub candidate_timeout: Duration,
    pub max_body_bytes: usize,
    pub event_channel_capacity: usize,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            shadow_queue_capacity: 256,
            shadow_workers: 1,
            incumbent_timeout: Duration::from_secs(10),
            candidate_timeout: Duration::from_secs(2),
            max_body_bytes: 10 * 1024 * 1024,
            event_channel_capacity: 512,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ProxyEvent {
    ShadowPassed {
        req_id: String,
        method: String,
        path: String,
        incumbent_latency_ms: u64,
        candidate_latency_ms: u64,
    },
    ShadowFailed(FailureTrace),
    CanaryError {
        req_id: String,
        method: String,
        path: String,
        status: Option<u16>,
        reason: String,
    },
}

#[derive(Debug, Default)]
struct ProxyMetricsInner {
    total_requests: AtomicU64,
    incumbent_requests: AtomicU64,
    incumbent_errors: AtomicU64,
    shadow_dispatched: AtomicU64,
    shadow_dropped: AtomicU64,
    shadow_passed: AtomicU64,
    shadow_failed: AtomicU64,
    canary_incumbent_requests: AtomicU64,
    canary_candidate_requests: AtomicU64,
    canary_candidate_errors: AtomicU64,
    canary_seq: AtomicU64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProxyMetricsSnapshot {
    pub total_requests: u64,
    pub incumbent_requests: u64,
    pub incumbent_errors: u64,
    pub shadow_dispatched: u64,
    pub shadow_dropped: u64,
    pub shadow_passed: u64,
    pub shadow_failed: u64,
    pub canary_incumbent_requests: u64,
    pub canary_candidate_requests: u64,
    pub canary_candidate_errors: u64,
}

struct ShadowJob {
    req_id: String,
    method: Method,
    path_and_query: String,
    headers: HeaderMap,
    body: Bytes,
    candidate_url: String,
    client: reqwest::Client,
    incumbent_sample: ResponseSample,
}

struct ActiveRouting {
    state: RoutingState,
    client: reqwest::Client,
}

struct ProxyInner {
    routing: ArcSwap<ActiveRouting>,
    fallback_client: reqwest::Client,
    oracle: Arc<DiffOracle>,
    config: ProxyConfig,
    metrics: ProxyMetricsInner,
    shadow_tx: mpsc::Sender<ShadowJob>,
    events_tx: broadcast::Sender<ProxyEvent>,
}

#[derive(Clone)]
pub struct CrucibleProxy {
    inner: Arc<ProxyInner>,
}

impl CrucibleProxy {
    fn build_http_client() -> Result<reqwest::Client, ProxyError> {
        Ok(reqwest::Client::builder()
            .pool_max_idle_per_host(32)
            .build()?)
    }

    pub fn new(
        initial_routing: RoutingState,
        oracle: DiffOracle,
        config: ProxyConfig,
    ) -> Result<Self, ProxyError> {
        let client = Self::build_http_client()?;
        let (shadow_tx, shadow_rx) = mpsc::channel(config.shadow_queue_capacity.max(1));
        let (events_tx, _) = broadcast::channel(config.event_channel_capacity.max(16));

        let inner = Arc::new(ProxyInner {
            routing: ArcSwap::from_pointee(ActiveRouting {
                state: initial_routing,
                client: client.clone(),
            }),
            fallback_client: client,
            oracle: Arc::new(oracle),
            config: config.clone(),
            metrics: ProxyMetricsInner::default(),
            shadow_tx,
            events_tx,
        });

        let workers = config.shadow_workers.max(1);
        if workers == 1 {
            let worker_inner = Arc::clone(&inner);
            tokio::spawn(async move {
                run_single_shadow_worker(worker_inner, shadow_rx).await;
            });
        } else {
            let shared_rx = Arc::new(Mutex::new(shadow_rx));
            for _ in 0..workers {
                let worker_inner = Arc::clone(&inner);
                let rx = Arc::clone(&shared_rx);
                tokio::spawn(async move {
                    loop {
                        let job = {
                            let mut guard = rx.lock().await;
                            guard.recv().await
                        };
                        match job {
                            Some(job) => process_shadow_job(&worker_inner, job).await,
                            None => break,
                        }
                    }
                });
            }
        }

        Ok(Self { inner })
    }

    pub fn router(&self) -> Router {
        Router::new()
            .fallback(proxy_handler)
            .with_state(Arc::clone(&self.inner))
    }

    pub fn swap_routing(&self, new_state: RoutingState) {
        tracing::info!(
            incumbent = %new_state.incumbent_url,
            mode = ?new_state.mode,
            "swapped proxy routing state"
        );
        // Use a fresh HTTP client pool on every route transition so recycled VM IPs
        // (e.g., a new Virtax fork reusing a destroyed candidate's cluster IP) never inherit
        // stale keep-alive TCP sockets from the previous VM.
        let client =
            Self::build_http_client().unwrap_or_else(|_| self.inner.fallback_client.clone());
        self.inner.routing.store(Arc::new(ActiveRouting {
            state: new_state,
            client,
        }));
    }

    pub fn routing_state(&self) -> Arc<RoutingState> {
        Arc::new(self.inner.routing.load_full().state.clone())
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<ProxyEvent> {
        self.inner.events_tx.subscribe()
    }

    pub fn metrics(&self) -> ProxyMetricsSnapshot {
        let m = &self.inner.metrics;
        ProxyMetricsSnapshot {
            total_requests: m.total_requests.load(Ordering::Relaxed),
            incumbent_requests: m.incumbent_requests.load(Ordering::Relaxed),
            incumbent_errors: m.incumbent_errors.load(Ordering::Relaxed),
            shadow_dispatched: m.shadow_dispatched.load(Ordering::Relaxed),
            shadow_dropped: m.shadow_dropped.load(Ordering::Relaxed),
            shadow_passed: m.shadow_passed.load(Ordering::Relaxed),
            shadow_failed: m.shadow_failed.load(Ordering::Relaxed),
            canary_incumbent_requests: m.canary_incumbent_requests.load(Ordering::Relaxed),
            canary_candidate_requests: m.canary_candidate_requests.load(Ordering::Relaxed),
            canary_candidate_errors: m.canary_candidate_errors.load(Ordering::Relaxed),
        }
    }
}

async fn run_single_shadow_worker(inner: Arc<ProxyInner>, mut rx: mpsc::Receiver<ShadowJob>) {
    while let Some(job) = rx.recv().await {
        process_shadow_job(&inner, job).await;
    }
}

async fn process_shadow_job(inner: &ProxyInner, job: ShadowJob) {
    let req_body_str = if job.body.is_empty() {
        None
    } else {
        Some(String::from_utf8_lossy(&job.body).into_owned())
    };
    let meta = RequestMeta::new(
        job.req_id.clone(),
        job.method.as_str(),
        job.path_and_query.clone(),
        req_body_str,
    );

    match forward_upstream(
        &job.client,
        &job.candidate_url,
        &job.method,
        &job.path_and_query,
        &job.headers,
        job.body,
        inner.config.candidate_timeout,
    )
    .await
    {
        Ok((cand_sample, _headers)) => {
            match inner
                .oracle
                .compare_pair(&meta, &job.incumbent_sample, &cand_sample)
            {
                Ok(()) => {
                    inner.metrics.shadow_passed.fetch_add(1, Ordering::Relaxed);
                    tracing::debug!(
                        req_id = %job.req_id,
                        diff_status = "pass",
                        incumbent_ms = job.incumbent_sample.latency_ms,
                        candidate_ms = cand_sample.latency_ms,
                        "shadow comparison passed"
                    );
                    let _ = inner.events_tx.send(ProxyEvent::ShadowPassed {
                        req_id: job.req_id,
                        method: job.method.to_string(),
                        path: job.path_and_query,
                        incumbent_latency_ms: job.incumbent_sample.latency_ms,
                        candidate_latency_ms: cand_sample.latency_ms,
                    });
                }
                Err(trace) => {
                    inner.metrics.shadow_failed.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        req_id = %job.req_id,
                        diff_status = "fail",
                        kind = ?trace.kind,
                        reason = %trace.reason,
                        "shadow comparison failed"
                    );
                    let _ = inner.events_tx.send(ProxyEvent::ShadowFailed(trace));
                }
            }
        }
        Err(err) => {
            inner.metrics.shadow_failed.fetch_add(1, Ordering::Relaxed);
            let trace = inner
                .oracle
                .transport_failure(&meta, &job.incumbent_sample, err);
            tracing::warn!(
                req_id = %job.req_id,
                diff_status = "transport_error",
                reason = %trace.reason,
                "shadow candidate transport error"
            );
            let _ = inner.events_tx.send(ProxyEvent::ShadowFailed(trace));
        }
    }
}

async fn proxy_handler(State(inner): State<Arc<ProxyInner>>, req: Request) -> Response {
    inner.metrics.total_requests.fetch_add(1, Ordering::Relaxed);
    let req_id = Uuid::new_v4().to_string();

    let (parts, body) = req.into_parts();
    let method = parts.method;
    let path_and_query = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());
    let headers = parts.headers;

    let body_bytes = match to_bytes(body, inner.config.max_body_bytes).await {
        Ok(b) => b,
        Err(err) => {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("request body exceeded limit: {err}"),
            )
                .into_response();
        }
    };

    let active = inner.routing.load_full();
    let routing = &active.state;
    let client = &active.client;
    match &routing.mode {
        RouteMode::IncumbentOnly => {
            inner
                .metrics
                .incumbent_requests
                .fetch_add(1, Ordering::Relaxed);
            serve_from_target(
                &inner,
                client,
                &routing.incumbent_url,
                &method,
                &path_and_query,
                &headers,
                body_bytes,
                inner.config.incumbent_timeout,
                false,
                &req_id,
            )
            .await
        }
        RouteMode::ShadowMirror { candidate_url } => {
            inner
                .metrics
                .incumbent_requests
                .fetch_add(1, Ordering::Relaxed);

            match forward_upstream(
                client,
                &routing.incumbent_url,
                &method,
                &path_and_query,
                &headers,
                body_bytes.clone(),
                inner.config.incumbent_timeout,
            )
            .await
            {
                Ok((inc_sample, inc_headers)) => {
                    let job = ShadowJob {
                        req_id: req_id.clone(),
                        method: method.clone(),
                        path_and_query: path_and_query.clone(),
                        headers,
                        body: body_bytes,
                        candidate_url: candidate_url.clone(),
                        client: client.clone(),
                        incumbent_sample: inc_sample.clone(),
                    };

                    // Never block the live client response waiting on shadow workers.
                    match inner.shadow_tx.try_send(job) {
                        Ok(()) => {
                            inner
                                .metrics
                                .shadow_dispatched
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        Err(_) => {
                            inner.metrics.shadow_dropped.fetch_add(1, Ordering::Relaxed);
                            tracing::warn!(%req_id, "shadow queue full; dropped mirror job");
                        }
                    }

                    build_client_response(inc_sample, inc_headers)
                }
                Err(err) => {
                    inner
                        .metrics
                        .incumbent_errors
                        .fetch_add(1, Ordering::Relaxed);
                    (StatusCode::BAD_GATEWAY, format!("incumbent error: {err}")).into_response()
                }
            }
        }
        RouteMode::Canary {
            candidate_url,
            weight_pct,
        } => {
            let seq = inner.metrics.canary_seq.fetch_add(1, Ordering::Relaxed);
            let weight = (*weight_pct).min(100) as u64;
            let route_to_candidate = (seq % 100) < weight;

            if route_to_candidate {
                inner
                    .metrics
                    .canary_candidate_requests
                    .fetch_add(1, Ordering::Relaxed);
                serve_from_target(
                    &inner,
                    client,
                    candidate_url,
                    &method,
                    &path_and_query,
                    &headers,
                    body_bytes,
                    inner.config.incumbent_timeout,
                    true,
                    &req_id,
                )
                .await
            } else {
                inner
                    .metrics
                    .canary_incumbent_requests
                    .fetch_add(1, Ordering::Relaxed);
                inner
                    .metrics
                    .incumbent_requests
                    .fetch_add(1, Ordering::Relaxed);
                serve_from_target(
                    &inner,
                    client,
                    &routing.incumbent_url,
                    &method,
                    &path_and_query,
                    &headers,
                    body_bytes,
                    inner.config.incumbent_timeout,
                    false,
                    &req_id,
                )
                .await
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve_from_target(
    inner: &ProxyInner,
    client: &reqwest::Client,
    target_url: &str,
    method: &Method,
    path_and_query: &str,
    headers: &HeaderMap,
    body: Bytes,
    timeout: Duration,
    is_canary_candidate: bool,
    req_id: &str,
) -> Response {
    match forward_upstream(
        client,
        target_url,
        method,
        path_and_query,
        headers,
        body,
        timeout,
    )
    .await
    {
        Ok((sample, resp_headers)) => {
            if is_canary_candidate && sample.status >= 500 {
                inner
                    .metrics
                    .canary_candidate_errors
                    .fetch_add(1, Ordering::Relaxed);
                let _ = inner.events_tx.send(ProxyEvent::CanaryError {
                    req_id: req_id.to_string(),
                    method: method.to_string(),
                    path: path_and_query.to_string(),
                    status: Some(sample.status),
                    reason: format!("canary candidate returned status {}", sample.status),
                });
            }
            build_client_response(sample, resp_headers)
        }
        Err(err) => {
            if is_canary_candidate {
                inner
                    .metrics
                    .canary_candidate_errors
                    .fetch_add(1, Ordering::Relaxed);
                let _ = inner.events_tx.send(ProxyEvent::CanaryError {
                    req_id: req_id.to_string(),
                    method: method.to_string(),
                    path: path_and_query.to_string(),
                    status: None,
                    reason: err.clone(),
                });
            } else {
                inner
                    .metrics
                    .incumbent_errors
                    .fetch_add(1, Ordering::Relaxed);
            }
            (StatusCode::BAD_GATEWAY, format!("upstream error: {err}")).into_response()
        }
    }
}

async fn forward_upstream(
    client: &reqwest::Client,
    base_url: &str,
    method: &Method,
    path_and_query: &str,
    headers: &HeaderMap,
    body: Bytes,
    timeout: Duration,
) -> Result<(ResponseSample, HeaderMap), String> {
    let url = format!("{}{}", base_url.trim_end_matches('/'), path_and_query);
    let mut builder = client
        .request(method.clone(), &url)
        .timeout(timeout)
        .body(body);

    for (name, val) in headers {
        if is_hop_by_hop_request_header(name) {
            continue;
        }
        builder = builder.header(name, val);
    }

    let start = Instant::now();
    let resp = builder.send().await.map_err(|e| e.to_string())?;
    let status = resp.status().as_u16();
    let resp_headers = resp.headers().clone();
    let resp_body = resp.bytes().await.map_err(|e| e.to_string())?;
    let latency_ms = start.elapsed().as_millis() as u64;

    Ok((
        ResponseSample {
            status,
            body: resp_body.to_vec(),
            latency_ms,
        },
        resp_headers,
    ))
}

fn build_client_response(sample: ResponseSample, upstream_headers: HeaderMap) -> Response {
    let status = StatusCode::from_u16(sample.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut resp = Response::builder().status(status);
    if let Some(headers) = resp.headers_mut() {
        for (name, val) in &upstream_headers {
            if is_hop_by_hop_response_header(name) {
                continue;
            }
            if let Ok(v) = HeaderValue::from_bytes(val.as_bytes()) {
                headers.append(name.clone(), v);
            }
        }
    }
    resp.body(Body::from(sample.body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn is_hop_by_hop_request_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "host" | "connection" | "keep-alive" | "transfer-encoding" | "content-length" | "te"
    )
}

fn is_hop_by_hop_response_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "connection" | "keep-alive" | "transfer-encoding" | "content-length" | "te"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;
    use crucible_oracle::{FailureKind, OracleConfig};
    use tokio::net::TcpListener;

    async fn spawn_server(router: Router) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn shadow_mode_never_blocks_live_client_on_hung_candidate() {
        let incumbent_url = spawn_server(Router::new().route(
            "/ping",
            get(|| async { (StatusCode::OK, r#"{"ok":true}"#) }),
        ))
        .await;

        let hung_candidate_url = spawn_server(Router::new().route(
            "/ping",
            get(|| async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                (StatusCode::OK, r#"{"ok":true}"#)
            }),
        ))
        .await;

        let proxy = CrucibleProxy::new(
            RoutingState {
                incumbent_url,
                mode: RouteMode::ShadowMirror {
                    candidate_url: hung_candidate_url,
                },
            },
            DiffOracle::new(OracleConfig::default()),
            ProxyConfig {
                candidate_timeout: Duration::from_millis(120),
                ..Default::default()
            },
        )
        .unwrap();

        let mut events = proxy.subscribe_events();
        let proxy_url = spawn_server(proxy.router()).await;

        let client = reqwest::Client::new();
        let start = Instant::now();
        let resp = client
            .get(format!("{proxy_url}/ping"))
            .send()
            .await
            .unwrap();
        let elapsed = start.elapsed();

        assert_eq!(resp.status(), StatusCode::OK);
        assert!(
            elapsed < Duration::from_millis(100),
            "live client should not wait for hung candidate, took {elapsed:?}"
        );

        let evt = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        match evt {
            ProxyEvent::ShadowFailed(trace) => {
                assert_eq!(trace.kind, FailureKind::CandidateTransportError);
            }
            other => panic!("expected ShadowFailed transport error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn canary_splits_traffic_deterministically_and_emits_error_on_5xx() {
        let incumbent_url = spawn_server(Router::new().route(
            "/who",
            get(|| async { (StatusCode::OK, "incumbent") }),
        ))
        .await;
        let candidate_url = spawn_server(Router::new().route(
            "/who",
            get(|| async { (StatusCode::OK, "candidate") }),
        ))
        .await;
        let failing_candidate_url = spawn_server(Router::new().route(
            "/who",
            get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") }),
        ))
        .await;

        let proxy = CrucibleProxy::new(
            RoutingState {
                incumbent_url: incumbent_url.clone(),
                mode: RouteMode::Canary {
                    candidate_url,
                    weight_pct: 20,
                },
            },
            DiffOracle::new(OracleConfig::default()),
            ProxyConfig::default(),
        )
        .unwrap();

        let proxy_url = spawn_server(proxy.router()).await;
        let client = reqwest::Client::new();

        let mut cand_hits = 0usize;
        let mut inc_hits = 0usize;
        for _ in 0..20 {
            let text = client
                .get(format!("{proxy_url}/who"))
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            if text == "candidate" {
                cand_hits += 1;
            } else {
                inc_hits += 1;
            }
        }
        assert_eq!(cand_hits, 20); // seq 0..20 all < 20
        assert_eq!(inc_hits, 0);

        for _ in 0..80 {
            let text = client
                .get(format!("{proxy_url}/who"))
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            if text == "candidate" {
                cand_hits += 1;
            } else {
                inc_hits += 1;
            }
        }
        assert_eq!(cand_hits, 20);
        assert_eq!(inc_hits, 80);

        // Now switch to failing candidate at 100% and confirm CanaryError event is emitted.
        let mut events = proxy.subscribe_events();
        proxy.swap_routing(RoutingState {
            incumbent_url,
            mode: RouteMode::Canary {
                candidate_url: failing_candidate_url,
                weight_pct: 100,
            },
        });
        let resp = client.get(format!("{proxy_url}/who")).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);

        let evt = tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            evt,
            ProxyEvent::CanaryError {
                status: Some(500),
                ..
            }
        ));
    }
}
