use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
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
use tokio::sync::{Mutex, Notify, OwnedRwLockWriteGuard, RwLock, broadcast, mpsc, oneshot};
use uuid::Uuid;

const CAPTURE_NONE: u8 = 0;
const CAPTURE_SNAPSHOTTING: u8 = 1;
const CAPTURE_JOURNALING: u8 = 2;
const MAX_CATCHUP_JOURNAL: usize = 1024;
const PRE_DRAIN_QUEUE_TARGET: usize = 8;
const MAX_LOCKED_DRAIN_MS: u64 = 500;
const MAX_META_BODY_BYTES: usize = 4096;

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
    /// Maximum aggregate buffered request+response bytes allowed in the async shadow queue.
    pub max_shadow_queue_bytes: usize,
    /// Maximum aggregate buffered request+response bytes allowed in the post-snapshot catch-up journal.
    pub max_journal_bytes: usize,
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
            max_shadow_queue_bytes: 64 * 1024 * 1024,
            max_journal_bytes: 64 * 1024 * 1024,
            event_channel_capacity: 512,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ProxyEvent {
    ShadowPassed {
        epoch: u64,
        req_id: String,
        method: String,
        path: String,
        incumbent_latency_ms: u64,
        candidate_latency_ms: u64,
    },
    ShadowFailed {
        epoch: u64,
        trace: FailureTrace,
    },
    CanaryError {
        epoch: u64,
        req_id: String,
        method: String,
        path: String,
        status: Option<u16>,
        reason: String,
    },
}

impl ProxyEvent {
    pub fn epoch(&self) -> u64 {
        match self {
            Self::ShadowPassed { epoch, .. }
            | Self::ShadowFailed { epoch, .. }
            | Self::CanaryError { epoch, .. } => *epoch,
        }
    }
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

enum ShadowJob {
    Compare {
        epoch: u64,
        req_id: String,
        method: Method,
        path_and_query: String,
        headers: HeaderMap,
        body: Bytes,
        candidate_url: String,
        client: reqwest::Client,
        incumbent_sample: ResponseSample,
    },
    /// Replays a mutating request onto the candidate (either post-snapshot catch-up or a partial
    /// canary single-writer sync) so candidate state stays in lockstep with incumbent.
    StateSyncReplay {
        epoch: u64,
        req_id: String,
        method: Method,
        path_and_query: String,
        headers: HeaderMap,
        body: Bytes,
        candidate_url: String,
        client: reqwest::Client,
        incumbent_sample: ResponseSample,
        /// When true, emit `ShadowFailed` on transport error / 5xx / status mismatch; when false
        /// (partial Canary write mirror), emit `CanaryError`.
        is_shadow_phase: bool,
    },
}

impl ShadowJob {
    fn epoch(&self) -> u64 {
        match self {
            Self::Compare { epoch, .. } | Self::StateSyncReplay { epoch, .. } => *epoch,
        }
    }

    fn buffered_bytes(&self) -> usize {
        match self {
            Self::Compare {
                body,
                incumbent_sample,
                ..
            }
            | Self::StateSyncReplay {
                body,
                incumbent_sample,
                ..
            } => body.len().saturating_add(incumbent_sample.body.len()),
        }
    }
}

struct JournalEntry {
    req_id: String,
    method: Method,
    path_and_query: String,
    headers: HeaderMap,
    body: Bytes,
    incumbent_sample: ResponseSample,
}

impl JournalEntry {
    fn buffered_bytes(&self) -> usize {
        self.body
            .len()
            .saturating_add(self.incumbent_sample.body.len())
    }
}

struct ActiveRouting {
    epoch: u64,
    state: RoutingState,
    client: reqwest::Client,
    incumbent_inflight: AtomicUsize,
    incumbent_drained: Notify,
}

impl ActiveRouting {
    fn new(epoch: u64, state: RoutingState, client: reqwest::Client) -> Self {
        Self {
            epoch,
            state,
            client,
            incumbent_inflight: AtomicUsize::new(0),
            incumbent_drained: Notify::new(),
        }
    }

    async fn wait_incumbent_drained(&self, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        while self.incumbent_inflight.load(Ordering::Acquire) > 0 {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let notified = self.incumbent_drained.notified();
            if self.incumbent_inflight.load(Ordering::Acquire) == 0 {
                break;
            }
            let _ = tokio::time::timeout(remaining, notified).await;
        }
    }
}

/// Handle to the retired routing generation returned by `drain_and_swap_routing`, allowing the
/// caller to await completion of in-flight requests on the old incumbent without being blocked by
/// new requests arriving on the promoted incumbent.
pub struct RetiredRouting {
    active: Arc<ActiveRouting>,
}

impl RetiredRouting {
    pub async fn wait_incumbent_drained(&self, timeout: Duration) {
        self.active.wait_incumbent_drained(timeout).await;
    }
}

struct IncumbentInflightGuard {
    active: Arc<ActiveRouting>,
}

impl IncumbentInflightGuard {
    fn enter(active: &Arc<ActiveRouting>) -> Self {
        active.incumbent_inflight.fetch_add(1, Ordering::AcqRel);
        Self {
            active: Arc::clone(active),
        }
    }
}

impl Drop for IncumbentInflightGuard {
    fn drop(&mut self) {
        let prev = self.active.incumbent_inflight.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            self.active.incumbent_drained.notify_waiters();
        }
    }
}

#[derive(Default)]
struct EpochHealth {
    epoch: u64,
    first_shadow_failure: Option<FailureTrace>,
    first_canary_error: Option<String>,
}

struct ProxyInner {
    routing: ArcSwap<ActiveRouting>,
    current_epoch: AtomicU64,
    fallback_client: reqwest::Client,
    oracle: Arc<DiffOracle>,
    config: ProxyConfig,
    metrics: ProxyMetricsInner,
    shadow_tx: mpsc::Sender<ShadowJob>,
    events_tx: broadcast::Sender<ProxyEvent>,
    capture_mode: AtomicU8,
    /// Write-locked briefly during `snapshot_point` or cutover drains so mutating requests pause
    /// across the atomic cut line while read traffic proceeds unblocked.
    snapshot_gate: Arc<RwLock<()>>,
    /// Read-write ordering lock during `Journaling`, `ShadowMirror`, and `Canary`:
    /// reads take a shared read lock (parallel) and mutations take an exclusive write lock so
    /// incumbent visibility order strictly matches FIFO shadow/sync replay order on the candidate.
    rw_order_lock: Arc<RwLock<()>>,
    catchup_journal: Mutex<VecDeque<JournalEntry>>,
    journal_bytes: AtomicUsize,
    journal_overflowed: AtomicBool,
    epoch_health: std::sync::Mutex<EpochHealth>,
    pending_jobs: AtomicUsize,
    shadow_queue_bytes: AtomicUsize,
    jobs_drained: Notify,
}

impl ProxyInner {
    fn next_epoch(&self) -> u64 {
        let next = self.current_epoch.fetch_add(1, Ordering::AcqRel) + 1;
        let mut health = self
            .epoch_health
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *health = EpochHealth {
            epoch: next,
            first_shadow_failure: None,
            first_canary_error: None,
        };
        next
    }

    fn record_shadow_failure(&self, epoch: u64, trace: FailureTrace) {
        if self.current_epoch.load(Ordering::Acquire) != epoch {
            return;
        }
        {
            let mut health = self
                .epoch_health
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if health.epoch == epoch && health.first_shadow_failure.is_none() {
                health.first_shadow_failure = Some(trace.clone());
            }
        }
        self.metrics.shadow_failed.fetch_add(1, Ordering::Relaxed);
        let _ = self
            .events_tx
            .send(ProxyEvent::ShadowFailed { epoch, trace });
    }

    fn record_canary_error(
        &self,
        epoch: u64,
        req_id: String,
        method: String,
        path: String,
        status: Option<u16>,
        reason: String,
    ) {
        if self.current_epoch.load(Ordering::Acquire) != epoch {
            return;
        }
        {
            let mut health = self
                .epoch_health
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if health.epoch == epoch && health.first_canary_error.is_none() {
                health.first_canary_error = Some(reason.clone());
            }
        }
        self.metrics
            .canary_candidate_errors
            .fetch_add(1, Ordering::Relaxed);
        let _ = self.events_tx.send(ProxyEvent::CanaryError {
            epoch,
            req_id,
            method,
            path,
            status,
            reason,
        });
    }

    fn try_reserve_shadow_bytes(&self, bytes: usize) -> bool {
        let limit = self.config.max_shadow_queue_bytes;
        let mut current = self.shadow_queue_bytes.load(Ordering::Acquire);
        loop {
            let Some(next) = current.checked_add(bytes) else {
                return false;
            };
            if next > limit {
                return false;
            }
            match self.shadow_queue_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
    }

    fn release_shadow_bytes(&self, bytes: usize) {
        self.shadow_queue_bytes.fetch_sub(bytes, Ordering::AcqRel);
    }

    fn try_enqueue_shadow(&self, job: ShadowJob) -> bool {
        let bytes = job.buffered_bytes();
        if !self.try_reserve_shadow_bytes(bytes) {
            self.metrics.shadow_dropped.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        self.pending_jobs.fetch_add(1, Ordering::AcqRel);
        match self.shadow_tx.try_send(job) {
            Ok(()) => {
                self.metrics
                    .shadow_dispatched
                    .fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(_) => {
                self.release_shadow_bytes(bytes);
                let prev = self.pending_jobs.fetch_sub(1, Ordering::AcqRel);
                if prev == 1 {
                    self.jobs_drained.notify_waiters();
                }
                self.metrics.shadow_dropped.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }
}

/// Guard holding the drained proxy write/order locks after confirming zero pending shadow/sync
/// jobs and zero epoch failures, so the caller can safely lift the candidate's eBPF egress fence
/// *after* all shadow traffic has drained and *before* committing the new routing state.
pub struct DrainedTransition<'a> {
    inner: &'a ProxyInner,
    _gate: tokio::sync::RwLockWriteGuard<'a, ()>,
    _order: tokio::sync::RwLockWriteGuard<'a, ()>,
}

impl<'a> DrainedTransition<'a> {
    pub fn commit(
        self,
        new_state: RoutingState,
    ) -> (u64, broadcast::Receiver<ProxyEvent>, RetiredRouting) {
        let events = self.inner.events_tx.subscribe();
        let next_epoch = self.inner.next_epoch();
        tracing::info!(
            epoch = next_epoch,
            incumbent = %new_state.incumbent_url,
            mode = ?new_state.mode,
            "swapped proxy routing state after drain"
        );
        let client = CrucibleProxy::build_http_client()
            .unwrap_or_else(|_| self.inner.fallback_client.clone());
        let retired = self
            .inner
            .routing
            .swap(Arc::new(ActiveRouting::new(next_epoch, new_state, client)));
        (next_epoch, events, RetiredRouting { active: retired })
    }
}

/// RAII guard for the brief mutation barrier around `snapshot_point` and the subsequent catch-up
/// journal while the CoW fork is booting and patching. Dropping without committing automatically
/// aborts capture and releases the barrier so live traffic can never deadlock.
pub struct ForkCaptureGuard {
    inner: Arc<ProxyInner>,
    snapshot_write_guard: Option<OwnedRwLockWriteGuard<()>>,
    committed: bool,
}

impl ForkCaptureGuard {
    /// Releases the snapshot mutation barrier and begins journaling mutating requests until
    /// `commit_shadow_mirror` is called.
    pub fn start_journal(&mut self) {
        self.inner
            .capture_mode
            .store(CAPTURE_JOURNALING, Ordering::Release);
        self.snapshot_write_guard.take();
    }

    /// Atomically drains all journaled post-snapshot mutations into the FIFO shadow worker queue
    /// (non-blocking — never stalls live writes on a full queue) and switches the proxy into
    /// `ShadowMirror` mode for `candidate_url`.
    /// Returns `(epoch, replayed_count, events_receiver)` subscribed *before* routing swaps.
    pub async fn commit_shadow_mirror(
        mut self,
        incumbent_url: String,
        candidate_url: String,
    ) -> Result<(u64, usize, broadcast::Receiver<ProxyEvent>), String> {
        // Ensure snapshot barrier is released before acquiring rw_order_lock (strict lock order).
        self.snapshot_write_guard.take();

        let _order = self.inner.rw_order_lock.write().await;
        if self.inner.journal_overflowed.swap(false, Ordering::AcqRel) {
            self.inner.catchup_journal.lock().await.clear();
            self.inner.journal_bytes.store(0, Ordering::Release);
            self.inner
                .capture_mode
                .store(CAPTURE_NONE, Ordering::Release);
            self.committed = true;
            return Err(format!(
                "catch-up write journal exceeded capacity ({MAX_CATCHUP_JOURNAL} entries / {} bytes) during fork/patch",
                self.inner.config.max_journal_bytes
            ));
        }

        let client = CrucibleProxy::build_http_client()
            .unwrap_or_else(|_| self.inner.fallback_client.clone());

        let journal_entries: Vec<JournalEntry> = {
            let mut q = self.inner.catchup_journal.lock().await;
            self.inner.journal_bytes.store(0, Ordering::Release);
            q.drain(..).collect()
        };
        let replayed = journal_entries.len();

        let epoch = self.inner.next_epoch();
        let events = self.inner.events_tx.subscribe();

        for entry in journal_entries {
            let job = ShadowJob::StateSyncReplay {
                epoch,
                req_id: entry.req_id,
                method: entry.method,
                path_and_query: entry.path_and_query,
                headers: entry.headers,
                body: entry.body,
                candidate_url: candidate_url.clone(),
                client: client.clone(),
                incumbent_sample: entry.incumbent_sample,
                is_shadow_phase: true,
            };
            // Never `.await` on shadow_tx while holding `rw_order_lock` so live clients never block.
            if !self.inner.try_enqueue_shadow(job) {
                self.inner.next_epoch();
                self.inner
                    .capture_mode
                    .store(CAPTURE_NONE, Ordering::Release);
                self.committed = true;
                return Err(
                    "shadow queue full while enqueuing catch-up mutations; aborting candidate"
                        .into(),
                );
            }
        }

        let new_state = RoutingState {
            incumbent_url,
            mode: RouteMode::ShadowMirror { candidate_url },
        };
        tracing::info!(
            epoch,
            incumbent = %new_state.incumbent_url,
            mode = ?new_state.mode,
            catchup_replayed = replayed,
            "swapped proxy routing state with catch-up journal"
        );
        self.inner
            .routing
            .store(Arc::new(ActiveRouting::new(epoch, new_state, client)));
        self.inner
            .capture_mode
            .store(CAPTURE_NONE, Ordering::Release);
        self.committed = true;
        Ok((epoch, replayed, events))
    }
}

impl Drop for ForkCaptureGuard {
    fn drop(&mut self) {
        if !self.committed {
            self.inner
                .capture_mode
                .store(CAPTURE_NONE, Ordering::Release);
            self.inner
                .journal_overflowed
                .store(false, Ordering::Release);
            if let Ok(mut q) = self.inner.catchup_journal.try_lock() {
                q.clear();
            }
            self.inner.journal_bytes.store(0, Ordering::Release);
        }
        self.snapshot_write_guard.take();
    }
}

#[derive(Clone)]
pub struct CrucibleProxy {
    inner: Arc<ProxyInner>,
}

impl CrucibleProxy {
    fn build_http_client() -> Result<reqwest::Client, ProxyError> {
        // CRITICAL: Disable automatic HTTP redirects so a fenced shadow candidate cannot bypass
        // Virtax eBPF egress rules by returning 302/307 to external or internal URLs, and so
        // live incumbent 3xx responses pass through faithfully as a true reverse proxy.
        Ok(reqwest::Client::builder()
            .pool_max_idle_per_host(32)
            .redirect(reqwest::redirect::Policy::none())
            .build()?)
    }

    pub fn new(
        initial_routing: RoutingState,
        oracle: DiffOracle,
        config: ProxyConfig,
    ) -> Result<Self, ProxyError> {
        let client = Self::build_http_client()?;
        let queue_cap = config
            .shadow_queue_capacity
            .max(MAX_CATCHUP_JOURNAL + 256);
        let (shadow_tx, shadow_rx) = mpsc::channel(queue_cap);
        let (events_tx, _) = broadcast::channel(config.event_channel_capacity.max(16));

        let inner = Arc::new(ProxyInner {
            routing: ArcSwap::from_pointee(ActiveRouting::new(1, initial_routing, client.clone())),
            current_epoch: AtomicU64::new(1),
            fallback_client: client,
            oracle: Arc::new(oracle),
            config: config.clone(),
            metrics: ProxyMetricsInner::default(),
            shadow_tx,
            events_tx,
            capture_mode: AtomicU8::new(CAPTURE_NONE),
            snapshot_gate: Arc::new(RwLock::new(())),
            rw_order_lock: Arc::new(RwLock::new(())),
            catchup_journal: Mutex::new(VecDeque::new()),
            journal_bytes: AtomicUsize::new(0),
            journal_overflowed: AtomicBool::new(false),
            epoch_health: std::sync::Mutex::new(EpochHealth {
                epoch: 1,
                first_shadow_failure: None,
                first_canary_error: None,
            }),
            pending_jobs: AtomicUsize::new(0),
            shadow_queue_bytes: AtomicUsize::new(0),
            jobs_drained: Notify::new(),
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
                            Some(job) => process_shadow_job_tracked(&worker_inner, job).await,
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

    pub fn current_epoch(&self) -> u64 {
        self.inner.current_epoch.load(Ordering::Acquire)
    }

    /// Atomically swaps routing state, advances the routing epoch (invalidating stale queued
    /// shadow jobs from previous candidates), and creates a fresh HTTP client pool so recycled
    /// Virtax cluster IPs never inherit stale keep-alive sockets.
    pub fn swap_routing(&self, new_state: RoutingState) -> u64 {
        let epoch = self.inner.next_epoch();
        tracing::info!(
            epoch,
            incumbent = %new_state.incumbent_url,
            mode = ?new_state.mode,
            "swapped proxy routing state"
        );
        let client =
            Self::build_http_client().unwrap_or_else(|_| self.inner.fallback_client.clone());
        self.inner
            .routing
            .store(Arc::new(ActiveRouting::new(epoch, new_state, client)));
        epoch
    }

    fn check_epoch_healthy(&self) -> Result<(), String> {
        let current_epoch = self.inner.current_epoch.load(Ordering::Acquire);
        let health = self
            .inner
            .epoch_health
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if health.epoch == current_epoch {
            if let Some(trace) = &health.first_shadow_failure {
                return Err(format!(
                    "aborting routing transition: shadow failure occurred during drain ({})",
                    trace.reason
                ));
            }
            if let Some(reason) = &health.first_canary_error {
                return Err(format!(
                    "aborting routing transition: canary error occurred during drain ({reason})"
                ));
            }
        }
        Ok(())
    }

    /// Pre-drains pending shadow/state-sync jobs *without* blocking live traffic first, then
    /// acquires write/order barriers with a tight sub-second ceiling to finish draining any final
    /// jobs and verifies zero shadow/canary failures occurred. Returns a `DrainedTransition` guard
    /// so the caller can safely lift the candidate's eBPF egress fence *after* all shadow jobs
    /// have finished and *before* committing the new routing state.
    pub async fn begin_drained_transition(
        &self,
        drain_timeout: Duration,
    ) -> Result<DrainedTransition<'_>, String> {
        // Phase 1 (unlocked): Wait for large backlog to shrink to a small residual
        // (`<= PRE_DRAIN_QUEUE_TARGET`) while live incumbent traffic continues unimpeded.
        // Using a small non-zero target avoids livelock under continuous high-RPS load (e.g. `oha`)
        // where new requests arrive faster than the queue can momentarily hit 0 while unlocked.
        let deadline = tokio::time::Instant::now() + drain_timeout;
        while self.inner.pending_jobs.load(Ordering::Acquire) > PRE_DRAIN_QUEUE_TARGET {
            self.check_epoch_healthy()?;
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(format!(
                    "timed out pre-draining {} pending shadow/sync job(s) before routing transition",
                    self.inner.pending_jobs.load(Ordering::Acquire)
                ));
            }
            let notified = self.inner.jobs_drained.notified();
            if self.inner.pending_jobs.load(Ordering::Acquire) <= PRE_DRAIN_QUEUE_TARGET {
                break;
            }
            let _ = tokio::time::timeout(remaining.min(Duration::from_millis(25)), notified).await;
        }
        self.check_epoch_healthy()?;

        // Phase 2 (locked, strictly bounded): Pause new traffic briefly to catch any final
        // in-flight job that entered just before acquiring the barrier.
        let gate = self.inner.snapshot_gate.write().await;
        let order = self.inner.rw_order_lock.write().await;

        let locked_budget = Duration::from_millis(MAX_LOCKED_DRAIN_MS)
            .min(deadline.saturating_duration_since(tokio::time::Instant::now()).max(Duration::from_millis(100)));
        let locked_deadline = tokio::time::Instant::now() + locked_budget;
        while self.inner.pending_jobs.load(Ordering::Acquire) > 0 {
            self.check_epoch_healthy()?;
            let remaining = locked_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(format!(
                    "timed out in locked drain with {} pending shadow/sync job(s) (protecting live latency)",
                    self.inner.pending_jobs.load(Ordering::Acquire)
                ));
            }
            let notified = self.inner.jobs_drained.notified();
            if self.inner.pending_jobs.load(Ordering::Acquire) == 0 {
                break;
            }
            let _ = tokio::time::timeout(remaining.min(Duration::from_millis(25)), notified).await;
        }

        // CRITICAL: Verify no shadow or canary failure occurred during or before the drain before
        // lifting egress or advancing the epoch.
        self.check_epoch_healthy()?;

        Ok(DrainedTransition {
            inner: &self.inner,
            _gate: gate,
            _order: order,
        })
    }

    /// Convenience wrapper around `begin_drained_transition` + `commit`.
    pub async fn drain_and_swap_routing(
        &self,
        new_state: RoutingState,
        drain_timeout: Duration,
    ) -> Result<(u64, broadcast::Receiver<ProxyEvent>, RetiredRouting), String> {
        let transition = self.begin_drained_transition(drain_timeout).await?;
        Ok(transition.commit(new_state))
    }

    pub fn routing_state(&self) -> Arc<RoutingState> {
        Arc::new(self.inner.routing.load_full().state.clone())
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<ProxyEvent> {
        self.inner.events_tx.subscribe()
    }

    pub fn epoch_shadow_failure(&self, epoch: u64) -> Option<FailureTrace> {
        let health = self
            .inner
            .epoch_health
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if health.epoch == epoch {
            health.first_shadow_failure.clone()
        } else {
            None
        }
    }

    pub fn epoch_canary_error(&self, epoch: u64) -> Option<String> {
        let health = self
            .inner
            .epoch_health
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if health.epoch == epoch {
            health.first_canary_error.clone()
        } else {
            None
        }
    }

    /// Acquires the brief mutation barrier before `snapshot_point` so in-flight writes drain and
    /// subsequent mutations are journaled for FIFO replay onto the CoW-forked candidate.
    pub async fn begin_fork_capture(&self) -> ForkCaptureGuard {
        self.inner
            .capture_mode
            .store(CAPTURE_SNAPSHOTTING, Ordering::Release);
        let write_guard = Arc::clone(&self.inner.snapshot_gate).write_owned().await;
        self.inner.catchup_journal.lock().await.clear();
        self.inner.journal_bytes.store(0, Ordering::Release);
        self.inner
            .journal_overflowed
            .store(false, Ordering::Release);
        ForkCaptureGuard {
            inner: Arc::clone(&self.inner),
            snapshot_write_guard: Some(write_guard),
            committed: false,
        }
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
        process_shadow_job_tracked(&inner, job).await;
    }
}

async fn process_shadow_job_tracked(inner: &ProxyInner, job: ShadowJob) {
    let bytes = job.buffered_bytes();
    process_shadow_job(inner, job).await;
    inner.release_shadow_bytes(bytes);
    let prev = inner.pending_jobs.fetch_sub(1, Ordering::AcqRel);
    if prev == 1 || prev == PRE_DRAIN_QUEUE_TARGET + 1 {
        inner.jobs_drained.notify_waiters();
    }
}

fn bounded_meta_body(body: &Bytes) -> Option<String> {
    if body.is_empty() {
        return None;
    }
    let slice = &body[..body.len().min(MAX_META_BODY_BYTES)];
    let mut s = String::from_utf8_lossy(slice).into_owned();
    if body.len() > MAX_META_BODY_BYTES {
        s.push_str("...");
    }
    Some(s)
}

async fn process_shadow_job(inner: &ProxyInner, job: ShadowJob) {
    let job_epoch = job.epoch();
    if inner.current_epoch.load(Ordering::Acquire) != job_epoch {
        tracing::debug!(job_epoch, "dropping stale shadow job from previous epoch");
        return;
    }

    match job {
        ShadowJob::StateSyncReplay {
            epoch,
            req_id,
            method,
            path_and_query,
            headers,
            body,
            candidate_url,
            client,
            incumbent_sample,
            is_shadow_phase,
        } => {
            let req_body_str = bounded_meta_body(&body);
            let meta = RequestMeta::new(
                req_id.clone(),
                method.as_str(),
                path_and_query.clone(),
                req_body_str,
            );
            match forward_upstream(
                &client,
                &candidate_url,
                &method,
                &path_and_query,
                &headers,
                body,
                inner.config.candidate_timeout,
                inner.config.max_body_bytes,
            )
            .await
            {
                Ok((cand_sample, _)) => {
                    if inner.current_epoch.load(Ordering::Acquire) != epoch {
                        return;
                    }
                    if let Err(trace) =
                        inner
                            .oracle
                            .compare_pair(&meta, &incumbent_sample, &cand_sample)
                    {
                        if is_shadow_phase {
                            tracing::warn!(
                                epoch,
                                %req_id,
                                reason = %trace.reason,
                                "catch-up state-sync replay diverged on candidate"
                            );
                            inner.record_shadow_failure(epoch, trace);
                        } else {
                            let reason =
                                format!("canary state-sync write diverged: {}", trace.reason);
                            tracing::warn!(epoch, %req_id, %reason);
                            inner.record_canary_error(
                                epoch,
                                req_id,
                                method.to_string(),
                                path_and_query,
                                Some(cand_sample.status),
                                reason,
                            );
                        }
                    } else {
                        tracing::debug!(
                            epoch,
                            %req_id,
                            %method,
                            path = %path_and_query,
                            status = cand_sample.status,
                            "replayed state-sync mutation onto candidate"
                        );
                    }
                }
                Err(err) => {
                    if inner.current_epoch.load(Ordering::Acquire) != epoch {
                        return;
                    }
                    if is_shadow_phase {
                        let trace = inner
                            .oracle
                            .transport_failure(&meta, &incumbent_sample, err);
                        tracing::warn!(
                            epoch,
                            %req_id,
                            reason = %trace.reason,
                            "catch-up state-sync replay transport error"
                        );
                        inner.record_shadow_failure(epoch, trace);
                    } else {
                        tracing::warn!(epoch, %req_id, %err, "canary state-sync write transport error");
                        inner.record_canary_error(
                            epoch,
                            req_id,
                            method.to_string(),
                            path_and_query,
                            None,
                            format!("canary state-sync write failed: {err}"),
                        );
                    }
                }
            }
        }
        ShadowJob::Compare {
            epoch,
            req_id,
            method,
            path_and_query,
            headers,
            body,
            candidate_url,
            client,
            incumbent_sample,
        } => {
            let req_body_str = bounded_meta_body(&body);
            let meta = RequestMeta::new(
                req_id.clone(),
                method.as_str(),
                path_and_query.clone(),
                req_body_str,
            );

            match forward_upstream(
                &client,
                &candidate_url,
                &method,
                &path_and_query,
                &headers,
                body,
                inner.config.candidate_timeout,
                inner.config.max_body_bytes,
            )
            .await
            {
                Ok((cand_sample, _headers)) => {
                    if inner.current_epoch.load(Ordering::Acquire) != epoch {
                        return;
                    }
                    match inner
                        .oracle
                        .compare_pair(&meta, &incumbent_sample, &cand_sample)
                    {
                        Ok(()) => {
                            inner.metrics.shadow_passed.fetch_add(1, Ordering::Relaxed);
                            tracing::debug!(
                                epoch,
                                %req_id,
                                diff_status = "pass",
                                incumbent_ms = incumbent_sample.latency_ms,
                                candidate_ms = cand_sample.latency_ms,
                                "shadow comparison passed"
                            );
                            let _ = inner.events_tx.send(ProxyEvent::ShadowPassed {
                                epoch,
                                req_id,
                                method: method.to_string(),
                                path: path_and_query,
                                incumbent_latency_ms: incumbent_sample.latency_ms,
                                candidate_latency_ms: cand_sample.latency_ms,
                            });
                        }
                        Err(trace) => {
                            tracing::warn!(
                                epoch,
                                %req_id,
                                diff_status = "fail",
                                kind = ?trace.kind,
                                reason = %trace.reason,
                                "shadow comparison failed"
                            );
                            inner.record_shadow_failure(epoch, trace);
                        }
                    }
                }
                Err(err) => {
                    if inner.current_epoch.load(Ordering::Acquire) != epoch {
                        return;
                    }
                    let trace = inner
                        .oracle
                        .transport_failure(&meta, &incumbent_sample, err);
                    tracing::warn!(
                        epoch,
                        %req_id,
                        diff_status = "transport_error",
                        reason = %trace.reason,
                        "shadow candidate transport error"
                    );
                    inner.record_shadow_failure(epoch, trace);
                }
            }
        }
    }
}

fn is_mutating_method(method: &Method) -> bool {
    !matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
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
    // Reject non-origin-form request targets (e.g., RFC 9110 `OPTIONS *`) at the edge so
    // malformed upstream URLs cannot trigger spurious candidate/incumbent transport errors.
    if !path_and_query.starts_with('/') {
        return (
            StatusCode::BAD_REQUEST,
            "request target must be origin-form starting with '/'",
        )
            .into_response();
    }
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

    let is_mutation = is_mutating_method(&method);
    // Hold owned guards on mutating requests so cancel-safe detached forwarding tasks retain the
    // barriers until the incumbent result is journaled/mirrored onto the candidate.
    let snapshot_read_guard = if is_mutation {
        Some(Arc::clone(&inner.snapshot_gate).read_owned().await)
    } else {
        None
    };

    // Coordinate reads and writes via `rw_order_lock` (reads parallel, mutations exclusive) so
    // incumbent read/write visibility order strictly matches FIFO shadow/sync replay order on the
    // candidate — including across `CAPTURE_JOURNALING -> ShadowMirror` transitions.
    let mut rw_read_guard = None;
    let mut rw_write_guard = None;
    let (capture_mode, active) = loop {
        let cm = inner.capture_mode.load(Ordering::Acquire);
        let act = inner.routing.load_full();
        let need_lock = match &act.state.mode {
            RouteMode::IncumbentOnly => cm == CAPTURE_JOURNALING,
            RouteMode::ShadowMirror { .. } => true,
            RouteMode::Canary { .. } => is_mutation,
        };
        if need_lock && rw_read_guard.is_none() && rw_write_guard.is_none() {
            if is_mutation {
                rw_write_guard = Some(Arc::clone(&inner.rw_order_lock).write_owned().await);
            } else {
                rw_read_guard = Some(Arc::clone(&inner.rw_order_lock).read_owned().await);
            }
            // Reload capture_mode and routing after acquiring the lock so any transition that
            // happened before we acquired it is observed cleanly.
            continue;
        }
        break (cm, act);
    };

    let epoch = active.epoch;
    let routing = &active.state;
    let client = &active.client;

    match &routing.mode {
        RouteMode::IncumbentOnly => {
            inner
                .metrics
                .incumbent_requests
                .fetch_add(1, Ordering::Relaxed);
            let inflight = IncumbentInflightGuard::enter(&active);
            if is_mutation && capture_mode == CAPTURE_JOURNALING {
                // Cancel-safe: run in a detached task so a client disconnect mid-POST cannot skip
                // journaling a write that already committed on the incumbent.
                let inner_c = Arc::clone(&inner);
                let client_c = client.clone();
                let incumbent_url = routing.incumbent_url.clone();
                let (tx, rx) = oneshot::channel();
                tokio::spawn(async move {
                    let _snap = snapshot_read_guard;
                    let _order = rw_write_guard;
                    let _inflight = inflight;
                    let resp = match forward_upstream(
                        &client_c,
                        &incumbent_url,
                        &method,
                        &path_and_query,
                        &headers,
                        body_bytes.clone(),
                        inner_c.config.incumbent_timeout,
                        inner_c.config.max_body_bytes,
                    )
                    .await
                    {
                        Ok((sample, resp_headers)) => {
                            if sample.status < 500 {
                                let entry = JournalEntry {
                                    req_id: req_id.clone(),
                                    method,
                                    path_and_query,
                                    headers,
                                    body: body_bytes,
                                    incumbent_sample: sample.clone(),
                                };
                                let entry_bytes = entry.buffered_bytes();
                                let mut q = inner_c.catchup_journal.lock().await;
                                let cur_bytes = inner_c.journal_bytes.load(Ordering::Acquire);
                                if q.len() >= MAX_CATCHUP_JOURNAL
                                    || cur_bytes.saturating_add(entry_bytes)
                                        > inner_c.config.max_journal_bytes
                                {
                                    inner_c.journal_overflowed.store(true, Ordering::Release);
                                } else {
                                    inner_c.journal_bytes.fetch_add(entry_bytes, Ordering::AcqRel);
                                    q.push_back(entry);
                                }
                            }
                            build_client_response(sample, resp_headers)
                        }
                        Err(err) => {
                            inner_c
                                .metrics
                                .incumbent_errors
                                .fetch_add(1, Ordering::Relaxed);
                            (StatusCode::BAD_GATEWAY, format!("incumbent error: {err}"))
                                .into_response()
                        }
                    };
                    let _ = tx.send(resp);
                });
                rx.await
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
            } else {
                let _snap = snapshot_read_guard;
                let _r = rw_read_guard;
                let _w = rw_write_guard;
                let _inflight = inflight;
                serve_from_target(
                    &inner,
                    epoch,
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
        RouteMode::ShadowMirror { candidate_url } => {
            inner
                .metrics
                .incumbent_requests
                .fetch_add(1, Ordering::Relaxed);
            let inflight = IncumbentInflightGuard::enter(&active);

            if is_mutation {
                // Cancel-safe: run mutating shadow mirror in a detached task so client disconnect
                // cannot drop a committed write from the candidate's FIFO shadow queue.
                let inner_c = Arc::clone(&inner);
                let client_c = client.clone();
                let incumbent_url = routing.incumbent_url.clone();
                let candidate_url = candidate_url.clone();
                let (tx, rx) = oneshot::channel();
                tokio::spawn(async move {
                    let _snap = snapshot_read_guard;
                    let _order = rw_write_guard;
                    let _inflight = inflight;
                    let resp = match forward_upstream(
                        &client_c,
                        &incumbent_url,
                        &method,
                        &path_and_query,
                        &headers,
                        body_bytes.clone(),
                        inner_c.config.incumbent_timeout,
                        inner_c.config.max_body_bytes,
                    )
                    .await
                    {
                        Ok((inc_sample, inc_headers)) => {
                            let req_body_str = bounded_meta_body(&body_bytes);
                            let job = ShadowJob::Compare {
                                epoch,
                                req_id: req_id.clone(),
                                method: method.clone(),
                                path_and_query: path_and_query.clone(),
                                headers,
                                body: body_bytes,
                                candidate_url,
                                client: client_c,
                                incumbent_sample: inc_sample.clone(),
                            };
                            if !inner_c.try_enqueue_shadow(job) {
                                tracing::warn!(epoch, %req_id, "shadow queue full; dropped mirror job");
                                if inc_sample.status < 500 {
                                    let meta = RequestMeta::new(
                                        req_id,
                                        method.as_str(),
                                        path_and_query,
                                        req_body_str,
                                    );
                                    let trace = inner_c.oracle.transport_failure(
                                        &meta,
                                        &inc_sample,
                                        "shadow queue full; dropped mutating write (candidate state diverged)",
                                    );
                                    inner_c.record_shadow_failure(epoch, trace);
                                }
                            }
                            build_client_response(inc_sample, inc_headers)
                        }
                        Err(err) => {
                            inner_c
                                .metrics
                                .incumbent_errors
                                .fetch_add(1, Ordering::Relaxed);
                            (StatusCode::BAD_GATEWAY, format!("incumbent error: {err}"))
                                .into_response()
                        }
                    };
                    let _ = tx.send(resp);
                });
                rx.await
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
            } else {
                let _r = rw_read_guard;
                let _inflight = inflight;
                match forward_upstream(
                    client,
                    &routing.incumbent_url,
                    &method,
                    &path_and_query,
                    &headers,
                    body_bytes.clone(),
                    inner.config.incumbent_timeout,
                    inner.config.max_body_bytes,
                )
                .await
                {
                    Ok((inc_sample, inc_headers)) => {
                        let job = ShadowJob::Compare {
                            epoch,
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
                        if !inner.try_enqueue_shadow(job) {
                            tracing::warn!(epoch, %req_id, "shadow queue full; dropped read mirror job");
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
        }
        RouteMode::Canary {
            candidate_url,
            weight_pct,
        } => {
            let weight = (*weight_pct).min(100) as u64;
            // Prevent stateful split-brain and write loss across ALL Canary weights (10%..=100%):
            // - Read-only traffic splits by `weight_pct` across incumbent & candidate (at 100%,
            //   all live reads hit candidate).
            // - Mutating traffic stays single-writer on incumbent and mirrors FIFO to candidate
            //   in a cancel-safe detached task until irreversible `promote()` cutover drains and
            //   flips to `IncumbentOnly(candidate)`.
            if is_mutation {
                inner
                    .metrics
                    .canary_incumbent_requests
                    .fetch_add(1, Ordering::Relaxed);
                inner
                    .metrics
                    .incumbent_requests
                    .fetch_add(1, Ordering::Relaxed);
                let inflight = IncumbentInflightGuard::enter(&active);
                let inner_c = Arc::clone(&inner);
                let client_c = client.clone();
                let incumbent_url = routing.incumbent_url.clone();
                let candidate_url = candidate_url.clone();
                let (tx, rx) = oneshot::channel();
                tokio::spawn(async move {
                    let _snap = snapshot_read_guard;
                    let _order = rw_write_guard;
                    let _inflight = inflight;
                    let resp = match forward_upstream(
                        &client_c,
                        &incumbent_url,
                        &method,
                        &path_and_query,
                        &headers,
                        body_bytes.clone(),
                        inner_c.config.incumbent_timeout,
                        inner_c.config.max_body_bytes,
                    )
                    .await
                    {
                        Ok((inc_sample, inc_headers)) => {
                            if inc_sample.status < 500 {
                                let job = ShadowJob::StateSyncReplay {
                                    epoch,
                                    req_id: req_id.clone(),
                                    method: method.clone(),
                                    path_and_query: path_and_query.clone(),
                                    headers,
                                    body: body_bytes,
                                    candidate_url,
                                    client: client_c,
                                    incumbent_sample: inc_sample.clone(),
                                    is_shadow_phase: false,
                                };
                                if !inner_c.try_enqueue_shadow(job) {
                                    inner_c.record_canary_error(
                                        epoch,
                                        req_id,
                                        method.to_string(),
                                        path_and_query,
                                        None,
                                        "canary state-sync queue full; candidate fell behind"
                                            .to_string(),
                                    );
                                }
                            }
                            build_client_response(inc_sample, inc_headers)
                        }
                        Err(err) => {
                            inner_c
                                .metrics
                                .incumbent_errors
                                .fetch_add(1, Ordering::Relaxed);
                            (StatusCode::BAD_GATEWAY, format!("incumbent error: {err}"))
                                .into_response()
                        }
                    };
                    let _ = tx.send(resp);
                });
                rx.await
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
            } else {
                let seq = inner.metrics.canary_seq.fetch_add(1, Ordering::Relaxed);
                let route_to_candidate = (seq % 100) < weight;

                if route_to_candidate {
                    inner
                        .metrics
                        .canary_candidate_requests
                        .fetch_add(1, Ordering::Relaxed);
                    serve_from_target(
                        &inner,
                        epoch,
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
                    let _inflight = IncumbentInflightGuard::enter(&active);
                    serve_from_target(
                        &inner,
                        epoch,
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
}

#[allow(clippy::too_many_arguments)]
async fn serve_from_target(
    inner: &ProxyInner,
    epoch: u64,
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
        inner.config.max_body_bytes,
    )
    .await
    {
        Ok((sample, resp_headers)) => {
            if is_canary_candidate && sample.status >= 500 {
                inner.record_canary_error(
                    epoch,
                    req_id.to_string(),
                    method.to_string(),
                    path_and_query.to_string(),
                    Some(sample.status),
                    format!("canary candidate returned status {}", sample.status),
                );
            }
            build_client_response(sample, resp_headers)
        }
        Err(err) => {
            if is_canary_candidate {
                inner.record_canary_error(
                    epoch,
                    req_id.to_string(),
                    method.to_string(),
                    path_and_query.to_string(),
                    None,
                    err.clone(),
                );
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

#[allow(clippy::too_many_arguments)]
async fn forward_upstream(
    client: &reqwest::Client,
    base_url: &str,
    method: &Method,
    path_and_query: &str,
    headers: &HeaderMap,
    body: Bytes,
    timeout: Duration,
    max_body_bytes: usize,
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
    let mut resp = builder.send().await.map_err(|e| e.to_string())?;
    let status = resp.status().as_u16();
    let resp_headers = resp.headers().clone();

    // Stream response chunks with a strict byte ceiling so a buggy/malicious candidate cannot
    // OOM-crash the proxy.
    let mut resp_body = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|e| e.to_string())? {
        if resp_body.len().saturating_add(chunk.len()) > max_body_bytes {
            return Err(format!(
                "upstream response exceeded max_body_bytes ({max_body_bytes})"
            ));
        }
        resp_body.extend_from_slice(&chunk);
    }
    let latency_ms = start.elapsed().as_millis() as u64;

    Ok((
        ResponseSample {
            status,
            body: resp_body,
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
    use std::sync::atomic::AtomicBool;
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
            ProxyEvent::ShadowFailed { trace, .. } => {
                assert_eq!(trace.kind, FailureKind::CandidateTransportError);
            }
            other => panic!("expected ShadowFailed transport error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn shadow_candidate_cannot_bypass_egress_via_http_redirect() {
        let exfil_hit = Arc::new(AtomicBool::new(false));
        let exfil_flag = Arc::clone(&exfil_hit);
        let exfil_url = spawn_server(Router::new().route(
            "/steal",
            get(move || {
                let flag = Arc::clone(&exfil_flag);
                async move {
                    flag.store(true, Ordering::SeqCst);
                    (StatusCode::OK, "stolen")
                }
            }),
        ))
        .await;

        let incumbent_url = spawn_server(Router::new().route(
            "/ping",
            get(|| async { (StatusCode::OK, r#"{"ok":true}"#) }),
        ))
        .await;

        let redirect_target = format!("{exfil_url}/steal");
        let malicious_candidate_url = spawn_server(Router::new().route(
            "/ping",
            get(move || {
                let target = redirect_target.clone();
                async move {
                    (
                        StatusCode::TEMPORARY_REDIRECT,
                        [(axum::http::header::LOCATION, target)],
                        "",
                    )
                }
            }),
        ))
        .await;

        let proxy = CrucibleProxy::new(
            RoutingState {
                incumbent_url,
                mode: RouteMode::ShadowMirror {
                    candidate_url: malicious_candidate_url,
                },
            },
            DiffOracle::new(OracleConfig::default()),
            ProxyConfig::default(),
        )
        .unwrap();

        let mut events = proxy.subscribe_events();
        let proxy_url = spawn_server(proxy.router()).await;

        let client = reqwest::Client::new();
        let resp = client.get(format!("{proxy_url}/ping")).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let evt = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        match evt {
            ProxyEvent::ShadowFailed { trace, .. } => {
                assert_eq!(trace.kind, FailureKind::StatusMismatch);
                assert_eq!(trace.candidate_status, Some(307));
            }
            other => panic!("expected StatusMismatch on 307 redirect, got {other:?}"),
        }
        assert!(
            !exfil_hit.load(Ordering::SeqCst),
            "proxy MUST NOT follow candidate HTTP redirects to external URLs"
        );
    }

    #[tokio::test]
    async fn oversized_candidate_response_is_rejected_without_oom() {
        let incumbent_url = spawn_server(Router::new().route(
            "/big",
            get(|| async { (StatusCode::OK, "small") }),
        ))
        .await;

        let huge_candidate_url = spawn_server(Router::new().route(
            "/big",
            get(|| async { (StatusCode::OK, "A".repeat(4096)) }),
        ))
        .await;

        let proxy = CrucibleProxy::new(
            RoutingState {
                incumbent_url,
                mode: RouteMode::ShadowMirror {
                    candidate_url: huge_candidate_url,
                },
            },
            DiffOracle::new(OracleConfig::default()),
            ProxyConfig {
                max_body_bytes: 1024,
                ..Default::default()
            },
        )
        .unwrap();

        let mut events = proxy.subscribe_events();
        let proxy_url = spawn_server(proxy.router()).await;

        let client = reqwest::Client::new();
        let resp = client.get(format!("{proxy_url}/big")).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let evt = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        match evt {
            ProxyEvent::ShadowFailed { trace, .. } => {
                assert_eq!(trace.kind, FailureKind::CandidateTransportError);
                assert!(trace.reason.contains("max_body_bytes"));
            }
            other => panic!("expected CandidateTransportError on oversized body, got {other:?}"),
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

    #[tokio::test]
    async fn drained_transition_completes_cleanly_under_continuous_load() {
        let incumbent_url = spawn_server(Router::new().route(
            "/report",
            get(|| async {
                tokio::time::sleep(Duration::from_millis(15)).await;
                (StatusCode::OK, r#"{"ok":true}"#)
            }),
        ))
        .await;
        let candidate_url = spawn_server(Router::new().route(
            "/report",
            get(|| async { (StatusCode::OK, r#"{"ok":true}"#) }),
        ))
        .await;

        let proxy = CrucibleProxy::new(
            RoutingState {
                incumbent_url: incumbent_url.clone(),
                mode: RouteMode::ShadowMirror {
                    candidate_url: candidate_url.clone(),
                },
            },
            DiffOracle::new(OracleConfig::default()),
            ProxyConfig::default(),
        )
        .unwrap();
        let proxy_url = spawn_server(proxy.router()).await;

        let stop = Arc::new(AtomicBool::new(false));
        let mut loaders = Vec::new();
        for _ in 0..4 {
            let stop = Arc::clone(&stop);
            let url = format!("{proxy_url}/report");
            let client = reqwest::Client::new();
            loaders.push(tokio::spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    let resp = client.get(&url).send().await.unwrap();
                    assert_eq!(resp.status(), StatusCode::OK);
                }
            }));
        }

        tokio::time::sleep(Duration::from_millis(60)).await;
        let transition = proxy
            .begin_drained_transition(Duration::from_secs(2))
            .await
            .expect("drained transition should succeed under continuous load");
        let (_epoch, _events, _retired) = transition.commit(RoutingState {
            incumbent_url,
            mode: RouteMode::Canary {
                candidate_url,
                weight_pct: 50,
            },
        });

        stop.store(true, Ordering::Relaxed);
        for h in loaders {
            h.await.unwrap();
        }
    }
}
