pub mod agent;
pub mod api;
pub mod dashboard;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use crucible_oracle::{
    DiffOracle, FailureKind, FailureTrace, OracleConfig, OracleSession, ResponseSample,
    SessionSummary,
};
use crucible_proxy::{
    CrucibleProxy, ProxyEvent, ProxyMetricsSnapshot, RouteMode, RoutingState,
};
use crucible_virtax::{EgressPolicy, ExecSpec, MachineHandle, PointId, VirtaxBackend};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, OwnedMutexGuard, RwLock, broadcast, watch};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromotionPhase {
    Idle,
    Forking,
    Patching,
    Shadowing,
    Canary { weight_pct: u8 },
    Promoted,
    RolledBack,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromotionPolicy {
    pub shadow_pass_threshold: u64,
    pub canary_steps: Vec<u8>,
    pub invariant_path: String,
}

impl Default for PromotionPolicy {
    fn default() -> Self {
        Self {
            shadow_pass_threshold: 100,
            canary_steps: vec![10, 50, 100],
            invariant_path: "/__invariant".to_string(),
        }
    }
}

pub struct CandidateRun {
    pub candidate: MachineHandle,
    pub source_point: PointId,
    pub events: broadcast::Receiver<ProxyEvent>,
    pub epoch: u64,
    pub cancel_gen: u64,
    pub point_capture_ms: u64,
    pub cow_fork_ms: u64,
    pub patch_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ShadowDecision {
    Passed(SessionSummary),
    RolledBack(FailureTrace),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum PromotionOutcome {
    Promoted {
        candidate: MachineHandle,
        golden_point_id: String,
        summary: SessionSummary,
    },
    RolledBack {
        candidate_id: String,
        reason: String,
        trace: Option<FailureTrace>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ControlEvent {
    PhaseChanged {
        phase: PromotionPhase,
    },
    PointCaptured {
        vm_id: String,
        point_id: String,
        label: String,
        elapsed_ms: u64,
    },
    CandidateForked {
        candidate: MachineHandle,
        point_id: String,
        elapsed_ms: u64,
    },
    CandidatePatched {
        vm_id: String,
        elapsed_ms: u64,
    },
    ShadowProgress {
        passed: u64,
        threshold: u64,
        incumbent_ms: u64,
        candidate_ms: u64,
    },
    ShadowPassed {
        summary: SessionSummary,
    },
    CanaryAdvanced {
        vm_id: String,
        weight_pct: u8,
        egress_policy: EgressPolicy,
    },
    RolledBack {
        vm_id: String,
        reason: String,
        trace: Option<FailureTrace>,
    },
    Promoted {
        new_incumbent: MachineHandle,
        old_incumbent_id: String,
        golden_point_id: String,
    },
}

#[derive(Debug, Clone, Default)]
struct TelemetryState {
    active_candidate: Option<MachineHandle>,
    latest_point_id: Option<String>,
    last_point_capture_ms: Option<u64>,
    last_cow_fork_ms: Option<u64>,
    last_fork_ms: Option<u64>,
    last_patch_ms: Option<u64>,
    shadow_passed: u64,
    shadow_failed: u64,
    incumbent_p50_ms: Option<u64>,
    incumbent_p95_ms: Option<u64>,
    candidate_p50_ms: Option<u64>,
    candidate_p95_ms: Option<u64>,
    p95_speedup: Option<f64>,
    last_failure_trace: Option<FailureTrace>,
    promotions_completed: u64,
    rollbacks_completed: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusSnapshot {
    pub phase: PromotionPhase,
    pub incumbent: MachineHandle,
    pub candidate: Option<MachineHandle>,
    pub routing: RoutingState,
    pub metrics: ProxyMetricsSnapshot,
    pub latest_point_id: Option<String>,
    pub last_point_capture_ms: Option<u64>,
    pub last_cow_fork_ms: Option<u64>,
    pub last_fork_ms: Option<u64>,
    pub last_patch_ms: Option<u64>,
    pub shadow_passed: u64,
    pub shadow_failed: u64,
    pub shadow_threshold: u64,
    pub incumbent_p50_ms: Option<u64>,
    pub incumbent_p95_ms: Option<u64>,
    pub candidate_p50_ms: Option<u64>,
    pub candidate_p95_ms: Option<u64>,
    pub p95_speedup: Option<f64>,
    pub last_failure_trace: Option<FailureTrace>,
    pub promotions_completed: u64,
    pub rollbacks_completed: u64,
}

pub struct ControlPlane<B: VirtaxBackend> {
    backend: Arc<B>,
    proxy: CrucibleProxy,
    incumbent: RwLock<MachineHandle>,
    phase: RwLock<PromotionPhase>,
    telemetry: RwLock<TelemetryState>,
    oracle_config: OracleConfig,
    policy: PromotionPolicy,
    http: reqwest::Client,
    control_events_tx: broadcast::Sender<ControlEvent>,
    /// Held for the lifetime of an API-initiated promotion cycle.
    promotion_lock: Arc<Mutex<()>>,
    /// Short-lived lock serializing atomic state transitions (`active_candidate`, `incumbent`,
    /// routing swaps, and rollback cancellation checks) so concurrent `POST /rollback` can never
    /// race with `propose_candidate`, `advance_canary`, or `promote`.
    transition_lock: Mutex<()>,
    /// Proxy routing epoch for the currently active candidate phase (shadow or canary).
    active_epoch: AtomicU64,
    /// Cancel generation recorded when the active candidate phase began, so a manual rollback
    /// occurring between `propose_candidate`/`advance_canary` and the wait loop is detected
    /// immediately instead of stalling until timeout.
    active_cancel_gen: AtomicU64,
    cancel_tx: watch::Sender<u64>,
}

impl<B: VirtaxBackend> ControlPlane<B> {
    pub fn new(
        backend: Arc<B>,
        proxy: CrucibleProxy,
        incumbent: MachineHandle,
        oracle_config: OracleConfig,
        policy: PromotionPolicy,
    ) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(0)
            .build()?;
        let (control_events_tx, _) = broadcast::channel(512);
        let (cancel_tx, _) = watch::channel(0u64);
        let initial_epoch = proxy.current_epoch();

        Ok(Self {
            backend,
            proxy,
            incumbent: RwLock::new(incumbent),
            phase: RwLock::new(PromotionPhase::Idle),
            telemetry: RwLock::new(TelemetryState::default()),
            oracle_config,
            policy,
            http,
            control_events_tx,
            promotion_lock: Arc::new(Mutex::new(())),
            transition_lock: Mutex::new(()),
            active_epoch: AtomicU64::new(initial_epoch),
            active_cancel_gen: AtomicU64::new(0),
            cancel_tx,
        })
    }

    pub fn backend(&self) -> &Arc<B> {
        &self.backend
    }

    pub fn proxy(&self) -> &CrucibleProxy {
        &self.proxy
    }

    pub fn policy(&self) -> &PromotionPolicy {
        &self.policy
    }

    pub fn subscribe_control_events(&self) -> broadcast::Receiver<ControlEvent> {
        self.control_events_tx.subscribe()
    }

    pub fn try_acquire_promotion(&self) -> Option<OwnedMutexGuard<()>> {
        Arc::clone(&self.promotion_lock).try_lock_owned().ok()
    }

    /// Cancels any active candidate promotion and waits (up to `timeout`) for any detached
    /// promotion task holding `promotion_lock` to exit so shutdown cleanup cannot race with it.
    pub async fn drain_active_promotion(&self, timeout: Duration) {
        let _ = self.rollback_active().await;
        let _ = tokio::time::timeout(timeout, self.promotion_lock.lock()).await;
    }

    pub async fn has_active_candidate(&self) -> bool {
        self.telemetry.read().await.active_candidate.is_some()
    }

    pub async fn phase(&self) -> PromotionPhase {
        self.phase.read().await.clone()
    }

    pub async fn incumbent(&self) -> MachineHandle {
        self.incumbent.read().await.clone()
    }

    pub async fn status(&self) -> StatusSnapshot {
        let phase = self.phase.read().await.clone();
        let incumbent = self.incumbent.read().await.clone();
        let t = self.telemetry.read().await.clone();
        let routing = (*self.proxy.routing_state()).clone();
        let metrics = self.proxy.metrics();

        StatusSnapshot {
            phase,
            incumbent,
            candidate: t.active_candidate,
            routing,
            metrics,
            latest_point_id: t.latest_point_id,
            last_point_capture_ms: t.last_point_capture_ms,
            last_cow_fork_ms: t.last_cow_fork_ms,
            last_fork_ms: t.last_fork_ms,
            last_patch_ms: t.last_patch_ms,
            shadow_passed: t.shadow_passed,
            shadow_failed: t.shadow_failed,
            shadow_threshold: self.policy.shadow_pass_threshold,
            incumbent_p50_ms: t.incumbent_p50_ms,
            incumbent_p95_ms: t.incumbent_p95_ms,
            candidate_p50_ms: t.candidate_p50_ms,
            candidate_p95_ms: t.candidate_p95_ms,
            p95_speedup: t.p95_speedup,
            last_failure_trace: t.last_failure_trace,
            promotions_completed: t.promotions_completed,
            rollbacks_completed: t.rollbacks_completed,
        }
    }

    fn emit(&self, event: ControlEvent) {
        let _ = self.control_events_tx.send(event);
    }

    fn cancel_gen(&self) -> u64 {
        *self.cancel_tx.borrow()
    }

    async fn set_phase(&self, phase: PromotionPhase) {
        tracing::info!(?phase, "promotion phase transition");
        *self.phase.write().await = phase.clone();
        self.emit(ControlEvent::PhaseChanged { phase });
    }

    /// Snapshots the live incumbent, CoW-forks an egress-fenced candidate, patches it via
    /// `exec_in_vm`, flushes post-snapshot catch-up writes, and swaps the proxy into
    /// `ShadowMirror` mode.
    pub async fn propose_candidate(
        &self,
        candidate_name: &str,
        patch: ExecSpec,
    ) -> Result<CandidateRun> {
        let start_cancel_gen = self.cancel_gen();
        let incumbent = {
            let _tx = self.transition_lock.lock().await;
            let mut t = self.telemetry.write().await;
            if let Some(existing) = &t.active_candidate {
                bail!(
                    "cannot propose '{candidate_name}' while candidate '{}' is still active (roll back first)",
                    existing.id
                );
            }
            t.shadow_passed = 0;
            t.shadow_failed = 0;
            t.incumbent_p50_ms = None;
            t.incumbent_p95_ms = None;
            t.candidate_p50_ms = None;
            t.candidate_p95_ms = None;
            t.p95_speedup = None;
            t.last_failure_trace = None;
            self.incumbent.read().await.clone()
        };

        self.set_phase(PromotionPhase::Forking).await;
        let point_label = format!("pre-{candidate_name}");
        // Acquire brief mutation barrier around snapshot_point so live writes pause across the
        // atomic CoW cut line, then journal any post-snapshot writes while the fork boots/patches.
        let mut capture_guard = self.proxy.begin_fork_capture().await;
        let pt_t0 = Instant::now();
        let source_point = tokio::time::timeout(
            Duration::from_secs(15),
            self.backend.snapshot_point(&incumbent.id, &point_label),
        )
        .await
        .context("timed out snapshotting incumbent point (releasing write barrier)")?
        .context("failed to snapshot incumbent point")?;
        capture_guard.start_journal();
        let point_capture_ms = pt_t0.elapsed().as_millis() as u64;
        self.emit(ControlEvent::PointCaptured {
            vm_id: incumbent.id.clone(),
            point_id: source_point.0.clone(),
            label: point_label,
            elapsed_ms: point_capture_ms,
        });

        if self.cancel_gen() != start_cancel_gen {
            self.set_phase(PromotionPhase::RolledBack).await;
            bail!("promotion cancelled by manual rollback during Forking");
        }

        let fork_t0 = Instant::now();
        let mut candidate = self
            .backend
            .fork_from_point(&source_point, candidate_name, true)
            .await
            .context("failed to fork candidate from point")?;
        let cow_fork_ms = fork_t0.elapsed().as_millis() as u64;

        if self.cancel_gen() != start_cancel_gen {
            let _ = self.backend.destroy_vm(&candidate.id).await;
            self.set_phase(PromotionPhase::RolledBack).await;
            bail!("promotion cancelled by manual rollback after Forking");
        }

        if let Err(err) = self
            .backend
            .attach_egress_fence(&candidate.id, EgressPolicy::DenyAll)
            .await
        {
            let _ = self.backend.destroy_vm(&candidate.id).await;
            self.set_phase(PromotionPhase::RolledBack).await;
            return Err(err).context("failed to attach egress fence to candidate");
        }
        candidate.egress_policy = EgressPolicy::DenyAll;

        {
            let _tx = self.transition_lock.lock().await;
            if self.cancel_gen() != start_cancel_gen {
                drop(_tx);
                let _ = self.backend.destroy_vm(&candidate.id).await;
                self.set_phase(PromotionPhase::RolledBack).await;
                bail!("promotion cancelled by manual rollback before Patching");
            }
            let mut t = self.telemetry.write().await;
            t.active_candidate = Some(candidate.clone());
            t.latest_point_id = Some(source_point.0.clone());
            t.last_point_capture_ms = Some(point_capture_ms);
            t.last_cow_fork_ms = Some(cow_fork_ms);
            t.last_fork_ms = Some(point_capture_ms + cow_fork_ms);
        }
        self.emit(ControlEvent::CandidateForked {
            candidate: candidate.clone(),
            point_id: source_point.0.clone(),
            elapsed_ms: cow_fork_ms,
        });

        self.set_phase(PromotionPhase::Patching).await;
        let patch_t0 = Instant::now();
        if let Err(err) = self.backend.exec_in_vm(&candidate.id, &patch).await {
            let _ = self
                .rollback_candidate_with_detail(&candidate.id, &format!("patch failed: {err}"), None)
                .await;
            return Err(err).context("failed to patch candidate VM");
        }
        let patch_ms = patch_t0.elapsed().as_millis() as u64;

        // Atomically verify not cancelled, flush catch-up writes, and enter ShadowMirror.
        let (epoch, events) = {
            let _tx = self.transition_lock.lock().await;
            let still_active = self
                .telemetry
                .read()
                .await
                .active_candidate
                .as_ref()
                .is_some_and(|c| c.id == candidate.id);
            if !still_active || self.cancel_gen() != start_cancel_gen {
                drop(_tx);
                let _ = self.backend.destroy_vm(&candidate.id).await;
                bail!("promotion cancelled by manual rollback during Patching");
            }

            {
                let mut t = self.telemetry.write().await;
                t.last_patch_ms = Some(patch_ms);
            }
            self.emit(ControlEvent::CandidatePatched {
                vm_id: candidate.id.clone(),
                elapsed_ms: patch_ms,
            });

            match capture_guard
                .commit_shadow_mirror(incumbent.endpoint, candidate.endpoint.clone())
                .await
            {
                Ok((epoch, _replayed, events)) => {
                    self.active_epoch.store(epoch, Ordering::Release);
                    self.active_cancel_gen
                        .store(start_cancel_gen, Ordering::Release);
                    self.set_phase(PromotionPhase::Shadowing).await;
                    (epoch, events)
                }
                Err(err) => {
                    drop(_tx);
                    let _ = self
                        .rollback_candidate_with_detail(
                            &candidate.id,
                            &format!("failed to commit shadow mirror: {err}"),
                            None,
                        )
                        .await;
                    bail!("failed to commit shadow mirror: {err}");
                }
            }
        };

        Ok(CandidateRun {
            candidate,
            source_point,
            events,
            epoch,
            cancel_gen: start_cancel_gen,
            point_capture_ms,
            cow_fork_ms,
            patch_ms,
        })
    }

    /// Evaluates shadow mirror events for `run.epoch` until a failure triggers immediate rollback,
    /// manual cancellation fires, telemetry lags (fail closed), or `shadow_pass_threshold` passes
    /// are reached and both `/__invariant` and the p95 latency gate pass.
    pub async fn evaluate_shadow_until_decision(
        &self,
        run: &mut CandidateRun,
        timeout: Duration,
    ) -> Result<ShadowDecision> {
        let mut session = OracleSession::new(self.oracle_config.clone());
        let deadline = tokio::time::Instant::now() + timeout;
        let mut cancel_rx = self.cancel_tx.subscribe();
        let start_gen = run.cancel_gen;
        let target_epoch = run.epoch;

        loop {
            if *cancel_rx.borrow() != start_gen {
                bail!("shadow evaluation cancelled by manual rollback");
            }
            if self.proxy.current_epoch() != target_epoch {
                bail!("shadow evaluation superseded by routing epoch change");
            }
            if let Some(trace) = self.proxy.epoch_shadow_failure(target_epoch) {
                session.record_failure(trace.clone());
                self.rollback_candidate_with_detail(
                    &run.candidate.id,
                    &trace.reason,
                    Some(trace.clone()),
                )
                .await?;
                return Ok(ShadowDecision::RolledBack(trace));
            }

            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                let reason = format!(
                    "timed out waiting for shadow decision (passed={}/{})",
                    session.passed(),
                    self.policy.shadow_pass_threshold
                );
                let _ = self
                    .rollback_candidate_with_detail(&run.candidate.id, &reason, None)
                    .await;
                bail!("{reason}");
            }

            let evt = tokio::select! {
                _ = cancel_rx.changed() => {
                    if *cancel_rx.borrow() != start_gen {
                        bail!("shadow evaluation cancelled by manual rollback");
                    }
                    continue;
                }
                res = tokio::time::timeout(remaining, run.events.recv()) => {
                    match res {
                        Ok(Ok(evt)) => evt,
                        Ok(Err(broadcast::error::RecvError::Lagged(skipped))) => {
                            // Fail closed: dropped events may include ShadowFailed.
                            let trace = self
                                .proxy
                                .epoch_shadow_failure(target_epoch)
                                .unwrap_or_else(|| FailureTrace {
                                    req_id: "shadow-telemetry-lag".to_string(),
                                    method: "TELEMETRY".to_string(),
                                    path: "*".to_string(),
                                    request_body: None,
                                    kind: FailureKind::CandidateTransportError,
                                    reason: format!(
                                        "shadow event channel lagged ({skipped} events dropped); failing closed"
                                    ),
                                    incumbent_status: None,
                                    candidate_status: None,
                                    diffs: Vec::new(),
                                    incumbent_latency_ms: None,
                                    candidate_latency_ms: None,
                                });
                            self.rollback_candidate_with_detail(
                                &run.candidate.id,
                                &trace.reason,
                                Some(trace.clone()),
                            )
                            .await?;
                            return Ok(ShadowDecision::RolledBack(trace));
                        }
                        Ok(Err(broadcast::error::RecvError::Closed)) => {
                            let _ = self
                                .rollback_candidate_with_detail(&run.candidate.id, "proxy event channel closed", None)
                                .await;
                            bail!("proxy event channel closed");
                        }
                        Err(_) => {
                            let reason = format!(
                                "timed out waiting for next shadow event (passed={}/{})",
                                session.passed(),
                                self.policy.shadow_pass_threshold
                            );
                            let _ = self
                                .rollback_candidate_with_detail(&run.candidate.id, &reason, None)
                                .await;
                            bail!("{reason}");
                        }
                    }
                }
            };

            // Ignore stale events from prior routing epochs.
            if evt.epoch() != target_epoch {
                continue;
            }

            match evt {
                ProxyEvent::ShadowFailed { trace, .. } => {
                    session.record_failure(trace.clone());
                    {
                        let mut t = self.telemetry.write().await;
                        t.shadow_failed = session.failed();
                        t.last_failure_trace = Some(trace.clone());
                    }
                    self.rollback_candidate_with_detail(
                        &run.candidate.id,
                        &trace.reason,
                        Some(trace.clone()),
                    )
                    .await?;
                    return Ok(ShadowDecision::RolledBack(trace));
                }
                ProxyEvent::ShadowPassed {
                    incumbent_latency_ms,
                    candidate_latency_ms,
                    ..
                } => {
                    session.record_pass(incumbent_latency_ms, candidate_latency_ms);
                    let passed = session.passed();
                    {
                        let mut t = self.telemetry.write().await;
                        t.shadow_passed = passed;
                    }
                    self.emit(ControlEvent::ShadowProgress {
                        passed,
                        threshold: self.policy.shadow_pass_threshold,
                        incumbent_ms: incumbent_latency_ms,
                        candidate_ms: candidate_latency_ms,
                    });

                    if passed >= self.policy.shadow_pass_threshold {
                        // Defense in depth: verify no failure occurred in this epoch.
                        if let Some(trace) = self.proxy.epoch_shadow_failure(target_epoch) {
                            self.rollback_candidate_with_detail(
                                &run.candidate.id,
                                &trace.reason,
                                Some(trace.clone()),
                            )
                            .await?;
                            return Ok(ShadowDecision::RolledBack(trace));
                        }
                        if let Err(trace) = self.probe_invariant(&run.candidate).await {
                            {
                                let mut t = self.telemetry.write().await;
                                t.shadow_failed += 1;
                                t.last_failure_trace = Some(trace.clone());
                            }
                            self.rollback_candidate_with_detail(
                                &run.candidate.id,
                                &trace.reason,
                                Some(trace.clone()),
                            )
                            .await?;
                            return Ok(ShadowDecision::RolledBack(trace));
                        }
                        if let Err(trace) = session.evaluate_latency_gate() {
                            {
                                let mut t = self.telemetry.write().await;
                                t.shadow_failed += 1;
                                t.last_failure_trace = Some(trace.clone());
                            }
                            self.rollback_candidate_with_detail(
                                &run.candidate.id,
                                &trace.reason,
                                Some(trace.clone()),
                            )
                            .await?;
                            return Ok(ShadowDecision::RolledBack(trace));
                        }

                        let summary = session.summary();
                        {
                            let mut t = self.telemetry.write().await;
                            t.incumbent_p50_ms = summary.incumbent_p50_ms;
                            t.incumbent_p95_ms = summary.incumbent_p95_ms;
                            t.candidate_p50_ms = summary.candidate_p50_ms;
                            t.candidate_p95_ms = summary.candidate_p95_ms;
                            t.p95_speedup = summary.p95_speedup;
                        }
                        self.emit(ControlEvent::ShadowPassed {
                            summary: summary.clone(),
                        });
                        return Ok(ShadowDecision::Passed(summary));
                    }
                }
                ProxyEvent::CanaryError { .. } => {}
            }
        }
    }

    /// Drains all pending queued shadow/state-sync writes onto the candidate *while the eBPF
    /// egress fence is still active*, verifies zero shadow/canary failures occurred during drain,
    /// lifts the egress fence to `AllowAll`, and atomically commits `Canary { weight_pct }`.
    pub async fn advance_canary(
        &self,
        candidate: &mut MachineHandle,
        weight_pct: u8,
    ) -> Result<broadcast::Receiver<ProxyEvent>> {
        let _tx = self.transition_lock.lock().await;
        let start_gen = self.cancel_gen();
        {
            let active = self.telemetry.read().await.active_candidate.clone();
            // Allow standalone unit tests that manually create a candidate without `propose_candidate`
            // (where active_candidate is None and phase is Idle) while rejecting cancelled candidates.
            if let Some(active) = active {
                if active.id != candidate.id {
                    bail!(
                        "candidate '{}' is no longer active (active='{}')",
                        candidate.id,
                        active.id
                    );
                }
            } else if *self.phase.read().await == PromotionPhase::RolledBack {
                bail!("candidate '{}' was rolled back", candidate.id);
            }
        }

        // CRITICAL: Drain pending shadow/sync jobs and verify zero failures BEFORE lifting the
        // candidate's eBPF egress fence, so no shadow-phase request ever runs with `AllowAll`.
        let transition = self
            .proxy
            .begin_drained_transition(Duration::from_secs(5))
            .await
            .map_err(|e| anyhow::anyhow!("failed to drain state before canary {weight_pct}%: {e}"))?;

        if candidate.egress_policy != EgressPolicy::AllowAll {
            tokio::time::timeout(
                Duration::from_secs(5),
                self.backend
                    .attach_egress_fence(&candidate.id, EgressPolicy::AllowAll),
            )
            .await
            .context("timed out lifting egress fence for canary")?
            .context("failed to lift egress fence for canary")?;
            candidate.egress_policy = EgressPolicy::AllowAll;
            let mut t = self.telemetry.write().await;
            if let Some(active) = t.active_candidate.as_mut()
                && active.id == candidate.id
            {
                active.egress_policy = EgressPolicy::AllowAll;
            }
        }

        let incumbent = self.incumbent.read().await.clone();
        let (epoch, events, _retired) = transition.commit(RoutingState {
            incumbent_url: incumbent.endpoint,
            mode: RouteMode::Canary {
                candidate_url: candidate.endpoint.clone(),
                weight_pct,
            },
        });

        self.active_epoch.store(epoch, Ordering::Release);
        self.active_cancel_gen.store(start_gen, Ordering::Release);
        self.set_phase(PromotionPhase::Canary { weight_pct }).await;
        self.emit(ControlEvent::CanaryAdvanced {
            vm_id: candidate.id.clone(),
            weight_pct,
            egress_policy: candidate.egress_policy,
        });
        Ok(events)
    }

    /// Checks queued canary events for the active epoch (waiting up to `settle_window`) and
    /// automatically rolls back to `IncumbentOnly` + destroys the candidate if any `CanaryError`
    /// is observed or if telemetry lags (fail closed).
    pub async fn check_canary_health(
        &self,
        candidate_id: &str,
        events: &mut broadcast::Receiver<ProxyEvent>,
        settle_window: Duration,
    ) -> Result<Option<String>> {
        let target_epoch = self.active_epoch.load(Ordering::Acquire);
        let start_gen = self.active_cancel_gen.load(Ordering::Acquire);
        let deadline = tokio::time::Instant::now() + settle_window;
        let mut cancel_rx = self.cancel_tx.subscribe();

        loop {
            if *cancel_rx.borrow() != start_gen {
                return Ok(Some("cancelled by manual rollback".to_string()));
            }
            if self.proxy.current_epoch() != target_epoch {
                return Ok(Some("canary superseded by routing epoch change".to_string()));
            }
            if let Some(reason) = self.proxy.epoch_canary_error(target_epoch) {
                tracing::warn!(vm_id = %candidate_id, %reason, "canary regression recorded; rolling back");
                self.rollback_candidate_with_detail(candidate_id, &reason, None)
                    .await?;
                return Ok(Some(reason));
            }

            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                if let Some(reason) = self.proxy.epoch_canary_error(target_epoch) {
                    self.rollback_candidate_with_detail(candidate_id, &reason, None)
                        .await?;
                    return Ok(Some(reason));
                }
                return Ok(None);
            }

            tokio::select! {
                _ = cancel_rx.changed() => {
                    if *cancel_rx.borrow() != start_gen {
                        return Ok(Some("cancelled by manual rollback".to_string()));
                    }
                }
                res = tokio::time::timeout(remaining, events.recv()) => {
                    match res {
                        Ok(Ok(evt)) => {
                            if evt.epoch() != target_epoch {
                                continue;
                            }
                            if let ProxyEvent::CanaryError { reason, .. } = evt {
                                tracing::warn!(vm_id = %candidate_id, %reason, "canary regression detected; rolling back");
                                self.rollback_candidate_with_detail(candidate_id, &reason, None).await?;
                                return Ok(Some(reason));
                            }
                        }
                        Ok(Err(broadcast::error::RecvError::Lagged(skipped))) => {
                            // Fail closed on lagged canary telemetry.
                            let reason = self
                                .proxy
                                .epoch_canary_error(target_epoch)
                                .unwrap_or_else(|| {
                                    format!("canary event channel lagged ({skipped} events dropped); failing closed")
                                });
                            tracing::warn!(vm_id = %candidate_id, %reason, "canary telemetry lagged; rolling back");
                            self.rollback_candidate_with_detail(candidate_id, &reason, None).await?;
                            return Ok(Some(reason));
                        }
                        Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => {
                            if let Some(reason) = self.proxy.epoch_canary_error(target_epoch) {
                                self.rollback_candidate_with_detail(candidate_id, &reason, None).await?;
                                return Ok(Some(reason));
                            }
                            return Ok(None);
                        }
                    }
                }
            }
        }
    }

    /// Atomically drains pending mirrored writes *while egress is still fenced if unlifted*,
    /// verifies zero failures, lifts egress if needed, cuts over live traffic to the winning
    /// candidate under `transition_lock`, waits for in-flight reads on the retired incumbent to
    /// complete, destroys the retired incumbent, and snapshots the promoted incumbent as the new
    /// golden Point.
    pub async fn promote(&self, mut candidate: MachineHandle) -> Result<PointId> {
        // 1. Perform the irreversible cutover atomically under `transition_lock` FIRST (draining
        //    all mirrored writes and verifying zero shadow/canary errors BEFORE lifting egress).
        let (old_incumbent, retired_routing) = {
            let _tx = self.transition_lock.lock().await;
            {
                let t = self.telemetry.read().await;
                if let Some(active) = &t.active_candidate {
                    if active.id != candidate.id {
                        bail!(
                            "candidate '{}' is no longer active; aborting promotion",
                            candidate.id
                        );
                    }
                } else if *self.phase.read().await == PromotionPhase::RolledBack {
                    bail!("candidate '{}' was rolled back before cutover", candidate.id);
                }
            }

            let transition = self
                .proxy
                .begin_drained_transition(Duration::from_secs(5))
                .await
                .map_err(|e| anyhow::anyhow!("failed to drain state before promotion cutover: {e}"))?;

            if candidate.egress_policy != EgressPolicy::AllowAll {
                tokio::time::timeout(
                    Duration::from_secs(5),
                    self.backend
                        .attach_egress_fence(&candidate.id, EgressPolicy::AllowAll),
                )
                .await
                .context("timed out lifting egress fence on promotion")?
                .context("failed to lift egress fence on promotion")?;
                candidate.egress_policy = EgressPolicy::AllowAll;
            }

            let (epoch, _events, retired) = transition.commit(RoutingState {
                incumbent_url: candidate.endpoint.clone(),
                mode: RouteMode::IncumbentOnly,
            });
            self.active_epoch.store(epoch, Ordering::Release);

            let old = {
                let mut guard = self.incumbent.write().await;
                std::mem::replace(&mut *guard, candidate.clone())
            };
            {
                let mut t = self.telemetry.write().await;
                t.active_candidate = None;
                t.promotions_completed += 1;
            }
            (old, retired)
        };

        // 2. Wait for any in-flight reads still running on the retired routing generation's
        //    `old_incumbent` before destroying it (never blocked by new traffic on `candidate`).
        retired_routing
            .wait_incumbent_drained(Duration::from_secs(5))
            .await;
        let _ = self.backend.destroy_vm(&old_incumbent.id).await;

        // 3. Capture the consistent golden Point of the newly promoted incumbent under a brief
        //    mutation barrier (post-cutover, so all mirrored writes are guaranteed included).
        let pt_t0 = Instant::now();
        let golden_point = {
            let _capture_guard = self.proxy.begin_fork_capture().await;
            tokio::time::timeout(
                Duration::from_secs(15),
                self.backend.snapshot_point(&candidate.id, "golden-promoted"),
            )
            .await
            .context("timed out snapshotting promoted golden point")?
            .context("failed to snapshot promoted golden point")?
        };
        let pt_ms = pt_t0.elapsed().as_millis() as u64;
        {
            let mut t = self.telemetry.write().await;
            t.latest_point_id = Some(golden_point.0.clone());
        }
        self.emit(ControlEvent::PointCaptured {
            vm_id: candidate.id.clone(),
            point_id: golden_point.0.clone(),
            label: "golden-promoted".to_string(),
            elapsed_ms: pt_ms,
        });
        self.set_phase(PromotionPhase::Promoted).await;
        self.emit(ControlEvent::Promoted {
            new_incumbent: candidate,
            old_incumbent_id: old_incumbent.id.clone(),
            golden_point_id: golden_point.0.clone(),
        });
        tracing::info!(
            old_vm_id = %old_incumbent.id,
            point_id = %golden_point.0,
            "promoted candidate to incumbent"
        );
        Ok(golden_point)
    }

    pub async fn rollback_candidate(&self, candidate_id: &str) -> Result<()> {
        self.rollback_candidate_with_detail(candidate_id, "rolled back", None)
            .await
    }

    async fn rollback_candidate_with_detail(
        &self,
        candidate_id: &str,
        reason: &str,
        trace: Option<FailureTrace>,
    ) -> Result<()> {
        let should_destroy = {
            let _tx = self.transition_lock.lock().await;
            // Never destroy the live incumbent if promotion already completed!
            let current_incumbent = self.incumbent.read().await.clone();
            if current_incumbent.id == candidate_id {
                tracing::warn!(
                    vm_id = %candidate_id,
                    "ignoring rollback targeting already-promoted incumbent"
                );
                return Ok(());
            }

            let epoch = self.proxy.swap_routing(RoutingState {
                incumbent_url: current_incumbent.endpoint,
                mode: RouteMode::IncumbentOnly,
            });
            self.active_epoch.store(epoch, Ordering::Release);

            let mut t = self.telemetry.write().await;
            let was_active = t
                .active_candidate
                .as_ref()
                .is_some_and(|c| c.id == candidate_id);
            if was_active {
                t.active_candidate = None;
            }
            if let Some(tr) = &trace {
                t.last_failure_trace = Some(tr.clone());
            }
            t.rollbacks_completed += 1;
            drop(t);

            self.set_phase(PromotionPhase::RolledBack).await;
            self.emit(ControlEvent::RolledBack {
                vm_id: candidate_id.to_string(),
                reason: reason.to_string(),
                trace,
            });
            true
        };

        if should_destroy {
            let _ = self.backend.destroy_vm(candidate_id).await;
        }
        tracing::warn!(vm_id = %candidate_id, %reason, "rolled back candidate and restored IncumbentOnly");
        Ok(())
    }

    /// Cancels any active shadow/canary wait and atomically rolls back the active candidate VM
    /// under `transition_lock` if one exists.
    pub async fn rollback_active(&self) -> Result<bool> {
        let next_gen = self.cancel_tx.borrow().wrapping_add(1);
        let _ = self.cancel_tx.send(next_gen);

        let candidate_to_destroy = {
            let _tx = self.transition_lock.lock().await;
            let active_id = {
                let mut t = self.telemetry.write().await;
                t.active_candidate.take().map(|c| c.id)
            };
            let Some(id) = active_id else {
                return Ok(false);
            };

            let incumbent = self.incumbent.read().await.clone();
            let epoch = self.proxy.swap_routing(RoutingState {
                incumbent_url: incumbent.endpoint,
                mode: RouteMode::IncumbentOnly,
            });
            self.active_epoch.store(epoch, Ordering::Release);

            self.telemetry.write().await.rollbacks_completed += 1;
            self.set_phase(PromotionPhase::RolledBack).await;
            self.emit(ControlEvent::RolledBack {
                vm_id: id.clone(),
                reason: "manual rollback requested".to_string(),
                trace: None,
            });
            id
        };

        let _ = self.backend.destroy_vm(&candidate_to_destroy).await;
        tracing::warn!(vm_id = %candidate_to_destroy, "manual rollback destroyed active candidate");
        Ok(true)
    }

    /// Runs the full promotion state machine for a proposed candidate:
    /// `Forking -> Patching -> Shadowing -> [RolledBack | Canary(steps...) -> Promoted]`.
    /// Any error during `Canary` or `promote` restores `IncumbentOnly` and destroys the candidate.
    pub async fn run_promotion_cycle(
        &self,
        candidate_name: &str,
        patch: ExecSpec,
        shadow_timeout: Duration,
        canary_settle_window: Duration,
    ) -> Result<PromotionOutcome> {
        let start_gen = self.cancel_gen();
        let mut run = self.propose_candidate(candidate_name, patch).await?;
        let candidate_id = run.candidate.id.clone();

        let decision = match self
            .evaluate_shadow_until_decision(&mut run, shadow_timeout)
            .await
        {
            Ok(d) => d,
            Err(err) => {
                let _ = self
                    .rollback_candidate_with_detail(&candidate_id, &err.to_string(), None)
                    .await;
                return Err(err);
            }
        };

        let summary = match decision {
            ShadowDecision::RolledBack(trace) => {
                return Ok(PromotionOutcome::RolledBack {
                    candidate_id,
                    reason: trace.reason.clone(),
                    trace: Some(trace),
                });
            }
            ShadowDecision::Passed(summary) => summary,
        };

        let mut candidate = run.candidate;
        let steps = self.policy.canary_steps.clone();
        for weight in steps {
            if self.cancel_gen() != start_gen {
                let _ = self
                    .rollback_candidate_with_detail(
                        &candidate.id,
                        "cancelled by manual rollback",
                        None,
                    )
                    .await;
                return Ok(PromotionOutcome::RolledBack {
                    candidate_id: candidate.id,
                    reason: "cancelled by manual rollback".to_string(),
                    trace: None,
                });
            }
            let mut canary_events = match self.advance_canary(&mut candidate, weight).await {
                Ok(ev) => ev,
                Err(err) => {
                    let _ = self
                        .rollback_candidate_with_detail(&candidate.id, &err.to_string(), None)
                        .await;
                    return Err(err);
                }
            };
            match self
                .check_canary_health(&candidate.id, &mut canary_events, canary_settle_window)
                .await
            {
                Ok(Some(reason)) => {
                    return Ok(PromotionOutcome::RolledBack {
                        candidate_id: candidate.id,
                        reason,
                        trace: None,
                    });
                }
                Ok(None) => {}
                Err(err) => {
                    let _ = self
                        .rollback_candidate_with_detail(&candidate.id, &err.to_string(), None)
                        .await;
                    return Err(err);
                }
            }
        }

        if self.cancel_gen() != start_gen {
            let _ = self
                .rollback_candidate_with_detail(
                    &candidate.id,
                    "cancelled by manual rollback before promotion",
                    None,
                )
                .await;
            return Ok(PromotionOutcome::RolledBack {
                candidate_id: candidate.id,
                reason: "cancelled by manual rollback before promotion".to_string(),
                trace: None,
            });
        }

        let golden_point = match self.promote(candidate.clone()).await {
            Ok(pt) => pt,
            Err(err) => {
                let _ = self
                    .rollback_candidate_with_detail(&candidate.id, &err.to_string(), None)
                    .await;
                return Err(err);
            }
        };

        Ok(PromotionOutcome::Promoted {
            candidate,
            golden_point_id: golden_point.0,
            summary,
        })
    }

    #[allow(clippy::result_large_err)]
    async fn probe_invariant(&self, candidate: &MachineHandle) -> Result<(), FailureTrace> {
        const MAX_INVARIANT_BODY_BYTES: usize = 1024 * 1024;
        let oracle = DiffOracle::new(self.oracle_config.clone());
        let url = format!("{}{}", candidate.endpoint, self.policy.invariant_path);
        let start = Instant::now();
        match self.http.get(&url).send().await {
            Ok(mut resp) => {
                let status = resp.status().as_u16();
                let mut body = Vec::new();
                while let Some(chunk_res) = resp.chunk().await.transpose() {
                    match chunk_res {
                        Ok(chunk) => {
                            if body.len().saturating_add(chunk.len()) > MAX_INVARIANT_BODY_BYTES {
                                let sample = ResponseSample {
                                    status: 0,
                                    body: format!(
                                        "invariant response exceeded {MAX_INVARIANT_BODY_BYTES} bytes"
                                    )
                                    .into_bytes(),
                                    latency_ms: start.elapsed().as_millis() as u64,
                                };
                                return oracle.verify_invariant(&self.policy.invariant_path, &sample);
                            }
                            body.extend_from_slice(&chunk);
                        }
                        Err(err) => {
                            let sample = ResponseSample {
                                status: 0,
                                body: err.to_string().into_bytes(),
                                latency_ms: start.elapsed().as_millis() as u64,
                            };
                            return oracle.verify_invariant(&self.policy.invariant_path, &sample);
                        }
                    }
                }
                let sample = ResponseSample {
                    status,
                    body,
                    latency_ms: start.elapsed().as_millis() as u64,
                };
                oracle.verify_invariant(&self.policy.invariant_path, &sample)
            }
            Err(err) => {
                let sample = ResponseSample {
                    status: 0,
                    body: err.to_string().into_bytes(),
                    latency_ms: start.elapsed().as_millis() as u64,
                };
                oracle.verify_invariant(&self.policy.invariant_path, &sample)
            }
        }
    }
}
