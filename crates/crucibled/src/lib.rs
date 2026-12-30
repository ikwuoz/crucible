use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use crucible_oracle::{
    DiffOracle, FailureTrace, OracleConfig, OracleSession, ResponseSample, SessionSummary,
};
use crucible_proxy::{CrucibleProxy, ProxyEvent, RouteMode, RoutingState};
use crucible_virtax::{EgressPolicy, ExecSpec, MachineHandle, PointId, VirtaxBackend};
use serde::{Deserialize, Serialize};
use tokio::sync::{RwLock, broadcast};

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
}

#[derive(Debug, Clone)]
pub enum ShadowDecision {
    Passed(SessionSummary),
    RolledBack(FailureTrace),
}

pub struct ControlPlane<B: VirtaxBackend> {
    backend: Arc<B>,
    proxy: CrucibleProxy,
    incumbent: RwLock<MachineHandle>,
    phase: RwLock<PromotionPhase>,
    oracle_config: OracleConfig,
    policy: PromotionPolicy,
    http: reqwest::Client,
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
            .build()?;

        Ok(Self {
            backend,
            proxy,
            incumbent: RwLock::new(incumbent),
            phase: RwLock::new(PromotionPhase::Idle),
            oracle_config,
            policy,
            http,
        })
    }

    pub fn proxy(&self) -> &CrucibleProxy {
        &self.proxy
    }

    pub async fn phase(&self) -> PromotionPhase {
        self.phase.read().await.clone()
    }

    pub async fn incumbent(&self) -> MachineHandle {
        self.incumbent.read().await.clone()
    }

    async fn set_phase(&self, phase: PromotionPhase) {
        tracing::info!(?phase, "promotion phase transition");
        *self.phase.write().await = phase;
    }

    /// Snapshots the live incumbent, CoW-forks an egress-fenced candidate, patches it via
    /// `exec_in_vm`, subscribes to proxy events *before* enabling shadow mirroring, and swaps
    /// the proxy into `ShadowMirror` mode.
    pub async fn propose_candidate(
        &self,
        candidate_name: &str,
        patch: ExecSpec,
    ) -> Result<CandidateRun> {
        let incumbent = self.incumbent().await;

        self.set_phase(PromotionPhase::Forking).await;
        let source_point = self
            .backend
            .snapshot_point(&incumbent.id, &format!("pre-{candidate_name}"))
            .await
            .context("failed to snapshot incumbent point")?;

        let mut candidate = self
            .backend
            .fork_from_point(&source_point, candidate_name, true)
            .await
            .context("failed to fork candidate from point")?;

        self.backend
            .attach_egress_fence(&candidate.id, EgressPolicy::DenyAll)
            .await
            .context("failed to attach egress fence to candidate")?;
        candidate.egress_policy = EgressPolicy::DenyAll;

        self.set_phase(PromotionPhase::Patching).await;
        if let Err(err) = self.backend.exec_in_vm(&candidate.id, &patch).await {
            let _ = self.backend.destroy_vm(&candidate.id).await;
            self.set_phase(PromotionPhase::RolledBack).await;
            return Err(err).context("failed to patch candidate VM");
        }

        // Subscribe BEFORE swapping proxy into ShadowMirror so early requests are never missed.
        let events = self.proxy.subscribe_events();
        self.set_phase(PromotionPhase::Shadowing).await;
        self.proxy.swap_routing(RoutingState {
            incumbent_url: incumbent.endpoint,
            mode: RouteMode::ShadowMirror {
                candidate_url: candidate.endpoint.clone(),
            },
        });

        Ok(CandidateRun {
            candidate,
            source_point,
            events,
        })
    }

    /// Evaluates shadow mirror events until either a failure triggers immediate rollback or
    /// `shadow_pass_threshold` passes are reached and both `/__invariant` and the p95 latency
    /// gate pass.
    pub async fn evaluate_shadow_until_decision(
        &self,
        run: &mut CandidateRun,
        timeout: Duration,
    ) -> Result<ShadowDecision> {
        let mut session = OracleSession::new(self.oracle_config.clone());
        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                anyhow::bail!(
                    "timed out waiting for shadow decision (passed={}/{})",
                    session.passed(),
                    self.policy.shadow_pass_threshold
                );
            }

            let evt = tokio::time::timeout(remaining, run.events.recv())
                .await
                .context("timed out waiting for next shadow event")?
                .context("proxy event channel closed")?;

            match evt {
                ProxyEvent::ShadowFailed(trace) => {
                    session.record_failure(trace.clone());
                    self.rollback_candidate(&run.candidate.id).await?;
                    return Ok(ShadowDecision::RolledBack(trace));
                }
                ProxyEvent::ShadowPassed {
                    incumbent_latency_ms,
                    candidate_latency_ms,
                    ..
                } => {
                    session.record_pass(incumbent_latency_ms, candidate_latency_ms);
                    if session.passed() >= self.policy.shadow_pass_threshold {
                        if let Err(trace) = self.probe_invariant(&run.candidate).await {
                            self.rollback_candidate(&run.candidate.id).await?;
                            return Ok(ShadowDecision::RolledBack(trace));
                        }
                        if let Err(trace) = session.evaluate_latency_gate() {
                            self.rollback_candidate(&run.candidate.id).await?;
                            return Ok(ShadowDecision::RolledBack(trace));
                        }
                        return Ok(ShadowDecision::Passed(session.summary()));
                    }
                }
                ProxyEvent::CanaryError { .. } => {}
            }
        }
    }

    /// Lifts the candidate's egress fence (when leaving Shadowing), subscribes to canary events
    /// before swapping, and transitions the proxy to `Canary { weight_pct }`.
    pub async fn advance_canary(
        &self,
        candidate: &mut MachineHandle,
        weight_pct: u8,
    ) -> Result<broadcast::Receiver<ProxyEvent>> {
        if candidate.egress_policy != EgressPolicy::AllowAll {
            self.backend
                .attach_egress_fence(&candidate.id, EgressPolicy::AllowAll)
                .await
                .context("failed to lift egress fence for canary")?;
            candidate.egress_policy = EgressPolicy::AllowAll;
        }

        let incumbent = self.incumbent().await;
        // Subscribe before swapping so any immediate canary regression is captured.
        let events = self.proxy.subscribe_events();
        self.set_phase(PromotionPhase::Canary { weight_pct }).await;
        self.proxy.swap_routing(RoutingState {
            incumbent_url: incumbent.endpoint,
            mode: RouteMode::Canary {
                candidate_url: candidate.endpoint.clone(),
                weight_pct,
            },
        });
        Ok(events)
    }

    /// Checks queued canary events (waiting briefly up to `settle_window`) and automatically rolls
    /// back to `IncumbentOnly` + destroys the candidate if any `CanaryError` is observed.
    pub async fn check_canary_health(
        &self,
        candidate_id: &str,
        events: &mut broadcast::Receiver<ProxyEvent>,
        settle_window: Duration,
    ) -> Result<Option<String>> {
        let deadline = tokio::time::Instant::now() + settle_window;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            match tokio::time::timeout(remaining, events.recv()).await {
                Ok(Ok(ProxyEvent::CanaryError { reason, .. })) => {
                    tracing::warn!(vm_id = %candidate_id, %reason, "canary regression detected; rolling back");
                    self.rollback_candidate(candidate_id).await?;
                    return Ok(Some(reason));
                }
                Ok(Ok(_)) => continue,
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => continue,
                Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => return Ok(None),
            }
        }
    }

    /// Snapshots the winning candidate as the new golden Point, swaps it to be the sole incumbent,
    /// and destroys the retired incumbent VM.
    pub async fn promote(&self, mut candidate: MachineHandle) -> Result<PointId> {
        if candidate.egress_policy != EgressPolicy::AllowAll {
            self.backend
                .attach_egress_fence(&candidate.id, EgressPolicy::AllowAll)
                .await
                .context("failed to lift egress fence on promotion")?;
            candidate.egress_policy = EgressPolicy::AllowAll;
        }

        let golden_point = self
            .backend
            .snapshot_point(&candidate.id, "golden-promoted")
            .await
            .context("failed to snapshot promoted golden point")?;

        self.proxy.swap_routing(RoutingState {
            incumbent_url: candidate.endpoint.clone(),
            mode: RouteMode::IncumbentOnly,
        });

        let old_incumbent = {
            let mut guard = self.incumbent.write().await;
            std::mem::replace(&mut *guard, candidate)
        };

        let _ = self.backend.destroy_vm(&old_incumbent.id).await;
        self.set_phase(PromotionPhase::Promoted).await;
        tracing::info!(
            old_vm_id = %old_incumbent.id,
            point_id = %golden_point.0,
            "promoted candidate to incumbent"
        );
        Ok(golden_point)
    }

    pub async fn rollback_candidate(&self, candidate_id: &str) -> Result<()> {
        let incumbent = self.incumbent().await;
        self.proxy.swap_routing(RoutingState {
            incumbent_url: incumbent.endpoint,
            mode: RouteMode::IncumbentOnly,
        });
        let _ = self.backend.destroy_vm(candidate_id).await;
        self.set_phase(PromotionPhase::RolledBack).await;
        tracing::warn!(vm_id = %candidate_id, "rolled back candidate and restored IncumbentOnly");
        Ok(())
    }

    async fn probe_invariant(&self, candidate: &MachineHandle) -> Result<(), FailureTrace> {
        let oracle = DiffOracle::new(self.oracle_config.clone());
        let url = format!("{}{}", candidate.endpoint, self.policy.invariant_path);
        let start = Instant::now();
        match self.http.get(&url).send().await {
            Ok(resp) => {
                let status = resp.status().as_u16();
                let body = resp.bytes().await.map(|b| b.to_vec()).unwrap_or_default();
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
