use std::io::IsTerminal;

use crucible_oracle::FailureTrace;
use crucible_virtax::{EgressPolicy, MachineHandle};
use serde_json::Value;

use crate::{ControlEvent, PromotionPhase, StatusSnapshot};

#[derive(Debug, Clone, Copy)]
pub struct Dashboard {
    color: bool,
}

impl Dashboard {
    pub fn auto(no_color: bool) -> Self {
        let env_no_color = std::env::var_os("NO_COLOR").is_some();
        let color = !no_color && !env_no_color && std::io::stdout().is_terminal();
        Self { color }
    }

    pub fn new(color: bool) -> Self {
        Self { color }
    }

    fn paint(&self, code: &str, text: &str) -> String {
        if self.color {
            format!("\x1b[{code}m{text}\x1b[0m")
        } else {
            text.to_string()
        }
    }

    fn bold(&self, text: &str) -> String {
        self.paint("1", text)
    }

    fn dim(&self, text: &str) -> String {
        self.paint("2", text)
    }

    fn green(&self, text: &str) -> String {
        self.paint("1;32", text)
    }

    fn yellow(&self, text: &str) -> String {
        self.paint("1;33", text)
    }

    fn red(&self, text: &str) -> String {
        self.paint("1;31", text)
    }

    fn cyan(&self, text: &str) -> String {
        self.paint("1;36", text)
    }

    fn magenta(&self, text: &str) -> String {
        self.paint("1;35", text)
    }

    pub fn render_banner(
        &self,
        backend_name: &str,
        proxy_url: &str,
        control_url: &str,
        incumbent: &MachineHandle,
    ) {
        let line = "========================================================================";
        println!("{}", self.cyan(line));
        println!(
            "{}  {}",
            self.bold("CRUCIBLE"),
            self.dim("CoW-Forked JIT Service Engine on Virtax")
        );
        println!("{}", self.cyan(line));
        println!("  Backend      : {}", self.bold(backend_name));
        println!("  L7 Proxy     : {proxy_url}");
        println!("  Control API  : {control_url}  (GET /status, POST /propose, GET /events)");
        println!(
            "  Incumbent VM : {} ({})  [egress: {:?}]",
            self.bold(&incumbent.id),
            incumbent.endpoint,
            incumbent.egress_policy
        );
        println!("{}", self.cyan(line));
    }

    pub fn render_attempt_header(
        &self,
        attempt: usize,
        max_attempts: usize,
        candidate_name: &str,
        summary: &str,
    ) {
        println!();
        println!(
            "{} {}",
            self.magenta(&format!("[AGENT ATTEMPT {attempt}/{max_attempts}]")),
            self.bold(candidate_name)
        );
        println!("  {}", self.dim(summary));
    }

    pub fn render_event(&self, event: &ControlEvent) {
        match event {
            ControlEvent::PhaseChanged { phase } => {
                let badge = match phase {
                    PromotionPhase::Idle => self.dim("IDLE"),
                    PromotionPhase::Forking => self.cyan("FORKING"),
                    PromotionPhase::Patching => self.cyan("PATCHING"),
                    PromotionPhase::Shadowing => self.yellow("SHADOWING"),
                    PromotionPhase::Canary { weight_pct } => {
                        self.magenta(&format!("CANARY {weight_pct}%"))
                    }
                    PromotionPhase::Promoted => self.green("PROMOTED"),
                    PromotionPhase::RolledBack => self.red("ROLLED BACK"),
                };
                println!("  -> Phase: {badge}");
            }
            ControlEvent::PointCaptured {
                vm_id,
                point_id,
                label,
                elapsed_ms,
            } => {
                println!(
                    "     {} point={} (from {}, label={}) in {}",
                    self.cyan("[POINT]"),
                    self.bold(point_id),
                    vm_id,
                    label,
                    self.bold(&format!("{elapsed_ms}ms"))
                );
            }
            ControlEvent::CandidateForked {
                candidate,
                point_id,
                elapsed_ms,
            } => {
                let fence = match candidate.egress_policy {
                    EgressPolicy::DenyAll | EgressPolicy::AllowLoopbackOnly => {
                        self.yellow("eBPF: DenyAll")
                    }
                    EgressPolicy::AllowAll => self.green("eBPF: AllowAll"),
                };
                println!(
                    "     {} vm={} endpoint={} from={} [{}] in {}",
                    self.cyan("[FORK] "),
                    self.bold(&candidate.id),
                    candidate.endpoint,
                    point_id,
                    fence,
                    self.bold(&format!("{elapsed_ms}ms"))
                );
            }
            ControlEvent::CandidatePatched { vm_id, elapsed_ms } => {
                println!(
                    "     {} vm={} restarted & healthy in {}",
                    self.cyan("[PATCH]"),
                    vm_id,
                    self.bold(&format!("{elapsed_ms}ms"))
                );
            }
            ControlEvent::ShadowProgress {
                passed,
                threshold,
                incumbent_ms,
                candidate_ms,
            } => {
                if *passed == 1 || *passed == *threshold || passed % 5 == 0 {
                    let bar = render_progress_bar(*passed, *threshold, 20);
                    println!(
                        "     {} {bar} {passed}/{threshold}  (incumbent={incumbent_ms}ms, candidate={candidate_ms}ms)",
                        self.yellow("[ORACLE]")
                    );
                }
            }
            ControlEvent::ShadowPassed { summary } => {
                let inc_p50 = fmt_opt_ms(summary.incumbent_p50_ms);
                let inc_p95 = fmt_opt_ms(summary.incumbent_p95_ms);
                let cand_p50 = fmt_opt_ms(summary.candidate_p50_ms);
                let cand_p95 = fmt_opt_ms(summary.candidate_p95_ms);
                let speedup = summary
                    .p95_speedup
                    .map(|s| format!("{s:.2}x"))
                    .unwrap_or_else(|| "n/a".to_string());
                println!(
                    "     {} passed={}/{}  inc(p50={inc_p50}, p95={inc_p95})  cand(p50={cand_p50}, p95={cand_p95})  speedup={}",
                    self.green("[SHADOW PASS]"),
                    summary.passed,
                    summary.passed + summary.failed,
                    self.green(&speedup)
                );
            }
            ControlEvent::CanaryAdvanced {
                vm_id,
                weight_pct,
                egress_policy,
            } => {
                let bar = render_progress_bar(u64::from(*weight_pct), 100, 10);
                println!(
                    "     {} {bar} {weight_pct:>3}% -> {}  [egress: {:?}]",
                    self.magenta("[CANARY]"),
                    vm_id,
                    egress_policy
                );
            }
            ControlEvent::RolledBack {
                vm_id,
                reason,
                trace,
            } => {
                println!(
                    "     {} killed={}  reason={}",
                    self.red("[ROLLBACK]"),
                    vm_id,
                    self.red(reason)
                );
                if let Some(tr) = trace {
                    self.render_failure_trace(tr);
                }
            }
            ControlEvent::Promoted {
                new_incumbent,
                old_incumbent_id,
                golden_point_id,
            } => {
                println!(
                    "     {} incumbent={} ({})  golden_point={}  retired={}",
                    self.green("[PROMOTED]"),
                    self.bold(&new_incumbent.id),
                    new_incumbent.endpoint,
                    self.bold(golden_point_id),
                    old_incumbent_id
                );
            }
        }
    }

    pub fn render_failure_trace(&self, trace: &FailureTrace) {
        println!("     {}", self.red("--- FailureTrace JSON (fed back to agent) ---"));
        if let Ok(pretty) = trace.to_json_pretty() {
            for line in pretty.lines() {
                println!("     {line}");
            }
        }
        println!("     {}", self.red("---------------------------------------------"));
    }

    pub fn render_status_snapshot(&self, status: &StatusSnapshot) {
        let user_err_pct = if status.metrics.total_requests == 0 {
            0.0
        } else {
            (status.metrics.incumbent_errors as f64 / status.metrics.total_requests as f64) * 100.0
        };
        println!("Phase            : {:?}", status.phase);
        println!(
            "Incumbent        : {} ({}) [egress: {:?}]",
            status.incumbent.id, status.incumbent.endpoint, status.incumbent.egress_policy
        );
        if let Some(cand) = &status.candidate {
            println!(
                "Active Candidate : {} ({}) [egress: {:?}]",
                cand.id, cand.endpoint, cand.egress_policy
            );
        }
        println!("Routing Mode     : {:?}", status.routing.mode);
        if let Some(pt) = &status.latest_point_id {
            println!("Latest Point     : {pt}");
        }
        println!(
            "Fork Timings     : point={} cow_fork={} patch={}",
            fmt_opt_ms(status.last_point_capture_ms),
            fmt_opt_ms(status.last_cow_fork_ms),
            fmt_opt_ms(status.last_patch_ms),
        );
        println!(
            "Shadow Oracle    : passed={}/{} failed={} inc_p95={} cand_p95={} speedup={}",
            status.shadow_passed,
            status.shadow_threshold,
            status.shadow_failed,
            fmt_opt_ms(status.incumbent_p95_ms),
            fmt_opt_ms(status.candidate_p95_ms),
            status
                .p95_speedup
                .map(|s| format!("{s:.2}x"))
                .unwrap_or_else(|| "n/a".to_string())
        );
        println!(
            "Live Traffic     : total={} incumbent_errors={} ({:.2}%) canary_cand={} canary_errors={}",
            status.metrics.total_requests,
            status.metrics.incumbent_errors,
            user_err_pct,
            status.metrics.canary_candidate_requests,
            status.metrics.canary_candidate_errors
        );
        println!(
            "History          : promotions={} rollbacks={}",
            status.promotions_completed, status.rollbacks_completed
        );
    }

    pub fn render_final_summary(
        &self,
        live_total: u64,
        live_errors: u64,
        status: &StatusSnapshot,
        health: &Value,
        invariant: &Value,
    ) {
        let line = "========================================================================";
        let err_rate = if live_total == 0 {
            0.0
        } else {
            (live_errors as f64 / live_total as f64) * 100.0
        };
        println!();
        println!("{}", self.green(line));
        println!("{}", self.green("  CRUCIBLE AGENT LOOP COMPLETE"));
        println!("{}", self.green(line));
        self.render_status_snapshot(status);
        println!(
            "Client Blast Rad : {live_errors}/{live_total} errors ({:.2}%)",
            err_rate
        );
        println!(
            "Post-Cutover     : variant={}  invariant_ok={}  total_balance={}",
            health["variant"], invariant["ok"], invariant["total_balance"]
        );
        println!("{}", self.green(line));
    }
}

fn render_progress_bar(current: u64, total: u64, width: usize) -> String {
    let filled = if total == 0 {
        width
    } else {
        ((current.min(total) as usize) * width) / (total as usize)
    };
    let empty = width.saturating_sub(filled);
    format!("[{}{}]", "#".repeat(filled), "-".repeat(empty))
}

fn fmt_opt_ms(v: Option<u64>) -> String {
    v.map(|ms| format!("{ms}ms"))
        .unwrap_or_else(|| "n/a".to_string())
}
