# Crucible — CoW-Forked JIT Service Engine on Virtax

> *A solid vessel that holds liquid software under live fire before cutover.*

**Crucible** is a Rust control plane and L7 shadow-mirroring proxy built on **Virtax** microVMs. It turns any stateful service into a self-rewriting, invariant-gated **JIT service**: when an AI agent (or developer) proposes a code rewrite or schema migration, Crucible CoW-forks the live running microVM (memory + disk) in milliseconds via a Virtax **Point**, fences candidate egress via Virtax **eBPF Networks**, shadow-mirrors live production traffic to both the incumbent and forked candidate, verifies every response and state invariant through a deterministic **Diff Oracle**, and either promotes progressively (`shadow → canary → cutover`) or kills the fork with **0% user error rate** and feeds the exact failing trace back to the agent.

---

## 1. Why Virtax (and Why Containers Can't Do This)

Containers can hot-swap stateless binaries, but they cannot cheaply shadow-test an agent's rewrite or DB migration against **live in-memory and embedded disk state** without duplicating storage or risking production data.

Crucible leans directly on Virtax's four native primitives:
1. **Machines**: Runs the incumbent service microVM and isolated candidate microVMs.
2. **Points (CoW Snapshots)**: Captures the running incumbent's exact memory + disk state (~0.27s) and forks a candidate microVM from that Point with zero upfront data copy.
3. **Networks (eBPF-governed)**: Attaches candidate forks to an **egress-fenced shadow network** so shadow-tested code can never hit external APIs, webhooks, or payment rails, and holds no production secrets.
4. **Disks / State Continuity**: Once a candidate passes shadow verification, Crucible transitions traffic progressively and snapshots the winning VM as the new golden Point.

---

## 2. System Architecture

```
                     Live Client Traffic (HTTP)
                                │
                                ▼
               ┌─────────────────────────────────┐
               │       crucible-proxy (L7)       │
               │  Solid Edge Proxy + Secret Vault │
               └───────┬─────────────────┬───────┘
                       │ 100% live       │ async mirror (shadow)
                       │ (user gets      │ OR weighted % (canary)
                       │  this response) │
                       ▼                 ▼
          ┌──────────────────┐     ┌──────────────────────┐
          │  Incumbent VM    │     │  Candidate Fork VM   │
          │  (Virtax Machine)│     │  (CoW from Point)    │
          │  [App + SQLite]  │     │  [Patched + SQLite]  │
          └────────┬─────────┘     │  [eBPF Egress Deny]  │
                   │               └──────────┬───────────┘
                   │                          │
                   └──────────┬───────────────┘
                              ▼
               ┌─────────────────────────────────┐
               │         crucible-oracle         │
               │  Status/JSON Diff + p95 Gate +  │
               │  State Invariant Checks         │
               └──────────┬───────────────┬──────┘
                          │ FAIL          │ PASS (N reqs)
                          ▼               ▼
              Kill fork (0% user      Canary ramp:
              impact) + emit          10% → 50% → 100%
              FailureTrace JSON       Snapshot new Point
              back to Agent           Retire old VM
```

---

## 3. Core Components (Rust Workspace)

| Crate | Responsibility |
|---|---|
| `crates/crucible-virtax` | `VirtaxBackend` async trait with two implementations: `RealVirtaxBackend` (using official `virtax` Rust SDK / `vx` API for Machines, Points, eBPF Networks) and `MockVirtaxBackend` (local process + CoW/copy disk dir for macOS dev & unit tests). |
| `crates/crucible-proxy` | High-throughput Tokio + Hyper L7 reverse proxy supporting `IncumbentOnly`, `ShadowMirror`, and `Canary { weight_pct }` modes, request cloning, latency recording, and live atomic route swaps (`ArcSwap`). |
| `crates/crucible-oracle` | Deterministic `DiffOracle`: HTTP status equality, canonical JSON structural diff with configurable `ignore_paths` (e.g., `$.timestamp`, `$.request_id`), latency budget (`candidate_p95 <= incumbent_p95 * max_ratio`), and pluggable invariant probes (e.g., `GET /__invariant` conservation-of-balance check). Emits structured `FailureTrace` JSON for coding agents. |
| `crates/crucibled` | Control plane daemon + `crucible` CLI driving the promotion state machine (`Idle → Forking → Patching → Shadowing → Canary → Promoted \| RolledBack`), HTTP control API, and live terminal status view. |
| `crates/demo-service` | Realistic stateful SQLite HTTP service (ledger/order API) with an intentionally slow endpoint and a strict balance-conservation invariant for the 3-minute demo. |

---

## 4. State Machine & Promotion Policy

```
Idle ──(propose candidate)──▶ Forking (Virtax Point + CoW fork + eBPF egress fence)
  │
  ▼
Patching (inject candidate binary/migration into fork, restart service inside fork)
  │
  ▼
Shadowing (mirror 100% of live traffic; user only sees Incumbent; Oracle grades every pair)
  ├── any diff mismatch / invariant violation / 5xx ──▶ RolledBack (kill fork, emit FailureTrace)
  └── N consecutive passes & p95 improved ────────────▶ Canary (10% → 50% → 100%)
                                                          ├── regression ──▶ RolledBack
                                                          └── green ───────▶ Promoted (snapshot new Point, swap incumbent)
```

### Handling Stateful Divergence During Shadow → Canary
- In **Shadowing**, the forked candidate starts from an exact CoW snapshot of the incumbent's live disk + memory, receiving the exact same live stream of reads/writes in lockstep while isolated.
- For the hackathon demo, **write-heavy promotion** takes a brief drain-and-re-fork (or cutover on idempotent/read-heavy endpoints, plus explicit write-barrier drain for stateful cutover) so there is zero split-brain between shadow and 100% cutover. Documenting this trade-off explicitly scores points with infrastructure judges.

---

## 5. 3-Day Execution Milestones (Dec 30 – Jan 2)

### Milestone 1 (Day 1 — Local on macOS + Antigravity IDE)
- [x] Implement `crucible-oracle` (canonical JSON diff, ignore paths, latency gate, `FailureTrace` JSON, thorough unit tests).
- [x] Implement `crucible-proxy` (Hyper/Tokio proxy with `ArcSwap` routing state, async shadow mirroring, canary percentage split, live metrics).
- [x] Implement `demo-service` (SQLite ledger API with `/transfer`, `/balance`, `/report` slow endpoint, and `/__invariant`).
- [x] Implement `MockVirtaxBackend` so the full loop (`fork → patch → shadow fail → rollback → patch fix → shadow pass → canary → promote`) runs end-to-end on macOS with `cargo test`.

### Milestone 2 (Day 2 — Linux KVM Server on boxd + Real Virtax)
- [x] Install `virtax` on the granted 16 vCPU × 32 GiB `boxd` Linux machine.
- [x] Implement `RealVirtaxBackend` using the official `virtax` Rust SDK / `vx` API:
  - Create incumbent microVM running `demo-service`.
  - Capture Virtax **Point** and CoW-fork candidate microVM (<1s).
  - Attach candidate to eBPF egress-fenced Virtax **Network**.
  - Inject candidate binary & verify health inside fork.
- [x] End-to-end live test under `oha` load (`proofs/load_test_oha.sh` — 1,921 HTTP 200, 0 errors, 34.4x `/report` p95 speedup).

### Milestone 3 (Day 3 — Agent Loop + Demo Polish + Submission)
- [x] Wire a minimal agent-driver script (`crucible agent-loop`) that sends `FailureTrace` JSON to an LLM/coding agent, receives a fixed patch, and auto-retriggers a new CoW fork.
- [x] Build clean terminal dashboard output (and live SSE stream `/events`) showing fork latency, shadow pass/fail count, p95 speedup, and canary weight transitions.
- [x] Record ≤3-minute demo video (https://youtu.be/9hFQcuOqbm0) showing:
  1. Live load hitting stateful `demo-service` on Virtax.
  2. Buggy agent rewrite → Virtax CoW fork → Shadow diff catches bug on request #4 (0% user errors) → fork killed → `FailureTrace` returned.
  3. Fixed + 3x faster agent rewrite → Virtax CoW fork → 100 shadow passes → Canary `10% → 50% → 100%` → new golden Point promoted.
- [x] Polish `README.md` and add GitHub Actions CI.
- [ ] Verify public GitHub repo and submit before Jan 2, 2027.
