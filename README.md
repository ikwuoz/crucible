# Crucible

**CoW-Forked JIT Service Engine built on [Virtax](https://github.com/boxd-sh/virtax).**

> *A solid vessel that holds liquid software under live fire before cutover.*

Crucible turns any stateful service running inside a Virtax microVM into an invariant-gated, self-rewriting JIT service. When an AI coding agent (or developer) proposes a code change or optimization, Crucible:

1. **Forks live state in milliseconds** — captures a Virtax **Point** (CoW memory + disk snapshot) of the running incumbent microVM and forks an isolated candidate microVM with zero upfront data copy.
2. **Fences candidate egress via eBPF** — attaches each candidate fork to a dedicated Virtax **Network** with egress denied so shadow-tested code cannot leak secrets, hit external APIs, or reach the incumbent.
3. **Shadow-mirrors live traffic with zero blast radius** — `crucible-proxy` asynchronously mirrors live HTTP traffic to the candidate while returning only incumbent responses to clients.
4. **Verifies via a deterministic Diff Oracle** — `crucible-oracle` grades HTTP status, canonical JSON diffs (with configurable `ignore_paths`), p95 latency budgets, and state invariants (`GET /__invariant`). Failures kill the fork with **0% user error rate** and emit a structured `FailureTrace` JSON back to the agent; passes trigger progressive canary cutover (`10% -> 50% -> 100%`) and snapshot a new golden Point.

See [SPEC.md](./SPEC.md) for the full design specification and milestone plan.

---

## System Architecture

```mermaid
flowchart TB
    Clients["Live HTTP Clients / oha Load"]

    subgraph Edge["Edge & Routing Layer (crucible-proxy)"]
        Proxy["L7 Proxy (Tokio + Hyper + ArcSwap)"]
        Journal["Snapshot Barrier & Catch-Up Journal"]
        Proxy --- Journal
    end

    subgraph Virtax["Virtax KVM & eBPF Data Plane (crucible-virtax)"]
        Incumbent["Incumbent MicroVM (App + SQLite)"]
        Point["Virtax Point (CoW RAM + Disk Snapshot)"]
        Candidate["Candidate MicroVM (Patched + Isolated eBPF Net)"]
        Incumbent -->|"42-139 ms CoW capture"| Point
        Point -->|"185-230 ms CoW fork"| Candidate
    end

    subgraph Control["Control Plane & Verification (crucibled + crucible-oracle)"]
        Oracle["Diff Oracle (Status / JSON Diff / p95 / Invariant)"]
        Engine["Promotion Engine (Control API + SSE)"]
        Agent["Coding Agent (crucible agent-loop)"]
    end

    Clients --> Proxy
    Proxy -->|"100% live (user response)"| Incumbent
    Proxy -.->|"async shadow mirror / canary"| Candidate
    Incumbent --> Oracle
    Candidate --> Oracle
    Oracle -->|"FAIL: FailureTrace JSON"| Agent
    Oracle -->|"PASS: N reqs + p95 + invariant"| Engine
    Agent -->|"POST /propose (fixed build)"| Engine
    Engine -->|"atomic swap: 10% -> 50% -> 100%"| Proxy
    Engine -.->|"rollback kills fork / promote saves golden Point"| Virtax

    classDef client fill:#1e293b,stroke:#64748b,color:#f8fafc
    classDef edge fill:#1d4ed8,stroke:#60a5fa,color:#eff6ff
    classDef vm fill:#0f766e,stroke:#2dd4bf,color:#f0fdfa
    classDef point fill:#4338ca,stroke:#818cf8,color:#eef2ff
    classDef control fill:#334155,stroke:#94a3b8,color:#f8fafc
    classDef oracle fill:#b45309,stroke:#fbbf24,color:#fffbeb

    class Clients client
    class Proxy,Journal edge
    class Incumbent,Candidate vm
    class Point point
    class Engine,Agent control
    class Oracle oracle
```

## Promotion State Machine

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> Forking : propose candidate
    Forking --> Patching : CoW Point + eBPF net ready
    Patching --> Shadowing : binary patched & healthy
    Shadowing --> RolledBack : diff mismatch / 5xx / invariant fail
    Shadowing --> Canary : N shadow passes + p95 & invariant OK
    Canary --> RolledBack : canary regression / invariant fail
    Canary --> Promoted : 10% -> 50% -> 100% green + golden Point
    RolledBack --> Idle : kill fork + emit FailureTrace to agent
    Promoted --> Idle : swap incumbent + retire old VM
```

---

## Measured Live Virtax Benchmarks

Measured on a 16 vCPU / 31 GiB Ubuntu 24.04 KVM host running real Virtax microVMs (`crucible-base` `ubuntu:24.04` rootfs) against the stateful SQLite `demo-service` ledger under continuous [`oha`](https://github.com/hatoo/oha) load (`./proofs/load_test_oha.sh`):

| Metric | Measured Result |
|---|---|
| Virtax Point capture (memory + disk CoW) | **42–139 ms** (`57–66 ms` golden Point) |
| CoW microVM fork + direct eBPF endpoint | **185–230 ms** |
| Binary patch + restart + `/health` ready | **119–135 ms** (~395–443 ms total fork-to-shadow) |
| Continuous `oha` load (`-c 16 -q 80 -z 24s -w`) | **1,921 / 1,921 HTTP 200 (0.00% error rate)** |
| Concurrent stateful `POST /transfer` writes | **143 / 143 HTTP 200 (0.00% error rate)** |
| Attempt 1 (`cand-v1-buggy` balance bug) | Caught on `$.from_balance`, rolled back with **0 user errors** |
| Attempt 2 (`cand-v2-optimized`) `/report` latency | **p50 `82.91 ms -> 1.84 ms`**, **p95 `83.85 ms -> 2.43 ms` (`34.4x` speedup)** |
| Post-promotion SQLite ledger invariant | `GET /__invariant` -> `ok: true, total_balance: 30000` |
| eBPF shadow network isolation (Cycles 1 & 2) | External (`1.1.1.1:80`) and incumbent probes blocked (`exit 124`) |

---

## Stateful Cutover & Zero-Split-Brain Design

Shadow-testing a stateful service requires keeping incumbent and candidate state aligned without stalling live traffic or losing writes:

1. **Snapshot Mutation Barrier**: Before capturing the Virtax Point, `crucible-proxy` briefly drains in-flight mutating requests (`POST`/`PUT`/`PATCH`/`DELETE`) so the SQLite WAL and in-memory state are quiescent at the exact snapshot boundary.
2. **Catch-Up Journal**: Mutating requests arriving while the candidate is forking and patching are recorded in a bounded journal and replayed to the candidate in order before shadow grading begins.
3. **Lockstep Shadowing**: Live requests return immediately from the incumbent while bounded async channels mirror reads and writes to the candidate. A slow or crashing candidate never blocks live clients.
4. **Single-Writer, Mirrored Canary (`10% -> 50% -> 100%`)**: During canary ramp, read traffic splits progressively by weight (`10%`, `50%`, `100%`) while mutations continue through the single-writer incumbent and mirror synchronously-ordered to the candidate, eliminating split-brain.
5. **Drained Cutover**: Before atomic `100%` incumbent swap, `crucible-proxy` pre-drains pending mirror jobs (down to `<= 8` unlocked, then a 500 ms locked ceiling) and refreshes its upstream HTTP connection pool so recycled Virtax IPs never hit stale keep-alive sockets.

## Security & Isolation Model

- **Per-VM Dedicated eBPF Networks**: Every candidate fork (including post-promotion Cycle 2+ candidates) runs on its own isolated Virtax network with egress blocked and cross-network access denied.
- **No Secrets in Candidate VMs**: Credentials stay in the control plane/proxy; an environment blocklist prevents secret leakage into candidate processes.
- **Hardened Control Plane**: Optional Bearer authentication (`--control-token` / `CRUCIBLE_CONTROL_TOKEN`), `--allowed-binary-dir` path canonicalization for proposed binaries, `reqwest::redirect::Policy::none()` on all internal HTTP clients, and bounded `FailureTrace` payloads.

---

## Workspace Layout

| Crate | Responsibility |
|---|---|
| `crates/crucible-virtax` | `VirtaxBackend` async trait, `RealVirtaxBackend` (official `virtax` Rust SDK for Machines, Points, eBPF Networks), and `MockVirtaxBackend` (macOS/local dev & CI). |
| `crates/crucible-oracle` | Deterministic `DiffOracle`: HTTP status check, canonical JSON structural diff with `ignore_paths`, p95 latency gate, invariant verification, and bounded `FailureTrace` JSON. |
| `crates/crucible-proxy` | Tokio + Hyper L7 proxy with `ArcSwap` lock-free routing (`IncumbentOnly`, `ShadowMirror`, `Canary`), snapshot barrier, catch-up journal, and drained cutover. |
| `crates/crucibled` | Control plane daemon, HTTP Control API + SSE (`/health`, `/status`, `/propose`, `/rollback`, `/events`), live terminal dashboard, and `crucible` CLI (`serve`, `status`, `propose`, `agent-loop`). |
| `crates/demo-service` | Stateful SQLite ledger API (`/health`, `/balance/:account`, `/transfer`, `/report`, `/__invariant`) with configurable slow baseline, buggy variant, and optimized variant. |
| `proofs/` | Automated Virtax + `oha` load proof (`proofs/load_test_oha.sh`) and interactive live TUI demo launcher (`proofs/demo_tui_oha.sh`). |

---

## Quickstart & Reproduction

### 1. Local Build & Test (macOS or Linux, Mock Backend)

```bash
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

### 2. Run the Self-Healing Agent Loop Locally (Mock Backend)

```bash
cargo build --bin demo-service --bin crucible
./target/debug/crucible agent-loop --backend mock --binary ./target/debug/demo-service
```

### 3. Live Virtax End-to-End Integration Test (Linux KVM + Virtax)

Requires `VIRTAX_API`, `VIRTAX_API_KEY`, and a cached `crucible-base` (`ubuntu:24.04`) disk on the Virtax cluster:

```bash
cargo test -p crucibled --features real-virtax --test e2e_real_virtax -- --ignored --nocapture
```

### 4. Automated Live `oha` Load Proof (Real Virtax)

Boots `demo-service` on a real Virtax microVM, drives continuous `oha` load + concurrent `POST /transfer` writes, verifies buggy rollback (`0%` user errors) and optimized promotion (`34x` `/report` p95 speedup), and verifies zero leaked Virtax resources:

```bash
./proofs/load_test_oha.sh
```

For an interactive live-updating `oha` latency TUI chart suitable for screen recording:

```bash
./proofs/demo_tui_oha.sh
```

### 5. Standalone Control Plane Daemon & CLI

```bash
# Terminal 1: start L7 proxy (:8080) + Control API (:9090)
./target/debug/crucible serve \
  --backend mock \
  --binary ./target/debug/demo-service \
  --listen 127.0.0.1:8080 \
  --control-listen 127.0.0.1:9090

# Terminal 2: inspect status or propose a candidate rewrite
./target/debug/crucible status --control-url http://127.0.0.1:9090
./target/debug/crucible propose \
  --control-url http://127.0.0.1:9090 \
  --name cand-optimized \
  --env DEMO_VARIANT=optimized \
  --env DEMO_REPORT_DELAY_MS=0 \
  --wait
```
