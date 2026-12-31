<p align="center">
  <img src="./docs/banner.svg" alt="Crucible — CoW-forked JIT service engine on Virtax" width="100%" />
</p>

> *A solid vessel that holds liquid software under live fire before cutover.*

Crucible turns any stateful service running inside a Virtax microVM into a self-rewriting, invariant-gated JIT service. Whenever an AI coding agent or developer proposes a rewrite, Crucible validates it against live production state and traffic before a single user sees it:

1. **Fork live state in milliseconds** — Capture a Virtax Point of the running incumbent microVM and CoW-fork an isolated candidate with zero upfront data copy.
2. **Fence candidate egress via eBPF** — Attach each candidate to a dedicated Virtax network with egress blocked so shadow code cannot leak secrets or reach external services.
3. **Shadow-mirror live traffic** — Mirror incoming HTTP requests asynchronously to the candidate while returning only incumbent responses to clients.
4. **Verify and promote progressively** — Grade status codes, JSON diffs, p95 latency, and state invariants. Failures kill the fork with **0% user errors** and return a structured `FailureTrace` to the agent; passes ramp through canary cutover (`10% → 50% → 100%`) and snapshot a new golden Point.

See [SPEC.md](./SPEC.md) for the full design specification and milestone plan.

---

## System Architecture

<p align="center">
  <img src="./docs/architecture.svg" alt="Crucible System Architecture" width="876" />
</p>

## Promotion State Machine

```mermaid
%%{init: {'themeVariables': {'fontSize': '11px'}, 'state': {'padding': 6, 'nodeSpacing': 22, 'rankSpacing': 26}}}%%
stateDiagram-v2
    direction LR
    [*] --> Idle
    Idle --> Forking : propose
    Forking --> Patching : forked
    Patching --> Shadowing : healthy
    Shadowing --> Canary : pass
    Shadowing --> RolledBack : fail
    Canary --> Promoted : 100%
    Canary --> RolledBack : fail
    RolledBack --> Idle : FailureTrace
    Promoted --> Idle : swap
```

---

## Measured Live Virtax Benchmarks

*Measured on a 16 vCPU / 31 GiB Ubuntu 24.04 KVM host running real Virtax microVMs against the stateful SQLite `demo-service` ledger under continuous [`oha`](https://github.com/hatoo/oha) load via `./proofs/load_test_oha.sh`.*

| Metric | Measured Result |
|---|---|
| Virtax Point capture (RAM + disk CoW) | **42–139 ms** (57–66 ms golden Point) |
| CoW microVM fork + eBPF endpoint | **185–230 ms** |
| Binary patch, restart, and health check | **119–135 ms** (~400 ms total fork-to-shadow) |
| Continuous `oha` load (24s, 80 req/s) | **1,921 / 1,921 HTTP 200** (0.00% errors) |
| Concurrent stateful writes (`POST /transfer`) | **143 / 143 HTTP 200** (0.00% errors) |
| Buggy candidate (`cand-v1-buggy`) | Caught on `$.from_balance`, rolled back cleanly |
| Optimized candidate `/report` latency | **p50 82.91 ms → 1.84 ms**, **p95 83.85 ms → 2.43 ms** (**34.4× speedup**) |
| Post-promotion ledger invariant | `ok: true`, `total_balance: 30000` |
| eBPF shadow network isolation (Cycles 1 & 2) | External (`1.1.1.1:80`) and incumbent probes blocked |

---

## Stateful Cutover Without Split-Brain

Shadow-testing a stateful service requires keeping incumbent and candidate state aligned without stalling live traffic or dropping writes:

1. **Snapshot mutation barrier** — Before capturing a Point, the proxy briefly drains in-flight writes so SQLite WAL and in-memory state are quiescent at the snapshot boundary.
2. **Catch-up journal** — Writes arriving while the candidate forks and patches are buffered in a bounded journal and replayed in order before shadow grading starts.
3. **Zero-blast-radius shadowing** — Clients always receive the incumbent response while bounded async channels mirror traffic to the candidate, isolating users from slow or crashing builds.
4. **Single-writer canary ramp** — Across `10% → 50% → 100%`, read traffic shifts progressively while mutations stay on the single-writer incumbent and mirror in order to the candidate.
5. **Drained cutover** — Before the atomic swap to `100%`, pending mirror jobs drain and upstream connection pools refresh so recycled Virtax IPs never hit stale keep-alive sockets.

## Security & Isolation

- **Per-VM eBPF networks** — Every candidate fork, including post-promotion Cycle 2+ candidates, runs on its own isolated Virtax network with egress and cross-network traffic denied.
- **No secrets in candidates** — Credentials remain in the control plane and proxy, enforced by an environment variable blocklist on candidate processes.
- **Hardened control plane** — Supports Bearer auth (`--control-token`), canonicalized binary sandboxing (`--allowed-binary-dir`), disabled HTTP redirects (`Policy::none()`), and bounded `FailureTrace` payloads.

---

## Workspace Layout

| Crate | Responsibility |
|---|---|
| `crates/crucible-virtax` | `VirtaxBackend` trait, `RealVirtaxBackend` using the official `virtax` Rust SDK, and `MockVirtaxBackend` for macOS/local CI. |
| `crates/crucible-oracle` | Deterministic diff oracle: HTTP status check, canonical JSON diff with ignore paths, p95 latency gate, invariant probe, and `FailureTrace` output. |
| `crates/crucible-proxy` | Tokio + Hyper L7 proxy with `ArcSwap` lock-free routing, snapshot barrier, catch-up journal, and drained cutover. |
| `crates/crucibled` | Control plane daemon, HTTP Control API + SSE stream, live terminal dashboard, and `crucible` CLI. |
| `crates/demo-service` | Stateful SQLite ledger API with slow baseline, buggy, and optimized variants for live demos and load tests. |
| `scripts/` | Real LLM coding agent (`llm_agent.py`) supporting Gemini Interactions API, Claude CLI, and OpenAI for live Rust rewrites and compiles. |
| `proofs/` | Automated Virtax + `oha` load proof (`load_test_oha.sh`) and interactive live TUI demo launcher (`demo_tui_oha.sh`). |

---

## Quickstart

### Build and Test Locally (macOS or Linux)

```bash
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

### Run the Self-Healing Agent Loop

**Scripted local demo (Mock backend):**

```bash
cargo build --bin demo-service --bin crucible
./target/debug/crucible agent-loop --backend mock --binary "$PWD/target/debug/demo-service"
```

**Real LLM code rewrite & compile (Gemini Interactions API, Claude CLI, or OpenAI):**

`scripts/llm_agent.py` patches an isolated copy of `crates/demo-service/src/lib.rs`, compiles a fresh binary with `cargo build`, and feeds Crucible's `FailureTrace` back to the LLM on rollback (`--demo-bug-first` injects a subtle `/transfer` bug on Attempt 1 to demonstrate self-healing):

```bash
export GEMINI_API_KEY="your-key"  # uses Gemini Interactions API (or sign in to `claude` / set OPENAI_API_KEY)

# Mock backend
./target/debug/crucible agent-loop \
  --backend mock \
  --binary "$PWD/target/debug/demo-service" \
  --agent-program "$PWD/scripts/llm_agent.py" \
  --agent-arg --demo-bug-first

# Real Virtax KVM microVMs
cargo build --features real-virtax --bin crucible --bin demo-service
./target/debug/crucible agent-loop \
  --backend virtax \
  --binary "$PWD/target/debug/demo-service" \
  --agent-program "$PWD/scripts/llm_agent.py" \
  --agent-arg --demo-bug-first
```

### Live Virtax End-to-End Test (Linux KVM)

Requires `VIRTAX_API`, `VIRTAX_API_KEY`, and a cached `crucible-base` (`ubuntu:24.04`) disk on the cluster:

```bash
cargo test -p crucibled --features real-virtax --test e2e_real_virtax -- --ignored --nocapture
```

### Live `oha` Load Proof & TUI Demo (Real Virtax)

Run the automated headless proof (verifies `0%` user errors, `34×` speedup, and clean cluster teardown):

```bash
./proofs/load_test_oha.sh
```

Or launch the interactive live-updating `oha` latency TUI chart for screen recording:

```bash
./proofs/demo_tui_oha.sh
```

### Standalone Control Plane Daemon & CLI

```bash
# Terminal 1: start L7 proxy (:8080) and Control API (:9090)
./target/debug/crucible serve \
  --backend mock \
  --binary ./target/debug/demo-service \
  --listen 127.0.0.1:8080 \
  --control-listen 127.0.0.1:9090

# Terminal 2: check status or propose a candidate rewrite
./target/debug/crucible status --control-url http://127.0.0.1:9090
./target/debug/crucible propose \
  --control-url http://127.0.0.1:9090 \
  --name cand-optimized \
  --env DEMO_VARIANT=optimized \
  --env DEMO_REPORT_DELAY_MS=0 \
  --wait
```

---

## Hackathon Scope

All five Rust workspace crates (`crucible-virtax`, `crucible-oracle`, `crucible-proxy`, `crucibled`, `demo-service`), `RealVirtaxBackend`, the LLM rewrite/compile agent (`scripts/llm_agent.py`), live `oha` load proofs (`proofs/`), and GitHub Actions CI were built from scratch during the **Virtax Holiday Hackathon** timeline.
