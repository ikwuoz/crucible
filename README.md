# Crucible

**CoW-Forked JIT Service Engine built on [Virtax](https://github.com/boxd-sh/virtax).**

Crucible turns any stateful service running inside a Virtax microVM into an invariant-gated, self-rewriting JIT service:

1. **Fork live state in milliseconds** — captures a Virtax **Point** (CoW memory + disk snapshot) of the running incumbent microVM and forks an isolated candidate microVM.
2. **Fence candidate egress** — attaches the candidate fork to an eBPF-governed Virtax **Network** with egress denied so shadow-tested code cannot leak secrets or trigger external side effects.
3. **Shadow-mirror live traffic** — `crucible-proxy` asynchronously mirrors live HTTP traffic to the candidate while returning only incumbent responses to users.
4. **Verify via Diff Oracle** — `crucible-oracle` grades response diffs, p95 latency, and state invariants. Failures kill the fork with **0% user error rate** and emit a structured `FailureTrace` back to the coding agent; passes trigger progressive canary cutover (`10% → 50% → 100%`) and promote a new golden Point.

See [SPEC.md](./SPEC.md) for the full architecture, state machine, and 3-day hackathon build plan.

## Workspace Layout

- `crates/crucible-virtax` — `VirtaxBackend` trait, `RealVirtaxBackend` (Virtax SDK), and `MockVirtaxBackend` (local dev/tests)
- `crates/crucible-oracle` — Deterministic HTTP/JSON diff oracle, latency gates, invariant probes, `FailureTrace` output
- `crates/crucible-proxy` — Tokio + Hyper L7 shadow-mirroring & progressive canary proxy
- `crates/crucibled` — Control plane daemon + `crucible` CLI
- `crates/demo-service` — Stateful SQLite ledger API for live demo & load testing

## Quickstart

```bash
cargo check --workspace
cargo test --workspace
```
