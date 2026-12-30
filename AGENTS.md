# Crucible — Agent & Engineering Guidelines

## Project Overview
`crucible` is a Rust CoW-forked JIT service control plane built for the **Virtax Holiday Hackathon** (deadline: **Jan 2, 2027**). Read `SPEC.md` before starting any milestone.

## Architecture Principles
- **Trait-first Virtax abstraction**: All microVM lifecycle operations (`snapshot_point`, `fork_from_point`, `attach_egress_fence`, `exec_in_vm`, `destroy_vm`) MUST go through the `VirtaxBackend` trait in `crates/crucible-virtax`. Never couple `crucible-proxy`, `crucible-oracle`, or `crucibled` directly to Linux/KVM syscalls so the entire control plane compiles and tests cleanly on macOS via `MockVirtaxBackend`.
- **Zero user blast radius in Shadow mode**: The L7 proxy MUST never block the live client response waiting on the shadow candidate or oracle. Mirror asynchronously with bounded channels and strict timeouts so a hung or crashing candidate fork cannot degrade incumbent latency.
- **Deterministic oracle**: `crucible-oracle` must be pure, deterministic, and heavily unit-tested (status mismatch, JSON structural diff with ignore-paths, latency budget regressions, invariant failures).
- **No secrets in candidate VMs**: Any credentials or outbound integrations belong in the proxy/control plane, never injected into forked candidate VMs.

## Rust Conventions
- Workspace edition: `2024` (or `2021` if any `virtax` dependency requires it; keep `Cargo.toml` consistent).
- Async runtime: `tokio` (multi-threaded) + `hyper` / `axum` + `arc-swap` for lock-free proxy route transitions.
- Error handling: `thiserror` in library crates (`crucible-virtax`, `crucible-oracle`, `crucible-proxy`), `anyhow` in binaries (`crucibled`, `demo-service`).
- Observability: `tracing` + `tracing-subscriber` (structured fields: `vm_id`, `point_id`, `phase`, `req_id`, `diff_status`).
- Always verify changes with `cargo check --workspace` and `cargo test --workspace`.

## Dev & Test Workflow
- **Local (macOS)**: Develop and test with `MockVirtaxBackend` (`cargo test --workspace`).
- **Remote (Linux KVM boxd machine)**: Run real Virtax microVM integration tests with `--features real-virtax` (or `CRUCIBLE_BACKEND=virtax`).
- Keep commits small, focused per milestone, and avoid adding unnecessary dependencies or UI bloat — hackathon judging is strictly engineering-first.
