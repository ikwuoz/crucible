#!/usr/bin/env bash
# Interactive screen-recording demo launcher for Crucible + `oha` live TUI latency chart.
#
# Runs `crucible serve` + concurrent stateful `POST /transfer` traffic + the 2-step promotion
# sequence (buggy rollback -> optimized canary 10% -> 50% -> 100% -> promote) while foregrounding
# `oha`'s live updating TUI latency chart in your terminal!
#
# Usage:
#   BACKEND=virtax ./proofs/demo_tui_oha.sh    # real KVM microVMs on Virtax (default)
#   BACKEND=mock   ./proofs/demo_tui_oha.sh    # local mock backend (macOS/dev)

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

BACKEND="${BACKEND:-virtax}"
PROXY_ADDR="${PROXY_ADDR:-127.0.0.1:8080}"
CONTROL_ADDR="${CONTROL_ADDR:-127.0.0.1:9090}"
REPORT_DELAY_MS="${REPORT_DELAY_MS:-80}"
SHADOW_THRESHOLD="${SHADOW_THRESHOLD:-40}"
CANARY_SETTLE_MS="${CANARY_SETTLE_MS:-4000}"
OHA_DURATION="${OHA_DURATION:-45s}"
OHA_CONCURRENCY="${OHA_CONCURRENCY:-16}"
OHA_QPS="${OHA_QPS:-80}"

if ! command -v oha >/dev/null 2>&1; then
  echo "error: 'oha' not found in PATH. Install with: cargo install oha --locked" >&2
  exit 1
fi

TMP_DIR="$(mktemp -d)"
SERVER_PID=""
WRITER_PID=""
DRIVER_PID=""

cleanup() {
  set +e
  for pid in "$DRIVER_PID" "$WRITER_PID"; do
    if [[ -n "$pid" ]]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  if [[ -n "$SERVER_PID" ]]; then
    kill -TERM "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

echo "Building demo-service and crucible ($BACKEND)..."
cargo build -p demo-service --bin demo-service >/dev/null
if [[ "$BACKEND" == "virtax" ]]; then
  cargo build -p crucibled --features real-virtax --bin crucible >/dev/null
else
  cargo build -p crucibled --bin crucible >/dev/null
fi

CRUCIBLE_BIN="$ROOT_DIR/target/debug/crucible"
DEMO_BIN="$ROOT_DIR/target/debug/demo-service"
export CRUCIBLE_CONTROL_TOKEN="demo-$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')"

echo "Booting incumbent VM on $BACKEND (proxy=$PROXY_ADDR, control=$CONTROL_ADDR)..."
"$CRUCIBLE_BIN" serve \
  --backend "$BACKEND" \
  --listen "$PROXY_ADDR" \
  --control-listen "$CONTROL_ADDR" \
  --binary "$DEMO_BIN" \
  --shadow-threshold "$SHADOW_THRESHOLD" \
  --env DEMO_VARIANT=baseline \
  --env "DEMO_REPORT_DELAY_MS=$REPORT_DELAY_MS" \
  >"$TMP_DIR/crucible.log" 2>&1 &
SERVER_PID=$!

for _ in $(seq 1 120); do
  if curl -fsS "http://$CONTROL_ADDR/health" >/dev/null 2>&1; then
    break
  fi
  sleep 0.25
done

# Seed initial balance mutation before any CoW Point capture.
curl -fsS -X POST "http://$PROXY_ADDR/transfer" \
  -H "Content-Type: application/json" \
  -d '{"from":"alice","to":"bob","amount":500}' >/dev/null

# Background stateful transfer traffic so Attempt 1 triggers the real $.from_balance diff.
(
  while true; do
    curl -fsS -X POST "http://$PROXY_ADDR/transfer" \
      -H "Content-Type: application/json" \
      -d '{"from":"bob","to":"charlie","amount":5}' >/dev/null 2>&1 || true
    sleep 0.25
  done
) &
WRITER_PID=$!

# Timed promotion driver running alongside the live TUI chart:
#   t=6s  -> Propose buggy rewrite (caught & rolled back with 0% user errors!)
#   t=14s -> Propose optimized rewrite (4s per canary step: 10% -> 50% -> 100% -> Promoted!)
(
  sleep 6
  "$CRUCIBLE_BIN" propose \
    --control-url "http://$CONTROL_ADDR" \
    --name cand-v1-buggy \
    --env DEMO_VARIANT=buggy \
    --env DEMO_REPORT_DELAY_MS=0 \
    --wait \
    --shadow-timeout-secs 30 \
    --canary-settle-ms "$CANARY_SETTLE_MS" >"$TMP_DIR/attempt1.json" 2>&1 || true

  sleep 5
  "$CRUCIBLE_BIN" propose \
    --control-url "http://$CONTROL_ADDR" \
    --name cand-v2-optimized \
    --env DEMO_VARIANT=optimized \
    --env DEMO_REPORT_DELAY_MS=0 \
    --wait \
    --shadow-timeout-secs 30 \
    --canary-settle-ms "$CANARY_SETTLE_MS" >"$TMP_DIR/attempt2.json" 2>&1 || true
) &
DRIVER_PID=$!

# Foreground live TUI latency chart!
oha -w -z "$OHA_DURATION" -c "$OHA_CONCURRENCY" -q "$OHA_QPS" "http://$PROXY_ADDR/report"

wait "$DRIVER_PID" 2>/dev/null || true
DRIVER_PID=""

echo
echo "=== Final Crucible Status ==="
"$CRUCIBLE_BIN" status --control-url "http://$CONTROL_ADDR"
echo
echo "=== Post-Cutover /__invariant ==="
curl -fsS "http://$PROXY_ADDR/__invariant"
echo
