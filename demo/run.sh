#!/usr/bin/env bash
# MeshHub demo launcher: builds everything, starts a real MeshHub instance,
# starts the demo harness (which in turn spawns the five demo services), and
# stops everything on Ctrl-C.
#
# Usage:   ./demo/run.sh
# Env overrides:
#   DEMO_HUB_ADDR      MeshHub listen address   (default 127.0.0.1:8080)
#   DEMO_HARNESS_ADDR  console listen address   (default 127.0.0.1:7700)
#   DEMO_ADMIN_SECRET  admin secret for MeshHub observability endpoints
#                      (default demo-admin-secret)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

BIN="$ROOT/demo/bin"
LOG_DIR="$BIN/logs"
HUB_ADDR="${DEMO_HUB_ADDR:-127.0.0.1:8080}"
HARNESS_ADDR="${DEMO_HARNESS_ADDR:-127.0.0.1:7700}"
ADMIN_SECRET="${DEMO_ADMIN_SECRET:-demo-admin-secret}"

HUB_HOST="${HUB_ADDR%%:*}"
HARNESS_HOST="${HARNESS_ADDR%%:*}"

mkdir -p "$BIN" "$LOG_DIR"

echo "== checking ports =="
check_port() {
  local host="$1" port="$2"
  (exec 3<>"/dev/tcp/$host/$port") 2>/dev/null
}
if check_port "$HUB_HOST" "${HUB_ADDR##*:}"; then
  echo "ERROR: port ${HUB_ADDR##*:} on $HUB_HOST is already in use — stop the process occupying it first." >&2
  exit 1
fi
if check_port "$HARNESS_HOST" "${HARNESS_ADDR##*:}"; then
  echo "ERROR: port ${HARNESS_ADDR##*:} on $HARNESS_HOST is already in use — stop the process occupying it first." >&2
  exit 1
fi

echo "== building =="
go build -o "$BIN/meshhub" ./cmd/meshhub
for s in shop catalog payments loyalty partner; do
  go build -o "$BIN/$s" "./demo/services/$s"
done
go build -o "$BIN/harness" ./demo/harness

cleanup() {
  trap - INT TERM
  echo
  echo "== stopping =="
  if [ -n "${HARNESS_PID:-}" ]; then
    kill "$HARNESS_PID" 2>/dev/null || true
    # Give the harness time to take the services down (SIGTERM → deregister → exit).
    for _ in $(seq 1 120); do
      kill -0 "$HARNESS_PID" 2>/dev/null || break
      sleep 0.1
    done
    kill -KILL "$HARNESS_PID" 2>/dev/null || true
  fi
  # Safety net: if the harness was killed hard, make sure no demo service survives.
  for s in shop catalog payments loyalty partner; do
    pkill -f "$BIN/$s" 2>/dev/null || true
  done
  if [ -n "${HUB_PID:-}" ]; then
    kill "$HUB_PID" 2>/dev/null || true
  fi
  wait 2>/dev/null || true
  echo "== stopped =="
}
trap cleanup INT TERM

echo "== starting MeshHub on $HUB_ADDR =="
MESHUB_ADDRESS="$HUB_ADDR" \
MESHHUB_ADMIN_SECRET="$ADMIN_SECRET" \
MESHUB_LOG_LEVEL=info \
  "$BIN/meshhub" >"$LOG_DIR/meshhub.log" 2>&1 &
HUB_PID=$!

for _ in $(seq 1 100); do
  if curl -sf "http://$HUB_ADDR/health/ready" >/dev/null 2>&1; then
    break
  fi
  if ! kill -0 "$HUB_PID" 2>/dev/null; then
    echo "ERROR: MeshHub exited during startup; log tail:" >&2
    tail -n 20 "$LOG_DIR/meshhub.log" >&2
    exit 1
  fi
  sleep 0.1
done
if ! curl -sf "http://$HUB_ADDR/health/ready" >/dev/null 2>&1; then
  echo "ERROR: MeshHub did not become ready on $HUB_ADDR; log tail:" >&2
  tail -n 20 "$LOG_DIR/meshhub.log" >&2
  exit 1
fi
echo "   MeshHub ready (pid $HUB_PID)"

echo "== starting demo harness on $HARNESS_ADDR =="
DEMO_HUB_URL="http://$HUB_ADDR" \
DEMO_ADMIN_SECRET="$ADMIN_SECRET" \
DEMO_LISTEN="$HARNESS_ADDR" \
DEMO_BIN_DIR="$BIN" \
  "$BIN/harness" >"$LOG_DIR/harness.log" 2>&1 &
HARNESS_PID=$!

for _ in $(seq 1 100); do
  if curl -sf "http://$HARNESS_ADDR/api/config" >/dev/null 2>&1; then
    break
  fi
  if ! kill -0 "$HARNESS_PID" 2>/dev/null; then
    echo "ERROR: harness exited during startup; log tail:" >&2
    tail -n 20 "$LOG_DIR/harness.log" >&2
    exit 1
  fi
  sleep 0.1
done

cat <<EOF

MeshHub demo is up.

  Demo console:   http://$HARNESS_ADDR
  MeshHub:        http://$HUB_ADDR
  MeshHub observability UI: http://$HUB_ADDR/v1/observability/ui
                  (built-in UI; it asks for the admin secret — demo value: $ADMIN_SECRET)

  Logs: $LOG_DIR/{meshhub,harness}.log (demo service logs go to harness.log)

  Scenarios:
    1. "Run scenario"        — client order → Shop → Catalog/Loyalty/Partner API
                               in parallel via MeshHub → Payments → final response.
    2. Stop a service        — real SIGTERM: the service deregisters and exits;
                               run the scenario again to see the real failure
                               (MeshHub reports 404 not_found / 502 delivery_failed).
    3. Start the service     — new process, registration + heartbeat;
                               run the scenario again to see recovery.

  Ctrl-C stops everything.

EOF

wait