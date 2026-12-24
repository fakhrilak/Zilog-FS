#!/usr/bin/env bash
set -euo pipefail

# Test 15: `zilog-fs status` latency SLA while a background `sync` job is actively running.
# Verifies that background sync/recovery does NOT hold the cluster lock or metadata cache
# write lock during block verification/read/write I/O, keeping `zilog-fs status` responsive.

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
ITERS="${ITERS:-10}"
MAX_STATUS_P95_MS="${MAX_STATUS_P95_MS:-500}"

SYNC_JOB_ID=""
cleanup() {
  if [[ -n "$SYNC_JOB_ID" ]]; then
    zilog-fs --config "$CONFIG" job cancel "$SYNC_JOB_ID" >/dev/null 2>&1 || true
    # Wait briefly for process to exit cleanly
    for _ in 1 2 3 4 5; do
      st=$(zilog-fs --config "$CONFIG" job status "$SYNC_JOB_ID" 2>/dev/null | awk '/^State:/ {print $2}' || true)
      [[ "$st" != "running" ]] && break
      sleep 0.5
    done
  fi
}
trap cleanup EXIT

echo "Starting background sync job to stress cluster during status probes..."
launch_out=$(zilog-fs --config "$CONFIG" sync)
echo "$launch_out"
SYNC_JOB_ID=$(echo "$launch_out" | awk '/^Started sync job:/ {print $4}')
if [[ -z "$SYNC_JOB_ID" ]]; then
  echo "FAIL: could not parse sync job ID"
  exit 1
fi

# Give sync a moment to enter active Phase 2 scanning/verification
sleep 0.5

python3 - "$CONFIG" "$ITERS" "$MAX_STATUS_P95_MS" <<'PY'
import subprocess, sys, time

cfg, iters_s, max_p95_s = sys.argv[1:4]
iters = int(iters_s)
max_p95 = float(max_p95_s)

def measure(label, cmd):
    times = []
    for _ in range(iters):
        t0 = time.monotonic()
        r = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if r.returncode != 0:
            raise SystemExit(f"FAIL: {label} exited {r.returncode}")
        times.append((time.monotonic() - t0) * 1000.0)
    times.sort()
    p50 = times[len(times) // 2]
    p95 = times[min(len(times) - 1, int(len(times) * 0.95))]
    mx = times[-1]
    print(f"  {label:<28} p50={p50:6.1f}ms  p95={p95:6.1f}ms  max={mx:6.1f}ms  (sla={max_p95:.0f}ms)")
    if p95 > max_p95:
        raise SystemExit(f"FAIL: {label} p95 {p95:.1f}ms exceeded SLA {max_p95:.0f}ms during active sync")

measure("zilog-fs status (during sync)", ["zilog-fs", "--config", cfg, "status"])
measure("zilog-fs df (during sync)", ["zilog-fs", "--config", cfg, "df"])
PY

echo "PASS: status and df stayed within ${MAX_STATUS_P95_MS}ms p95 during active sync job (${SYNC_JOB_ID})"
