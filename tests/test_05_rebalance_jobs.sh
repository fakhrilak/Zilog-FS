#!/usr/bin/env bash
set -euo pipefail
# Test 05: Background job lifecycle (non-blocking rebalance/sync, job status, job list, job cancel)
# plus live read/write responsiveness check while a job runs.

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
NFS_MNT="${NFS_MNT:-/mnt/zilog-fs}"

echo "Starting background sync --fast job (must return immediately)..."
t0=$(date +%s%3N)
OUT=$(zilog-fs --config "$CONFIG" sync --fast)
t1=$(date +%s%3N)
echo "$OUT"

START_MS=$((t1 - t0))
if (( START_MS > 5000 )); then
  echo "FAIL: background job launch blocked for ${START_MS}ms (>5000ms)"
  exit 1
fi

JOB_ID=$(echo "$OUT" | awk '/Started .* job:/ {print $4}')
if [[ -z "$JOB_ID" ]]; then
  echo "FAIL: could not parse job id from output"
  exit 1
fi

zilog-fs --config "$CONFIG" job list | grep -q "$JOB_ID"
zilog-fs --config "$CONFIG" job status "$JOB_ID"

# Verify NFS stays responsive while job is registered
timeout 5 ls "$NFS_MNT" >/dev/null

# Cancel gracefully if still running
zilog-fs --config "$CONFIG" job cancel "$JOB_ID"
echo "PASS: background job lifecycle OK (id=${JOB_ID}, launch=${START_MS}ms)"
