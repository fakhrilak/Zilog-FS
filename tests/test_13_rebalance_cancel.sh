#!/usr/bin/env bash
set -euo pipefail
# Test 13: Graceful rebalance cancellation & pre-rebalance metadata backup check.
# Verifies:
#   1. Launching `zilog-fs rebalance` creates a pre-rebalance metadata snapshot.
#   2. Cancelling it immediately via `zilog-fs job cancel` exits cleanly with no new missing blocks.
#   3. Known test files written beforehand still pass SHA-256 verification.

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
NFS_MNT="${NFS_MNT:-/mnt/zilog-fs}"
JOBS_DIR="$(dirname "$CONFIG")/jobs"
BACKUP_DIR="${JOBS_DIR}/backups"
TAG="cancel_$(date +%s)"
TEST_DIR="${NFS_MNT}/_zilog_tests/${TAG}"

cleanup() {
  rm -rf "$TEST_DIR" 2>/dev/null || true
}
trap cleanup EXIT

mkdir -p "$TEST_DIR"

# Seed a few files of varying sizes to verify SHA-256 before/after cancelled rebalance
declare -A EXPECTED_SHA
for i in 1 2 3 4 5; do
  f="${TEST_DIR}/file_${i}.bin"
  dd if=/dev/urandom of="$f" bs=4096 count=$((i * 8)) status=none
  EXPECTED_SHA["$f"]=$(sha256sum "$f" | awk '{print $1}')
done

get_missing_count() {
  zilog-fs --config "$CONFIG" status \
    | sed -n 's/.*missing\/0-replica: \([0-9][0-9]*\).*/\1/p' \
    | head -n 1
}

count_backups() {
  if [[ -d "$BACKUP_DIR" ]]; then
    find "$BACKUP_DIR" -maxdepth 1 -name 'pre-rebalance-*.meta' 2>/dev/null | wc -l
  else
    echo 0
  fi
}

BEFORE_MISSING=$(get_missing_count)
BEFORE_MISSING="${BEFORE_MISSING:-0}"
BEFORE_BACKUPS=$(count_backups)

echo "Launching rebalance job (missing before=${BEFORE_MISSING})..."
OUT=$(zilog-fs --config "$CONFIG" rebalance)
echo "$OUT"

JOB_ID=$(echo "$OUT" | awk '/Started .* job:/ {print $4}')
if [[ -z "$JOB_ID" ]]; then
  echo "FAIL: could not parse rebalance job ID"
  exit 1
fi

# Give it a brief moment to start and write the pre-rebalance snapshot, then cancel
sleep 0.5
zilog-fs --config "$CONFIG" job cancel "$JOB_ID" || true

# Wait up to 15s for the worker process to finish exiting gracefully
JOB_PID=$(awk '/"pid"/ {gsub(/[^0-9]/,""); print; exit}' "${JOBS_DIR}/${JOB_ID}.json" 2>/dev/null || true)
if [[ -n "$JOB_PID" ]]; then
  for _ in $(seq 1 30); do
    if ! kill -0 "$JOB_PID" 2>/dev/null; then
      break
    fi
    sleep 0.5
  done
  if kill -0 "$JOB_PID" 2>/dev/null; then
    echo "FAIL: rebalance job ${JOB_ID} (pid ${JOB_PID}) did not exit within 15s after cancel"
    exit 1
  fi
fi

STATUS_OUT=$(zilog-fs --config "$CONFIG" job status "$JOB_ID")
echo "$STATUS_OUT"
STATE=$(echo "$STATUS_OUT" | awk '/^State:/ {print $2}')
if [[ "$STATE" != "cancelled" && "$STATE" != "completed" ]]; then
  echo "FAIL: expected job state 'cancelled' or 'completed', got '${STATE}'"
  exit 1
fi
LOG_FILE=$(echo "$STATUS_OUT" | awk '/^Log:/ {print $2}')
if [[ "$LOG_FILE" == /etc/* ]]; then
  echo "FAIL: job log should not be under /etc (got ${LOG_FILE})"
  exit 1
fi

AFTER_BACKUPS=$(count_backups)
if (( AFTER_BACKUPS < 1 )); then
  echo "FAIL: no pre-rebalance metadata backup found in ${BACKUP_DIR}"
  exit 1
fi

AFTER_MISSING=$(get_missing_count)
AFTER_MISSING="${AFTER_MISSING:-0}"
if (( AFTER_MISSING > BEFORE_MISSING )); then
  echo "FAIL: missing blocks increased after cancelled rebalance (${BEFORE_MISSING} -> ${AFTER_MISSING})"
  exit 1
fi

# Verify SHA-256 of every seeded file
for f in "${!EXPECTED_SHA[@]}"; do
  ACTUAL=$(sha256sum "$f" | awk '{print $1}')
  if [[ "$ACTUAL" != "${EXPECTED_SHA[$f]}" ]]; then
    echo "FAIL: checksum mismatch on ${f} (expected ${EXPECTED_SHA[$f]}, got ${ACTUAL})"
    exit 1
  fi
done

echo "PASS: rebalance graceful cancel OK (state=${STATE}, missing=${BEFORE_MISSING}->${AFTER_MISSING}, backups=${BEFORE_BACKUPS}->${AFTER_BACKUPS}, files_checked=${#EXPECTED_SHA[@]})"
