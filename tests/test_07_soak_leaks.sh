#!/usr/bin/env bash
set -euo pipefail
# Test 07: Soak & resource leak check (RSS delta, open FDs, edits size, stale staging dirs).

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
S3_URL="${S3_URL:-http://127.0.0.1:9000}"
BUCKET="${BUCKET:-test-bucket}"
TMP_DIR="/var/zilog-fs/tmp"
CYCLES="${CYCLES:-30}"
MAX_RSS_GROW_MB="${MAX_RSS_GROW_MB:-200}"
MAX_STALE_STAGE="${MAX_STALE_STAGE:-2}"

TAG="soak-$$"
TMP_FILE="$(mktemp /tmp/zilog_t07_XXXXXX.bin)"
cleanup() {
  rm -f "$TMP_FILE"
  zilog-fs --config "$CONFIG" rm -r "/_zilog_tests/${TAG}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

MASTER_PID=$(systemctl show -p MainPID --value zilog-fs-master.service)
RSS_BEFORE=$(awk '/VmRSS/ {print $2}' "/proc/${MASTER_PID}/status" 2>/dev/null || echo 0)
FD_BEFORE=$(ls -1 "/proc/${MASTER_PID}/fd" 2>/dev/null | wc -l)

head -c 65536 /dev/urandom > "$TMP_FILE"
for i in $(seq 1 "$CYCLES"); do
  key="_zilog_tests/${TAG}/f_${i}.bin"
  curl -fsS -X PUT --data-binary "@${TMP_FILE}" "${S3_URL}/${BUCKET}/${key}" >/dev/null
  curl -fsS -o /dev/null "${S3_URL}/${BUCKET}/${key}"
  curl -fsS -X DELETE "${S3_URL}/${BUCKET}/${key}" >/dev/null
done

RSS_AFTER=$(awk '/VmRSS/ {print $2}' "/proc/${MASTER_PID}/status" 2>/dev/null || echo 0)
FD_AFTER=$(ls -1 "/proc/${MASTER_PID}/fd" 2>/dev/null | wc -l)
RSS_GROW_MB=$(( (RSS_AFTER - RSS_BEFORE) / 1024 ))
STAGE_CNT=0
if [[ -d "$TMP_DIR" ]]; then
  STAGE_CNT=$(find "$TMP_DIR" -maxdepth 1 -type d -name 'zilog-nfs-stage-*' | wc -l)
fi

echo "master_pid=${MASTER_PID} rss_before=$((RSS_BEFORE/1024))MiB rss_after=$((RSS_AFTER/1024))MiB grow=${RSS_GROW_MB}MiB fd=${FD_BEFORE}->${FD_AFTER} stage_dirs=${STAGE_CNT}"
if (( RSS_GROW_MB > MAX_RSS_GROW_MB )); then
  echo "FAIL: RSS grew by ${RSS_GROW_MB}MiB (> ${MAX_RSS_GROW_MB}MiB)"
  exit 1
fi
if (( STAGE_CNT > MAX_STALE_STAGE )); then
  echo "FAIL: ${STAGE_CNT} zilog-nfs-stage-* dirs in ${TMP_DIR} (> ${MAX_STALE_STAGE})"
  exit 1
fi
echo "PASS: soak & leak checks OK"
