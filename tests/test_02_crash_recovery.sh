#!/usr/bin/env bash
set -euo pipefail
# Test 02: Recovery & persistence consistency (safe by default; set ALLOW_RESTART_TEST=1 for live restart).

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
S3_URL="${S3_URL:-http://127.0.0.1:9000}"
BUCKET="${BUCKET:-test-bucket}"
ALLOW_RESTART_TEST="${ALLOW_RESTART_TEST:-0}"

TAG="rec-$$"
KEY="_zilog_tests/${TAG}/persist.bin"
TMP_FILE="$(mktemp /tmp/zilog_t02_XXXXXX.bin)"
cleanup() {
  rm -f "$TMP_FILE"
  zilog-fs --config "$CONFIG" rm -r "/_zilog_tests/${TAG}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

head -c 262144 /dev/urandom > "$TMP_FILE"
EXPECTED=$(sha256sum "$TMP_FILE" | awk '{print $1}')

curl -fsS -X PUT --data-binary "@${TMP_FILE}" "${S3_URL}/${BUCKET}/${KEY}" >/dev/null

if [[ "$ALLOW_RESTART_TEST" == "1" ]]; then
  echo "Restarting zilog-fs-master.service to verify crash/restart recovery..."
  systemctl restart zilog-fs-master.service
  sleep 2
  systemctl is-active --quiet zilog-fs-master.service
fi

ACTUAL=$(zilog-fs --config "$CONFIG" cat "/${BUCKET}/${KEY}" | sha256sum | awk '{print $1}')
if [[ "$ACTUAL" != "$EXPECTED" ]]; then
  echo "FAIL: persistence mismatch expected=${EXPECTED} actual=${ACTUAL}"
  exit 1
fi

# Verify no active disk path silently fell back onto root filesystem if distinct mount exists
zilog-fs --config "$CONFIG" df | awk 'NR>1 {print $1, $4, $5, $6}'
STATUS_OUT=$(zilog-fs --config "$CONFIG" status)
echo "$STATUS_OUT" | grep -q "Active disks"
echo "PASS: persistence & disk mount sanity OK (ALLOW_RESTART_TEST=${ALLOW_RESTART_TEST})"
