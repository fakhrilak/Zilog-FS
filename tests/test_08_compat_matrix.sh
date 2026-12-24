#!/usr/bin/env bash
set -euo pipefail
# Test 08: S3 & NFS compatibility matrix (PUT/HEAD/GET/Range/CopyObject/DELETE,
# atomic mv, dotfiles, truncate, nested mkdir).

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
S3_URL="${S3_URL:-http://127.0.0.1:9000}"
BUCKET="${BUCKET:-test-bucket}"
NFS_MNT="${NFS_MNT:-/mnt/zilog-fs}"

TAG="compat-$$"
NFS_DIR="${NFS_MNT}/_zilog_tests/${TAG}/nested/dir"
TMP_FILE="$(mktemp /tmp/zilog_t08_XXXXXX.bin)"
cleanup() {
  rm -rf "${NFS_MNT}/_zilog_tests/${TAG}" "$TMP_FILE" 2>/dev/null || true
  zilog-fs --config "$CONFIG" rm -r "/_zilog_tests/${TAG}" >/dev/null 2>&1 || true
  zilog-fs --config "$CONFIG" rm -r "/${BUCKET}/_zilog_tests/${TAG}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# --- S3 matrix ---
head -c 131072 /dev/urandom > "$TMP_FILE"
FULL_SHA=$(sha256sum "$TMP_FILE" | awk '{print $1}')
KEY="_zilog_tests/${TAG}/src.bin"
DST_KEY="_zilog_tests/${TAG}/copied.bin"

curl -fsS -X PUT --data-binary "@${TMP_FILE}" "${S3_URL}/${BUCKET}/${KEY}" >/dev/null
HEAD_OUT=$(curl -fsSI "${S3_URL}/${BUCKET}/${KEY}" | tr -d '\r')
echo "$HEAD_OUT" | grep -qi "ETag: \"${FULL_SHA}\"" || { echo "FAIL: S3 HEAD missing ETag ${FULL_SHA} ($HEAD_OUT)"; exit 1; }
echo "$HEAD_OUT" | grep -qi "Accept-Ranges: bytes" || { echo "FAIL: S3 HEAD missing Accept-Ranges ($HEAD_OUT)"; exit 1; }

GOT_SHA=$(curl -fsS "${S3_URL}/${BUCKET}/${KEY}" | sha256sum | awk '{print $1}')
[[ "$GOT_SHA" == "$FULL_SHA" ]] || { echo "FAIL: S3 GET sha mismatch"; exit 1; }

RANGE_LEN=$(curl -fsS -H "Range: bytes=100-199" "${S3_URL}/${BUCKET}/${KEY}" | wc -c)
[[ "$RANGE_LEN" -eq 100 ]] || { echo "FAIL: S3 Range expected 100 bytes got ${RANGE_LEN}"; exit 1; }

curl -fsS -X PUT -H "x-amz-copy-source: /${BUCKET}/${KEY}" "${S3_URL}/${BUCKET}/${DST_KEY}" >/dev/null
COPY_SHA=$(curl -fsS "${S3_URL}/${BUCKET}/${DST_KEY}" | sha256sum | awk '{print $1}')
[[ "$COPY_SHA" == "$FULL_SHA" ]] || { echo "FAIL: S3 CopyObject sha mismatch"; exit 1; }

curl -fsS -X DELETE "${S3_URL}/${BUCKET}/${DST_KEY}" >/dev/null
HTTP_CODE=$(curl -sS -o /dev/null -w "%{http_code}" "${S3_URL}/${BUCKET}/${DST_KEY}")
[[ "$HTTP_CODE" == "404" ]] || { echo "FAIL: S3 deleted key returned ${HTTP_CODE} (expected 404)"; exit 1; }

# --- NFS matrix ---
mkdir -p "$NFS_DIR"
printf "hello-atomic\n" > "${NFS_DIR}/item.tmp"
mv "${NFS_DIR}/item.tmp" "${NFS_DIR}/item.txt"
: > "${NFS_DIR}/.dotfile"
truncate -s 0 "${NFS_DIR}/zero.bin"
sleep 3

[[ "$(cat "${NFS_DIR}/item.txt")" == "hello-atomic" ]] || { echo "FAIL: NFS atomic mv"; exit 1; }
[[ -f "${NFS_DIR}/.dotfile" ]] || { echo "FAIL: NFS dotfile"; exit 1; }
[[ "$(stat -c %s "${NFS_DIR}/zero.bin")" -eq 0 ]] || { echo "FAIL: NFS truncate zero"; exit 1; }

echo "PASS: S3 & NFS compatibility matrix OK"
