#!/usr/bin/env bash
set -euo pipefail
# Test 10: Block-size boundary & off-by-one integrity test (S3 + NFS + Range reads).

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
S3_URL="${S3_URL:-http://127.0.0.1:9000}"
BUCKET="${BUCKET:-test-bucket}"
NFS_MNT="${NFS_MNT:-/mnt/zilog-fs}"

SIZES=(0 1 4095 4096 4097 8191 8192 8193 65535 65536 65537)
TAG="bounds-$$"
NFS_DIR="${NFS_MNT}/_zilog_tests/${TAG}"
TMP_DIR="$(mktemp -d /tmp/zilog_t10_XXXXXX)"

cleanup() {
  rm -rf "$NFS_DIR" "$TMP_DIR" 2>/dev/null || true
  zilog-fs --config "$CONFIG" rm -r "/_zilog_tests/${TAG}" >/dev/null 2>&1 || true
  zilog-fs --config "$CONFIG" rm -r "/${BUCKET}/_zilog_tests/${TAG}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

mkdir -p "$NFS_DIR"

for sz in "${SIZES[@]}"; do
  src="${TMP_DIR}/b_${sz}.bin"
  if (( sz == 0 )); then
    : > "$src"
  else
    head -c "$sz" /dev/urandom > "$src"
  fi
  exp_sha=$(sha256sum "$src" | awk '{print $1}')

  # S3 round-trip
  key="_zilog_tests/${TAG}/s3_${sz}.bin"
  curl -fsS -X PUT --data-binary "@${src}" "${S3_URL}/${BUCKET}/${key}" >/dev/null
  got_bytes="${TMP_DIR}/got_s3_${sz}.bin"
  curl -fsS "${S3_URL}/${BUCKET}/${key}" > "$got_bytes"
  got_sz=$(stat -c %s "$got_bytes")
  got_sha=$(sha256sum "$got_bytes" | awk '{print $1}')
  [[ "$got_sz" -eq "$sz" && "$got_sha" == "$exp_sha" ]] || {
    echo "FAIL [S3] size=${sz} got_sz=${got_sz}"; exit 1;
  }

  # Range read crossing block boundary (for files > 4096)
  if (( sz >= 4097 )); then
    exp_range=$(dd if="$src" bs=1 skip=4090 count=10 2>/dev/null | sha256sum | awk '{print $1}')
    got_range=$(curl -fsS -H "Range: bytes=4090-4099" "${S3_URL}/${BUCKET}/${key}" | sha256sum | awk '{print $1}')
    [[ "$got_range" == "$exp_range" ]] || { echo "FAIL [Range] size=${sz}"; exit 1; }
  fi

  # NFS round-trip
  cp "$src" "${NFS_DIR}/nfs_${sz}.bin"
done

sleep 4

for sz in "${SIZES[@]}"; do
  src="${TMP_DIR}/b_${sz}.bin"
  exp_sha=$(sha256sum "$src" | awk '{print $1}')
  got_sz=$(stat -c %s "${NFS_DIR}/nfs_${sz}.bin")
  got_sha=$(sha256sum "${NFS_DIR}/nfs_${sz}.bin" | awk '{print $1}')
  [[ "$got_sz" -eq "$sz" && "$got_sha" == "$exp_sha" ]] || {
    echo "FAIL [NFS] size=${sz} got_sz=${got_sz}"; exit 1;
  }
done

echo "PASS: all ${#SIZES[@]} block boundary sizes verified on S3, Range, and NFS"
