#!/usr/bin/env bash
set -euo pipefail
# Test 01: Concurrent mixed-workload integrity (NFS + S3 + put-direct + intentional errors)
# Verifies every written file has exact SHA-256 match (catches block_id collisions).

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
MASTER="${MASTER:-http://127.0.0.1:9001}"
S3_URL="${S3_URL:-http://127.0.0.1:9000}"
BUCKET="${BUCKET:-test-bucket}"
NFS_MNT="${NFS_MNT:-/mnt/zilog-fs}"
N_NFS="${N_NFS:-60}"
N_S3="${N_S3:-40}"
N_DIRECT="${N_DIRECT:-5}"

TAG="mixed-$$"
NFS_DIR="${NFS_MNT}/_zilog_tests/${TAG}/nfs"
TMP_DIR="$(mktemp -d /tmp/zilog_t01_XXXXXX)"
MANIFEST="${TMP_DIR}/manifest.tsv"
FAIL=0

cleanup() {
  rm -rf "$NFS_DIR" "$TMP_DIR" 2>/dev/null || true
  zilog-fs --config "$CONFIG" rm -r "/_zilog_tests/${TAG}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

mkdir -p "$NFS_DIR"
: > "$MANIFEST"

# Writer 1: NFS small files with atomic rename
(
  for i in $(seq 1 "$N_NFS"); do
    f="${NFS_DIR}/nfs_${i}.bin"
    head -c $((1024 + (i * 137) % 16384)) /dev/urandom > "${TMP_DIR}/n_${i}.bin"
    sha=$(sha256sum "${TMP_DIR}/n_${i}.bin" | awk '{print $1}')
    cp "${TMP_DIR}/n_${i}.bin" "${f}.tmp" && mv "${f}.tmp" "$f"
    echo -e "nfs\t${f}\t${sha}" >> "${MANIFEST}.nfs"
  done
) &
P_NFS=$!

# Writer 2: S3 PUT small/medium objects (hits S3 gateway concurrently with NFS!)
(
  for i in $(seq 1 "$N_S3"); do
    head -c $((2048 + (i * 251) % 32768)) /dev/urandom > "${TMP_DIR}/s_${i}.bin"
    sha=$(sha256sum "${TMP_DIR}/s_${i}.bin" | awk '{print $1}')
    key="_zilog_tests/${TAG}/s3/obj_${i}.bin"
    curl -fsS -X PUT --data-binary "@${TMP_DIR}/s_${i}.bin" "${S3_URL}/${BUCKET}/${key}" >/dev/null
    echo -e "s3\t${key}\t${sha}" >> "${MANIFEST}.s3"
  done
) &
P_S3=$!

# Writer 3: put-direct 1 MiB files concurrently
(
  for i in $(seq 1 "$N_DIRECT"); do
    head -c 1048576 /dev/urandom > "${TMP_DIR}/d_${i}.bin"
    sha=$(sha256sum "${TMP_DIR}/d_${i}.bin" | awk '{print $1}')
    vpath="/_zilog_tests/${TAG}/direct/d_${i}.bin"
    zilog-fs --config "$CONFIG" put-direct "$MASTER" "${TMP_DIR}/d_${i}.bin" "$vpath" >/dev/null
    echo -e "direct\t${vpath}\t${sha}" >> "${MANIFEST}.direct"
  done
) &
P_DIR=$!

# Worker 4: Intentional error operations (must NOT invalidate allocator cache!)
(
  for i in $(seq 1 20); do
    zilog-fs --config "$CONFIG" rm "/_zilog_tests/${TAG}/nonexistent_${i}.bin" >/dev/null 2>&1 || true
    zilog-fs --config "$CONFIG" cat "/_zilog_tests/${TAG}/nonexistent_${i}.bin" >/dev/null 2>&1 || true
    curl -sS -o /dev/null -X DELETE "${S3_URL}/${BUCKET}/_zilog_tests/${TAG}/missing_${i}.bin" || true
  done
) &
P_ERR=$!

wait "$P_NFS" "$P_S3" "$P_DIR" "$P_ERR"
sleep 4 # allow NFS 2s debounce flush

checked=0
if [[ -f "${MANIFEST}.nfs" ]]; then
  while IFS=$'\t' read -r _ path expected; do
    checked=$((checked + 1))
    actual=$(sha256sum "$path" 2>/dev/null | awk '{print $1}')
    if [[ "$actual" != "$expected" ]]; then
      echo "FAIL [NFS] $path expected=$expected actual=$actual"
      FAIL=$((FAIL + 1))
    fi
  done < "${MANIFEST}.nfs"
fi

if [[ -f "${MANIFEST}.s3" ]]; then
  while IFS=$'\t' read -r _ key expected; do
    checked=$((checked + 1))
    actual=$(curl -fsS "${S3_URL}/${BUCKET}/${key}" | sha256sum | awk '{print $1}')
    if [[ "$actual" != "$expected" ]]; then
      echo "FAIL [S3] $key expected=$expected actual=$actual"
      FAIL=$((FAIL + 1))
    fi
  done < "${MANIFEST}.s3"
fi

if [[ -f "${MANIFEST}.direct" ]]; then
  while IFS=$'\t' read -r _ vpath expected; do
    checked=$((checked + 1))
    actual=$(zilog-fs --config "$CONFIG" cat "$vpath" | sha256sum | awk '{print $1}')
    if [[ "$actual" != "$expected" ]]; then
      echo "FAIL [DIRECT] $vpath expected=$expected actual=$actual"
      FAIL=$((FAIL + 1))
    fi
  done < "${MANIFEST}.direct"
fi

echo "checked=${checked} failed=${FAIL}"
[[ "$FAIL" -eq 0 && "$checked" -gt 0 ]]
