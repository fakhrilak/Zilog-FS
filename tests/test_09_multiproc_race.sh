#!/usr/bin/env bash
set -euo pipefail
# Test 09: Multi-process write race (separate CLI `zilog-fs put` process + S3 + NFS concurrently).
# Verifies every file written across OS processes matches its exact SHA-256.

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
S3_URL="${S3_URL:-http://127.0.0.1:9000}"
BUCKET="${BUCKET:-test-bucket}"
NFS_MNT="${NFS_MNT:-/mnt/zilog-fs}"
N_CLI="${N_CLI:-20}"
N_S3="${N_S3:-20}"
N_NFS="${N_NFS:-20}"

TAG="mp-$$"
NFS_DIR="${NFS_MNT}/_zilog_tests/${TAG}/nfs"
TMP_DIR="$(mktemp -d /tmp/zilog_t09_XXXXXX)"
FAIL=0

cleanup() {
  rm -rf "${NFS_MNT}/_zilog_tests/${TAG}" "$TMP_DIR" 2>/dev/null || true
  zilog-fs --config "$CONFIG" rm -r "/_zilog_tests/${TAG}" >/dev/null 2>&1 || true
  zilog-fs --config "$CONFIG" rm -r "/${BUCKET}/_zilog_tests/${TAG}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

mkdir -p "$NFS_DIR"

(
  for i in $(seq 1 "$N_CLI"); do
    head -c $((2048 + i * 193)) /dev/urandom > "${TMP_DIR}/c_${i}.bin"
    sha=$(sha256sum "${TMP_DIR}/c_${i}.bin" | awk '{print $1}')
    vp="/_zilog_tests/${TAG}/cli/c_${i}.bin"
    zilog-fs --config "$CONFIG" put "${TMP_DIR}/c_${i}.bin" "$vp" >/dev/null
    echo -e "cli\t${vp}\t${sha}" >> "${TMP_DIR}/cli.tsv"
  done
) &
P1=$!

(
  for i in $(seq 1 "$N_S3"); do
    head -c $((2048 + i * 211)) /dev/urandom > "${TMP_DIR}/s_${i}.bin"
    sha=$(sha256sum "${TMP_DIR}/s_${i}.bin" | awk '{print $1}')
    key="_zilog_tests/${TAG}/s3/s_${i}.bin"
    curl -fsS -X PUT --data-binary "@${TMP_DIR}/s_${i}.bin" "${S3_URL}/${BUCKET}/${key}" >/dev/null
    echo -e "s3\t${key}\t${sha}" >> "${TMP_DIR}/s3.tsv"
  done
) &
P2=$!

(
  for i in $(seq 1 "$N_NFS"); do
    head -c $((1024 + i * 157)) /dev/urandom > "${TMP_DIR}/n_${i}.bin"
    sha=$(sha256sum "${TMP_DIR}/n_${i}.bin" | awk '{print $1}')
    cp "${TMP_DIR}/n_${i}.bin" "${NFS_DIR}/n_${i}.tmp" && mv "${NFS_DIR}/n_${i}.tmp" "${NFS_DIR}/n_${i}.bin"
    echo -e "nfs\t${NFS_DIR}/n_${i}.bin\t${sha}" >> "${TMP_DIR}/nfs.tsv"
  done
) &
P3=$!

wait "$P1" "$P2" "$P3"
sleep 4

checked=0
while IFS=$'\t' read -r _ vp exp; do
  checked=$((checked + 1))
  got=$(zilog-fs --config "$CONFIG" cat "$vp" | sha256sum | awk '{print $1}')
  [[ "$got" == "$exp" ]] || { echo "FAIL [CLI] $vp"; FAIL=$((FAIL + 1)); }
done < "${TMP_DIR}/cli.tsv"

while IFS=$'\t' read -r _ key exp; do
  checked=$((checked + 1))
  got=$(curl -fsS "${S3_URL}/${BUCKET}/${key}" | sha256sum | awk '{print $1}')
  [[ "$got" == "$exp" ]] || { echo "FAIL [S3] $key"; FAIL=$((FAIL + 1)); }
done < "${TMP_DIR}/s3.tsv"

while IFS=$'\t' read -r _ path exp; do
  checked=$((checked + 1))
  got=$(sha256sum "$path" 2>/dev/null | awk '{print $1}')
  [[ "$got" == "$exp" ]] || { echo "FAIL [NFS] $path"; FAIL=$((FAIL + 1)); }
done < "${TMP_DIR}/nfs.tsv"

echo "checked=${checked} failed=${FAIL}"
[[ "$FAIL" -eq 0 && "$checked" -gt 0 ]]
