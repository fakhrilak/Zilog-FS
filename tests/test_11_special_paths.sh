#!/usr/bin/env bash
set -euo pipefail
# Test 11: Special characters, spaces, brackets, unicode, and deep nested paths.

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
NFS_MNT="${NFS_MNT:-/mnt/zilog-fs}"

TAG="spec-$$"
BASE="${NFS_MNT}/_zilog_tests/${TAG}"
cleanup() {
  rm -rf "$BASE" 2>/dev/null || true
  zilog-fs --config "$CONFIG" rm -r "/_zilog_tests/${TAG}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

PATHS=(
  "[ICLOUD] MY-DOCUMENTS/file with spaces.txt"
  "plus+sign/hash#tag/amp&and/item (1).txt"
  "deep/a/b/c/d/e/f/g/h/leaf.txt"
  "unicode/laporan-keuangan-é-日本語.txt"
)

for rel in "${PATHS[@]}"; do
  full="${BASE}/${rel}"
  mkdir -p "$(dirname "$full")"
  printf "payload:%s\n" "$rel" > "$full"
done

sleep 4

for rel in "${PATHS[@]}"; do
  full="${BASE}/${rel}"
  expected="payload:${rel}"
  actual=$(cat "$full")
  [[ "$actual" == "$expected" ]] || { echo "FAIL [NFS] $rel got='$actual'"; exit 1; }
  cli_actual=$(zilog-fs --config "$CONFIG" cat "/_zilog_tests/${TAG}/${rel}")
  [[ "$cli_actual" == "$expected" ]] || { echo "FAIL [CLI] $rel got='$cli_actual'"; exit 1; }
done

echo "PASS: ${#PATHS[@]} special/deep/unicode paths verified on NFS and CLI"
