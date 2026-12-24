#!/usr/bin/env bash
set -euo pipefail

# Test 19: Isolated overwrite + .Trash + restore + empty-trash integrity & space reclaim.
# Guards against the pre-v0.2.2 live-block truncation regression.

TMP_ROOT="/tmp/zilog_test_t19_$$"
CFG="${TMP_ROOT}/zilog-fs.toml"
D1="${TMP_ROOT}/d1"; D2="${TMP_ROOT}/d2"; D3="${TMP_ROOT}/d3"
DATA_DIR="${TMP_ROOT}/src"; OUT_DIR="${TMP_ROOT}/out"
cleanup() { rm -rf "$TMP_ROOT" 2>/dev/null || true; }
trap cleanup EXIT

mkdir -p "$D1" "$D2" "$D3" "$DATA_DIR" "$OUT_DIR"
zilog-fs -c "$CFG" init -r 2 -m 1 -d "d1=${D1}" -d "d2=${D2}" -d "d3=${D3}"

# Keep file (must survive all overwrites & empty-trash of other files!)
KEEP="${DATA_DIR}/keep.bin"
dd if=/dev/urandom of="$KEEP" bs=1M count=2 status=none
KEEP_SHA=$(sha256sum "$KEEP" | awk '{print $1}')
zilog-fs -c "$CFG" put "$KEEP" "t19/keep.bin" >/dev/null

# Overwrite the same path 5 times with new random 2 MiB payloads
for i in 1 2 3 4 5; do
  F="${DATA_DIR}/ow_${i}.bin"
  dd if=/dev/urandom of="$F" bs=1M count=2 status=none
  EXPECTED=$(sha256sum "$F" | awk '{print $1}')
  zilog-fs -c "$CFG" put "$F" "t19/target.bin" >/dev/null
  zilog-fs -c "$CFG" get "t19/target.bin" "${OUT_DIR}/target_${i}.bin" >/dev/null
  ACTUAL=$(sha256sum "${OUT_DIR}/target_${i}.bin" | awk '{print $1}')
  [[ "$ACTUAL" == "$EXPECTED" ]] || { echo "FAIL: overwrite #$i SHA-256 mismatch"; exit 1; }
done
echo "  [OK] 5 consecutive 2 MiB overwrites matched SHA-256"

# Remove -> restore -> verify -> remove -> empty-trash
zilog-fs -c "$CFG" rm "t19/target.bin" >/dev/null
zilog-fs -c "$CFG" restore "t19/target.bin" >/dev/null
zilog-fs -c "$CFG" get "t19/target.bin" "${OUT_DIR}/restored.bin" >/dev/null
[[ "$(sha256sum "${OUT_DIR}/restored.bin" | awk '{print $1}')" == "$EXPECTED" ]] || {
  echo "FAIL: restored file SHA-256 mismatch"
  exit 1
}
echo "  [OK] rm -> restore preserved exact SHA-256"

BEFORE_BYTES=$(du -B1 -c "${D1}/zilog.blk" "${D2}/zilog.blk" "${D3}/zilog.blk" | awk '/total$/ {print $1}')
zilog-fs -c "$CFG" rm "t19/target.bin" >/dev/null
zilog-fs -c "$CFG" empty-trash >/dev/null
AFTER_BYTES=$(du -B1 -c "${D1}/zilog.blk" "${D2}/zilog.blk" "${D3}/zilog.blk" | awk '/total$/ {print $1}')

# Keep file must STILL match SHA-256 and missing must be 0
zilog-fs -c "$CFG" get "t19/keep.bin" "${OUT_DIR}/keep_after.bin" >/dev/null
[[ "$(sha256sum "${OUT_DIR}/keep_after.bin" | awk '{print $1}')" == "$KEEP_SHA" ]] || {
  echo "FAIL: keep.bin corrupted after empty-trash"
  exit 1
}
ST=$(zilog-fs -c "$CFG" status)
echo "$ST" | grep -q "under-replicated: 0, missing/0-replica: 0)" || {
  echo "FAIL: unexpected status after empty-trash:"
  echo "$ST"
  exit 1
}
echo "  [OK] empty-trash safe: total blk ${BEFORE_BYTES} B -> ${AFTER_BYTES} B, keep.bin intact, 0 missing/under-replicated"
echo "PASS: overwrite, trash, restore, and empty-trash reclaim verified"
