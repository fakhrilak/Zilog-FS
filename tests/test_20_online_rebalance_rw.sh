#!/usr/bin/env bash
set -euo pipefail

# Test 20: Isolated online rebalance with concurrent read/write operations.
# Seeds files across 2 disks, adds 3rd disk, runs rebalance while concurrently
# putting new files and reading existing files, and verifies SHA-256 of everything.

TMP_ROOT="/tmp/zilog_test_t20_$$"
CFG="${TMP_ROOT}/zilog-fs.toml"
D1="${TMP_ROOT}/d1"; D2="${TMP_ROOT}/d2"; D3="${TMP_ROOT}/d3"
DATA_DIR="${TMP_ROOT}/src"; OUT_DIR="${TMP_ROOT}/out"
MANIFEST="${TMP_ROOT}/sha256.txt"
cleanup() { rm -rf "$TMP_ROOT" 2>/dev/null || true; }
trap cleanup EXIT

mkdir -p "$D1" "$D2" "$D3" "$DATA_DIR" "$OUT_DIR"
zilog-fs -c "$CFG" init -r 2 -m 1 -d "d1=${D1}" -d "d2=${D2}"

for i in $(seq -w 1 12); do
  F="${DATA_DIR}/seed_${i}.bin"
  dd if=/dev/urandom of="$F" bs=512K count=1 status=none
  echo "$(sha256sum "$F" | awk '{print $1}')  seed_${i}.bin" >> "$MANIFEST"
  zilog-fs -c "$CFG" put "$F" "t20/seed_${i}.bin" >/dev/null
done

# Add 3rd disk
zilog-fs -c "$CFG" recom d3 -p "$D3" --wait >/dev/null

# Start rebalance in foreground subprocess + concurrent puts/gets
zilog-fs -c "$CFG" rebalance --wait > "${TMP_ROOT}/reb.log" 2>&1 &
REB_PID=$!

for i in $(seq -w 1 6); do
  F="${DATA_DIR}/live_${i}.bin"
  dd if=/dev/urandom of="$F" bs=256K count=1 status=none
  echo "$(sha256sum "$F" | awk '{print $1}')  live_${i}.bin" >> "$MANIFEST"
  zilog-fs -c "$CFG" put "$F" "t20/live_${i}.bin" >/dev/null
  zilog-fs -c "$CFG" get "t20/seed_01.bin" "${OUT_DIR}/probe_${i}.bin" >/dev/null
done

wait "$REB_PID"

checked=0
while read -r expected name; do
  zilog-fs -c "$CFG" get "t20/${name}" "${OUT_DIR}/${name}" >/dev/null
  actual=$(sha256sum "${OUT_DIR}/${name}" | awk '{print $1}')
  if [[ "$actual" != "$expected" ]]; then
    echo "FAIL: SHA-256 mismatch for ${name}: expected=${expected} actual=${actual}"
    exit 1
  fi
  checked=$((checked + 1))
done < "$MANIFEST"

ST=$(zilog-fs -c "$CFG" status)
echo "$ST" | grep -q "missing/0-replica: 0)" || { echo "FAIL: missing blocks after online rebalance"; echo "$ST"; exit 1; }
echo "  [OK] All ${checked} files (seeded + live) matched SHA-256, 0 missing"
echo "PASS: online rebalance with concurrent read/write verified"
