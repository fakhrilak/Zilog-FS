#!/usr/bin/env bash
set -euo pipefail

# Test 17: Isolated Hybrid Erasure Coding (EC 2+1) lifecycle, single-disk/shard loss recovery,
# and storage-overhead comparison against replicated small files.
#
# Runs in a completely isolated temporary directory under /tmp/zilog_test_t17_*
# so the live production cluster is never modified.

TMP_ROOT="/tmp/zilog_test_t17_$$"
CFG="${TMP_ROOT}/zilog-fs.toml"
D1="${TMP_ROOT}/d1"
D2="${TMP_ROOT}/d2"
D3="${TMP_ROOT}/d3"
DATA_DIR="${TMP_ROOT}/src"
OUT_DIR="${TMP_ROOT}/out"

cleanup() {
  rm -rf "$TMP_ROOT" 2>/dev/null || true
}
trap cleanup EXIT

mkdir -p "$D1" "$D2" "$D3" "$DATA_DIR" "$OUT_DIR"

echo "=== [1/5] Init isolated 3-disk cluster with EC 2+1 (min=4 MiB) ==="
zilog-fs -c "$CFG" init -r 2 -m 1 -d "d1=${D1}" -d "d2=${D2}" -d "d3=${D3}"
python3 - "$CFG" <<'PY'
import re, sys
p = sys.argv[1]
txt = open(p).read()
# Replace or insert top-level EC keys before the first table header (`[...`).
for k, v in [("ec_data_shards", 2), ("ec_parity_shards", 1), ("ec_min_size_mb", 4)]:
    if re.search(rf"^{k}\s*=", txt, re.M):
        txt = re.sub(rf"^{k}\s*=.*$", f"{k} = {v}", txt, flags=re.M)
    else:
        txt = f"{k} = {v}\n" + txt
open(p, "w").write(txt)
PY

echo "=== [2/5] Create big file (6 MiB -> EC 2+1) & small file (512 KiB -> replication=2) ==="
BIG_FILE="${DATA_DIR}/big_6m.bin"
SMALL_FILE="${DATA_DIR}/small_512k.bin"
python3 - "$BIG_FILE" "$SMALL_FILE" <<'PY'
import os, sys
with open(sys.argv[1], "wb") as f:
    f.write(os.urandom(6 * 1024 * 1024))
with open(sys.argv[2], "wb") as f:
    f.write(os.urandom(512 * 1024))
PY

BIG_SHA=$(sha256sum "$BIG_FILE" | awk '{print $1}')
SMALL_SHA=$(sha256sum "$SMALL_FILE" | awk '{print $1}')

zilog-fs -c "$CFG" put "$BIG_FILE" "ec-test/big_6m.bin" >/dev/null
zilog-fs -c "$CFG" put "$SMALL_FILE" "ec-test/small_512k.bin" >/dev/null

ST_BIG=$(zilog-fs -c "$CFG" stat "ec-test/big_6m.bin")
ST_SMALL=$(zilog-fs -c "$CFG" stat "ec-test/small_512k.bin")
echo "--- stat big_6m.bin ---"
echo "$ST_BIG"
echo "--- stat small_512k.bin ---"
echo "$ST_SMALL"

if ! echo "$ST_BIG" | grep -q "EC 2+1"; then
  echo "FAIL: expected big_6m.bin to use EC 2+1"
  exit 1
fi
if echo "$ST_SMALL" | grep -q "EC "; then
  echo "FAIL: expected small_512k.bin (< 4 MiB) to stay on replication, not EC"
  exit 1
fi

echo "=== [3/5] Storage comparison: EC 2+1 vs replication=2 ==="
python3 - "$ST_BIG" "$ST_SMALL" <<'PY'
import re, sys

st_big, st_small = sys.argv[1], sys.argv[2]
big_logical = 6 * 1024 * 1024
small_logical = 512 * 1024

m = re.search(r"EC (\d+)\+(\d+) \(shard=(\d+) B\)", st_big)
assert m, "could not parse EC shard size from stat"
k, p, shard_sz = int(m.group(1)), int(m.group(2)), int(m.group(3))
big_stored = (k + p) * shard_sz
big_rep2 = big_logical * 2
big_saved = big_rep2 - big_stored
big_saved_pct = (big_saved / big_rep2) * 100.0

rep_line = re.search(r"Replicas: \[(.*?)\]", st_small)
assert rep_line, "could not parse replicas for small file"
n_reps = len([x for x in rep_line.group(1).split(",") if x.strip()])
small_stored = small_logical * n_reps

print(f"  File           Mode            Logical     Actual Stored   Overhead   vs Rep=2")
print(f"  big_6m.bin     EC {k}+{p}          {big_logical/1048576:5.2f} MiB   {big_stored/1048576:6.2f} MiB      {big_stored/big_logical:.2f}x     save {big_saved/1048576:.2f} MiB ({big_saved_pct:.0f}%)")
print(f"  small_512k.bin Replication={n_reps}   {small_logical/1048576:5.2f} MiB   {small_stored/1048576:6.2f} MiB      {small_stored/small_logical:.2f}x     baseline (fast)")
assert big_stored < big_rep2, "EC 2+1 should store less than replication=2"
PY

echo "=== [4/5] Remove 1 shard/block (wipe d3/zilog.blk) and verify degraded read ==="
rm -f "${D3}/zilog.blk"
touch "${D3}/zilog.blk"

zilog-fs -c "$CFG" get "ec-test/big_6m.bin" "${OUT_DIR}/big_degraded.bin" >/dev/null
BIG_DEG_SHA=$(sha256sum "${OUT_DIR}/big_degraded.bin" | awk '{print $1}')
if [[ "$BIG_DEG_SHA" != "$BIG_SHA" ]]; then
  echo "FAIL: degraded EC read SHA-256 mismatch: expected=${BIG_SHA} got=${BIG_DEG_SHA}"
  exit 1
fi
echo "  [OK] EC 2+1 degraded read (1 shard removed) matched SHA-256!"

zilog-fs -c "$CFG" get "ec-test/small_512k.bin" "${OUT_DIR}/small_degraded.bin" >/dev/null
SMALL_DEG_SHA=$(sha256sum "${OUT_DIR}/small_degraded.bin" | awk '{print $1}')
if [[ "$SMALL_DEG_SHA" != "$SMALL_SHA" ]]; then
  echo "FAIL: degraded small-file read SHA-256 mismatch: expected=${SMALL_SHA} got=${SMALL_DEG_SHA}"
  exit 1
fi
echo "  [OK] Small replicated file read (with d3 wiped) matched SHA-256!"

echo "=== [5/5] Run sync --wait and verify EC shard auto-repair ==="
zilog-fs -c "$CFG" sync --wait
ST_AFTER=$(zilog-fs -c "$CFG" status)
echo "--- Status after sync ---"
echo "$ST_AFTER"
echo "--- df after sync ---"
zilog-fs -c "$CFG" df
echo "--- stat big_6m.bin after sync ---"
zilog-fs -c "$CFG" stat "ec-test/big_6m.bin"

if ! echo "$ST_AFTER" | grep -q "under-replicated: 0, missing/0-replica: 0)"; then
  echo "FAIL: expected under-replicated: 0, missing/0-replica: 0 after EC auto-repair sync"
  exit 1
fi
d3_bytes=$(du -B1 "${D3}/zilog.blk" 2>/dev/null | awk '{print $1}' || echo 0)
if (( d3_bytes == 0 )); then
  echo "FAIL: expected d3/zilog.blk to be rebuilt after EC auto-repair sync"
  exit 1
fi
echo "  [OK] d3/zilog.blk rebuilt (${d3_bytes} B) and under-replicated: 0!"

zilog-fs -c "$CFG" get "ec-test/big_6m.bin" "${OUT_DIR}/big_after_sync.bin" >/dev/null
BIG_POST_SHA=$(sha256sum "${OUT_DIR}/big_after_sync.bin" | awk '{print $1}')
if [[ "$BIG_POST_SHA" != "$BIG_SHA" ]]; then
  echo "FAIL: post-sync EC read SHA-256 mismatch"
  exit 1
fi
echo "  [OK] Post-sync EC 2+1 read matched SHA-256!"

zilog-fs -c "$CFG" get "ec-test/small_512k.bin" "${OUT_DIR}/small_after_sync.bin" >/dev/null
SMALL_POST_SHA=$(sha256sum "${OUT_DIR}/small_after_sync.bin" | awk '{print $1}')
if [[ "$SMALL_POST_SHA" != "$SMALL_SHA" ]]; then
  echo "FAIL: post-sync small-file read SHA-256 mismatch"
  exit 1
fi
echo "  [OK] Post-sync small-file read matched SHA-256!"

echo "PASS: EC 2+1 create, savings vs small-file replication, 1-shard loss degraded read, and sync check verified"
