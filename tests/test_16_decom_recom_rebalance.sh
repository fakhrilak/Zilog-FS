#!/usr/bin/env bash
set -euo pipefail

# Test 16: Full isolated disk lifecycle starting from 0:
#   init (3 disks) -> seed files -> decom d3 -> verify integrity
#                  -> recom d3 -> rebalance -> verify spread & integrity
#
# Runs in a completely isolated temporary directory under /tmp/zilog_test_t16_*
# so the live production cluster is never modified.

TMP_ROOT="/tmp/zilog_test_t16_$$"
CFG="${TMP_ROOT}/zilog-fs.toml"
D1="${TMP_ROOT}/d1"
D2="${TMP_ROOT}/d2"
D3="${TMP_ROOT}/d3"
DATA_DIR="${TMP_ROOT}/src"
OUT_DIR="${TMP_ROOT}/out"
MANIFEST="${TMP_ROOT}/sha256.txt"

cleanup() {
  rm -rf "$TMP_ROOT" 2>/dev/null || true
}
trap cleanup EXIT

mkdir -p "$D1" "$D2" "$D3" "$DATA_DIR" "$OUT_DIR"

echo "=== [1/5] Init isolated 3-disk cluster from 0 ==="
zilog-fs -c "$CFG" init -r 2 -m 1 -d "d1=${D1}" -d "d2=${D2}" -d "d3=${D3}"
zilog-fs -c "$CFG" df

echo "=== [2/5] Seed mixed test files ==="
python3 - "$DATA_DIR" "$MANIFEST" <<'PY'
import hashlib, os, sys

data_dir, manifest_path = sys.argv[1:3]
sizes = [
    4 * 1024, 16 * 1024, 32 * 1024, 64 * 1024, 128 * 1024,
    256 * 1024, 512 * 1024, 1024 * 1024, 1536 * 1024, 2 * 1024 * 1024,
    7 * 1024, 4095, 4097, 65536, 100 * 1024,
    200 * 1024, 300 * 1024, 400 * 1024, 500 * 1024, 768 * 1024,
]
lines = []
for i, sz in enumerate(sizes):
    name = f"file_{i:02d}_{sz}.bin"
    path = os.path.join(data_dir, name)
    buf = os.urandom(sz)
    with open(path, "wb") as f:
        f.write(buf)
    lines.append(f"{hashlib.sha256(buf).hexdigest()}  {name}\n")
with open(manifest_path, "w") as f:
    f.writelines(lines)
print(f"Generated {len(sizes)} files ({sum(sizes)/1024/1024:.2f} MiB)")
PY

while read -r _sha name; do
  zilog-fs -c "$CFG" put "${DATA_DIR}/${name}" "lifecycle/${name}" >/dev/null
done < "$MANIFEST"

verify_all_files() {
  local phase="$1"
  local checked=0
  rm -rf "${OUT_DIR:?}"/*
  while read -r expected name; do
    zilog-fs -c "$CFG" get "lifecycle/${name}" "${OUT_DIR}/${name}" >/dev/null
    actual=$(sha256sum "${OUT_DIR}/${name}" | awk '{print $1}')
    if [[ "$actual" != "$expected" ]]; then
      echo "FAIL [${phase}]: SHA-256 mismatch for ${name}: expected=${expected} actual=${actual}"
      exit 1
    fi
    checked=$((checked + 1))
  done < "$MANIFEST"
  echo "  [OK] [${phase}] All ${checked} files matched SHA-256"
}

check_zero_missing() {
  local phase="$1"
  local st
  st=$(zilog-fs -c "$CFG" status)
  echo "$st"
  if ! echo "$st" | grep -q "missing/0-replica: 0)"; then
    echo "FAIL [${phase}]: missing/0-replica is not 0"
    exit 1
  fi
}

echo "--- Initial status & df ---"
check_zero_missing "init"
zilog-fs -c "$CFG" df

echo "=== [3/5] Decommission d3 ==="
zilog-fs -c "$CFG" decom d3 --wait
df_decom=$(zilog-fs -c "$CFG" df)
echo "$df_decom"
echo "$df_decom" | awk '$1=="d3" && $2=="decom" {ok=1} END {exit ok?0:1}' || {
  echo "FAIL: d3 is not in decom state"
  exit 1
}
check_zero_missing "after-decom"
verify_all_files "after-decom"

echo "=== [4/5] Recommission d3 ==="
zilog-fs -c "$CFG" recom d3 --wait
df_recom=$(zilog-fs -c "$CFG" df)
echo "$df_recom"
echo "$df_recom" | awk '$1=="d3" && $2=="active" {ok=1} END {exit ok?0:1}' || {
  echo "FAIL: d3 is not back to active state"
  exit 1
}
check_zero_missing "after-recom"

echo "=== [5/5] Rebalance across d1, d2, d3 ==="
zilog-fs -c "$CFG" rebalance --wait
df_reb=$(zilog-fs -c "$CFG" df)
echo "$df_reb"
d3_bytes=$(du -B1 "${D3}/zilog.blk" 2>/dev/null | awk '{print $1}' || echo 0)
if (( d3_bytes == 0 )); then
  echo "FAIL: d3 still has 0 bytes after rebalance"
  exit 1
fi
echo "  [OK] d3 allocated after rebalance: ${d3_bytes} B"
check_zero_missing "after-rebalance"
verify_all_files "after-rebalance"

echo "PASS: full lifecycle (init 3 disks -> decom d3 -> recom d3 -> rebalance) verified"
