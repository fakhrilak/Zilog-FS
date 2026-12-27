#!/usr/bin/env bash
set -euo pipefail

# Test 21: Isolated metadata backup & restore verification.
# Seeds files -> runs rebalance (creates jobs/backups/pre-rebalance-*.meta)
# -> deletes live zilog-fs.meta -> restores from backup -> verifies SHA-256 of all files.

TMP_ROOT="/tmp/zilog_test_t21_$$"
CFG="${TMP_ROOT}/zilog-fs.toml"
META="${TMP_ROOT}/zilog-fs.meta"
BACKUP_DIR="${TMP_ROOT}/jobs/backups"
D1="${TMP_ROOT}/d1"; D2="${TMP_ROOT}/d2"
DATA_DIR="${TMP_ROOT}/src"; OUT_DIR="${TMP_ROOT}/out"
MANIFEST="${TMP_ROOT}/sha256.txt"
cleanup() { rm -rf "$TMP_ROOT" 2>/dev/null || true; }
trap cleanup EXIT

mkdir -p "$D1" "$D2" "$DATA_DIR" "$OUT_DIR"
zilog-fs -c "$CFG" init -r 2 -m 1 -d "d1=${D1}" -d "d2=${D2}"

for i in 1 2 3 4 5; do
  F="${DATA_DIR}/bkp_${i}.bin"
  dd if=/dev/urandom of="$F" bs=128K count=1 status=none
  echo "$(sha256sum "$F" | awk '{print $1}')  bkp_${i}.bin" >> "$MANIFEST"
  zilog-fs -c "$CFG" put "$F" "t21/bkp_${i}.bin" >/dev/null
done

# Trigger rebalance so automatic pre-rebalance metadata backup is created
zilog-fs -c "$CFG" rebalance --wait >/dev/null

BACKUP_FILE=$(ls -1t "${BACKUP_DIR}"/pre-rebalance-*.meta 2>/dev/null | head -n 1 || true)
[[ -n "$BACKUP_FILE" && -s "$BACKUP_FILE" ]] || {
  echo "FAIL: no pre-rebalance metadata backup found in ${BACKUP_DIR}"
  exit 1
}
echo "  [OK] Found metadata backup: $(basename "$BACKUP_FILE")"

# Simulate metadata loss and restore from backup (including WAL/edits sidecar if present)
EDITS="${TMP_ROOT}/zilog-fs.edits"
rm -f "$META" "$EDITS"
cp "$BACKUP_FILE" "$META"
if [[ -f "${BACKUP_FILE}.edits" ]]; then
  cp "${BACKUP_FILE}.edits" "$EDITS"
fi

checked=0
while read -r expected name; do
  zilog-fs -c "$CFG" get "t21/${name}" "${OUT_DIR}/${name}" >/dev/null
  actual=$(sha256sum "${OUT_DIR}/${name}" | awk '{print $1}')
  [[ "$actual" == "$expected" ]] || { echo "FAIL: SHA-256 mismatch after restore for ${name}"; exit 1; }
  checked=$((checked + 1))
done < "$MANIFEST"

ST=$(zilog-fs -c "$CFG" status)
echo "$ST" | grep -q "missing/0-replica: 0)" || { echo "FAIL: missing blocks after restore"; echo "$ST"; exit 1; }
echo "  [OK] Restored metadata verified: ${checked}/${checked} files matched SHA-256, 0 missing"
echo "PASS: metadata backup & restore verified"
