#!/usr/bin/env bash
# Test upload langsung client -> worker (master hanya alloc + commit).
# Pakai: bash tests/put_direct_test.sh [MASTER_URL=http://127.0.0.1:9001] [SIZE_MB=200] [N_SMALL=100]
set -euo pipefail
MASTER="${1:-http://127.0.0.1:9001}"
SIZE_MB="${2:-200}"
N_SMALL="${3:-100}"
CFG="${ZILOG_FS_CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
Z="zilog-fs --config $CFG"
VDIR="/direct-test-$$"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
fail=0

echo "== 1. file besar ${SIZE_MB}MB =="
head -c $((SIZE_MB*1024*1024)) /dev/urandom > "$TMP/big"
s=$(date +%s.%N)
$Z put-direct "$MASTER" "$TMP/big" "$VDIR/big" >/dev/null
e=$(date +%s.%N)
echo "upload: $(echo "$e - $s" | bc)s  ($(echo "$SIZE_MB / ($e - $s)" | bc) MB/s)"
$Z get "$VDIR/big" "$TMP/big.out" >/dev/null
cmp "$TMP/big" "$TMP/big.out" && echo "big: OK" || { echo "big: BEDA"; fail=1; }

echo "== 2. ${N_SMALL} file kecil (paralel 8) =="
mkdir -p "$TMP/small"
for i in $(seq 1 "$N_SMALL"); do head -c $((RANDOM % 8000 + 1)) /dev/urandom > "$TMP/small/f$i"; done
s=$(date +%s.%N)
seq 1 "$N_SMALL" | xargs -P8 -I{} $Z put-direct "$MASTER" "$TMP/small/f{}" "$VDIR/s/f{}" >/dev/null
e=$(date +%s.%N)
echo "upload: $(echo "$e - $s" | bc)s  ($(echo "$N_SMALL / ($e - $s)" | bc) files/s)"
bad=0
for i in $(seq 1 "$N_SMALL"); do
  $Z get "$VDIR/s/f$i" "$TMP/o" >/dev/null 2>&1 && cmp -s "$TMP/small/f$i" "$TMP/o" || bad=$((bad+1))
done
echo "verify: ok=$((N_SMALL-bad)) bad=$bad"
[ "$bad" -eq 0 ] || fail=1

echo "== 3. cleanup =="
$Z rm -f "$VDIR/big" >/dev/null
for i in $(seq 1 "$N_SMALL"); do $Z rm -f "$VDIR/s/f$i" >/dev/null 2>&1 || true; done
$Z rm -f "$VDIR/s" >/dev/null 2>&1 || true
$Z rm -f "$VDIR" >/dev/null 2>&1 || true
[ "$fail" -eq 0 ] && echo PASS || { echo FAIL; exit 1; }
