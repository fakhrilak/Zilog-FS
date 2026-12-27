#!/usr/bin/env bash
set -euo pipefail

# Benchmark: 5 GiB put-direct upload + concurrent latency check for NFS ls, CLI ls, status, and df.
# Usage:
#   ./tests/bench_5gb.sh              # keeps uploaded /bench5g/ files
#   ./tests/bench_5gb.sh --cleanup    # removes /bench5g/ after benchmark
# Env overrides:
#   CONFIG=/etc/zilog-fs/zilog-fs.toml
#   MASTER=http://127.0.0.1:9001
#   NFS_MNT=/mnt/zilog-fs
#   NFS_DEEP=/mnt/zilog-fs/immich-rs/ftp
#   CHUNK_MB=256
#   TOTAL_GB=5
#   DEST_PREFIX=/bench5g

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
MASTER="${MASTER:-http://127.0.0.1:9001}"
NFS_MNT="${NFS_MNT:-/mnt/zilog-fs}"
NFS_DEEP="${NFS_DEEP:-/mnt/zilog-fs/immich-rs/ftp}"
CHUNK_MB="${CHUNK_MB:-256}"
TOTAL_GB="${TOTAL_GB:-5}"
DEST_PREFIX="${DEST_PREFIX:-/bench5g}"
CLEANUP=0
if [[ "${1:-}" == "--cleanup" ]]; then
  CLEANUP=1
fi

TOTAL_MB=$((TOTAL_GB * 1024))
PARTS=$((TOTAL_MB / CHUNK_MB))
if (( PARTS < 1 )); then
  echo "Invalid TOTAL_GB=$TOTAL_GB / CHUNK_MB=$CHUNK_MB" >&2
  exit 1
fi

TMP_FILE="/tmp/zilog_bench_${CHUNK_MB}m_$$.bin"
STATS_FILE="/tmp/zilog_bench_stats_$$.tsv"
UPLOAD_LOG="/tmp/zilog_bench_upload_$$.log"
UPLOAD_PID=""

cleanup_tmp() {
  if [[ -n "$UPLOAD_PID" ]] && kill -0 "$UPLOAD_PID" 2>/dev/null; then
    kill "$UPLOAD_PID" 2>/dev/null || true
    wait "$UPLOAD_PID" 2>/dev/null || true
  fi
  rm -f "$TMP_FILE" "$STATS_FILE" "$UPLOAD_LOG"
}
trap cleanup_tmp EXIT

ms_now() {
  date +%s%3N
}

measure_cmd() {
  local label="$1"
  local phase="$2"
  shift 2
  local t0 t1 dt rc=0
  t0=$(ms_now)
  timeout 15 "$@" >/dev/null 2>&1 || rc=$?
  t1=$(ms_now)
  dt=$((t1 - t0))
  printf "%s\t%s\t%d\t%d\n" "$phase" "$label" "$dt" "$rc" >> "$STATS_FILE"
  printf "  [%-10s] %-24s %5d ms (rc=%d)\n" "$phase" "$label" "$dt" "$rc"
}

run_probe_round() {
  local phase="$1"
  measure_cmd "nfs ls /" "$phase" ls "$NFS_MNT"
  if [[ -d "$NFS_DEEP" ]]; then
    measure_cmd "nfs ls deep" "$phase" ls "$NFS_DEEP"
  fi
  measure_cmd "cli ls /" "$phase" zilog-fs --config "$CONFIG" ls /
  measure_cmd "cli status" "$phase" zilog-fs --config "$CONFIG" status
  measure_cmd "cli df" "$phase" zilog-fs --config "$CONFIG" df
}

print_summary() {
  echo ""
  echo "==================== LATENCY SUMMARY (ms) ===================="
  printf "%-12s %-18s %6s %7s %7s %7s %5s\n" "PHASE" "OP" "COUNT" "MIN" "AVG" "MAX" "ERR"
  awk -F'\t' '
    {
      k = $1 SUBSEP $2
      c[k]++
      s[k] += $3
      if (!(k in mn) || $3 < mn[k]) mn[k] = $3
      if (!(k in mx) || $3 > mx[k]) mx[k] = $3
      if ($4 != 0) err[k]++
    }
    END {
      for (k in c) {
        split(k, p, SUBSEP)
        printf "%-12s %-18s %6d %7d %7.1f %7d %5d\n", p[1], p[2], c[k], mn[k], s[k]/c[k], mx[k], err[k]+0
      }
    }
  ' "$STATS_FILE" | sort
  echo "=============================================================="
}

echo "Creating reusable ${CHUNK_MB} MiB dummy file at $TMP_FILE..."
head -c $((CHUNK_MB * 1024 * 1024)) /dev/urandom > "$TMP_FILE"
: > "$STATS_FILE"

echo ""
echo "=== 1) Baseline (before put-direct) ==="
run_probe_round "baseline"

echo ""
echo "=== 2) Starting ${TOTAL_GB} GiB put-direct (${PARTS} x ${CHUNK_MB} MiB -> ${DEST_PREFIX}) ==="
UP_T0=$(ms_now)
(
  for i in $(seq -w 1 "$PARTS"); do
    zilog-fs --config "$CONFIG" put-direct "$MASTER" "$TMP_FILE" "${DEST_PREFIX}/part-${i}.bin" >> "$UPLOAD_LOG" 2>&1
  done
) &
UPLOAD_PID=$!

ROUND=1
while kill -0 "$UPLOAD_PID" 2>/dev/null; do
  echo "--- Probe round #${ROUND} (during put-direct) ---"
  run_probe_round "during"
  ROUND=$((ROUND + 1))
  sleep 2
done

UP_RC=0
wait "$UPLOAD_PID" || UP_RC=$?
UPLOAD_PID=""
UP_T1=$(ms_now)
UP_MS=$((UP_T1 - UP_T0))

if (( UP_RC != 0 )); then
  echo "ERROR: put-direct failed (rc=$UP_RC). Last log lines:" >&2
  tail -n 20 "$UPLOAD_LOG" >&2
  exit "$UP_RC"
fi

echo ""
echo "=== put-direct complete ==="
awk -v mb=$((PARTS * CHUNK_MB)) -v ms="$UP_MS" 'BEGIN {
  sec = ms / 1000.0
  printf "Uploaded: %d MiB (%.2f GiB) in %.2f s (%.2f MiB/s logical)\n", mb, mb/1024.0, sec, mb/sec
}'

echo ""
echo "=== 3) Post-upload (after put-direct) ==="
run_probe_round "after"

print_summary

echo ""
echo "=== Final cluster status ==="
zilog-fs --config "$CONFIG" status
zilog-fs --config "$CONFIG" df

if (( CLEANUP == 1 )); then
  echo ""
  echo "=== Cleaning up ${DEST_PREFIX} ==="
  zilog-fs --config "$CONFIG" rm -r "$DEST_PREFIX" || true
  echo "Cleanup done."
fi
