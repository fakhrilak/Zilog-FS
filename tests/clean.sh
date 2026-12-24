#!/usr/bin/env bash
set -euo pipefail
# Cleans up all files and folders created by the Zilog-FS test suite.
#
# Usage:
#   ./tests/clean.sh          # remove all /_zilog_tests/* artifacts on cluster + /tmp test scratch
#   ./tests/clean.sh --all    # also remove finished job logs/json (keeps running jobs and backups)

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
NFS_MNT="${NFS_MNT:-/mnt/zilog-fs}"
JOBS_DIR="$(dirname "$CONFIG")/jobs"
LOG_JOBS_DIR="/var/log/zilog-fs/jobs"
CLEAN_ALL=0
if [[ "${1:-}" == "--all" ]]; then
  CLEAN_ALL=1
fi

echo "Cleaning Zilog-FS test artifacts..."

# 1. Remove isolated test prefix on NFS mount (covers test_01..13, small_files_stress, bench_5gb)
for prefix in "${NFS_MNT}/_zilog_tests" "${NFS_MNT}/_small_files_stress" "${NFS_MNT}/_bench_5gb"; do
  if [[ -e "$prefix" ]]; then
    echo "  Removing ${prefix}"
    rm -rf "$prefix"
  fi
done

# 2. Remove any leftover local temp files created by test scripts
rm -rf /tmp/zilog_test_* /tmp/zilog-test-* 2>/dev/null || true

# 3. Optionally remove finished job JSON/logs (never touch running jobs or metadata backups)
if (( CLEAN_ALL == 1 )) && [[ -d "$JOBS_DIR" ]]; then
  cleaned=0
  for jf in "${JOBS_DIR}"/*.json; do
    [[ -f "$jf" ]] || continue
    state=$(awk -F'"' '/"state"/ {print $4; exit}' "$jf" || true)
    if [[ "$state" != "running" ]]; then
      base="${jf%.json}"
      name="$(basename "$base")"
      rm -f "$jf" "${base}.log" "${LOG_JOBS_DIR}/${name}.log"
      cleaned=$((cleaned + 1))
    fi
  done
  echo "  Removed ${cleaned} finished job record(s)/log(s) from ${JOBS_DIR}"
fi

echo "Clean complete."
