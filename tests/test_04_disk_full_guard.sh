#!/usr/bin/env bash
set -euo pipefail
# Test 04: Disk capacity, mount, and free-space health check (prevents ENOSPC surprises).

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
MAX_DISK_PCT="${MAX_DISK_PCT:-90}"

DF_OUT=$(zilog-fs --config "$CONFIG" df)
echo "$DF_OUT"

FAIL=0
while read -r disk state _ _ _ _ pct _; do
  [[ "$disk" == "Disk" || -z "$disk" ]] && continue
  if [[ "$state" == "active" ]]; then
    num="${pct%%%}"
    if [[ "$num" =~ ^[0-9]+$ ]] && (( num >= MAX_DISK_PCT )); then
      echo "FAIL: disk $disk usage ${pct} >= ${MAX_DISK_PCT}%"
      FAIL=1
    fi
  fi
done <<< "$DF_OUT"

[[ "$FAIL" -eq 0 ]] && echo "PASS: all active disks below ${MAX_DISK_PCT}% usage"
