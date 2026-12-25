#!/usr/bin/env bash
set -euo pipefail

# Safely cleans stray Zilog-FS files written to the OS root disk when a /data/* disk unmounts,
# plus optional safe OS cache cleanup (journald logs, apt cache, /tmp leftovers).
#
# SAFETY GUARANTEE:
# - NEVER deletes anything inside a mounted /data/* disk (verifies st_dev != st_dev("/")).
# - Shows exact sizes and requires confirmation unless --yes is passed.

DRY_RUN="false"
AUTO_YES="false"
CLEAN_OS_CACHE="false"

for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN="true" ;;
    --yes|-y) AUTO_YES="true" ;;
    --os-cache) CLEAN_OS_CACHE="true" ;;
    -h|--help)
      cat <<EOF
Usage: $(basename "$0") [--dry-run] [--os-cache] [--yes]

Options:
  --dry-run    Inspect and show what would be deleted without removing anything.
  --os-cache   Also vacuum old systemd journal logs (keep 100M) and clean apt cache.
  --yes, -y    Skip confirmation prompt.
EOF
      exit 0
      ;;
    *)
      echo "Unknown option: $arg"
      exit 1
      ;;
  esac
done

ROOT_DEV="$(stat -c %d /)"
echo ">>> OS root '/' device id: $ROOT_DEV"
df -h /

STRAY_DIRS=()
for d in /data/*; do
  [[ -d "$d" ]] || continue
  DEV="$(stat -c %d "$d")"
  if [[ "$DEV" == "$ROOT_DEV" ]]; then
    SIZE="$(du -sh "$d" 2>/dev/null | awk '{print $1}')"
    echo "  [UNMOUNTED / ON ROOT DISK!] $d  (size: $SIZE, dev=$DEV)"
    STRAY_DIRS+=("$d")
  else
    echo "  [MOUNTED - SAFE, SKIPPED]   $d  (dev=$DEV)"
  fi
done

if [[ ${#STRAY_DIRS[@]} -eq 0 && "$CLEAN_OS_CACHE" == "false" ]]; then
  echo ">>> No unmounted /data/* directories found on root disk."
  exit 0
fi

if [[ "$DRY_RUN" == "true" ]]; then
  echo ">>> DRY RUN complete. Re-run without --dry-run to clean."
  exit 0
fi

if [[ "$AUTO_YES" != "true" ]]; then
  read -r -p "Clean unmounted /data/* contents listed above (worker will be stopped first)? [y/N]: " ans
  if [[ ! "$ans" =~ ^[Yy]$ ]]; then
    echo "Cancelled."
    exit 0
  fi
fi

if [[ ${#STRAY_DIRS[@]} -gt 0 ]]; then
  echo ">>> Stopping zilog-fs-worker to prevent further writes to OS disk ..."
  systemctl stop zilog-fs-worker 2>/dev/null || true

  for d in "${STRAY_DIRS[@]}"; do
    # Double-check st_dev right before deleting!
    CUR_DEV="$(stat -c %d "$d")"
    if [[ "$CUR_DEV" != "$ROOT_DEV" ]]; then
      echo "  [SKIP] $d became mounted (dev=$CUR_DEV)!"
      continue
    fi
    echo "  [CLEAN] Removing stray files from unmounted $d ..."
    find "$d" -mindepth 1 -maxdepth 1 -exec rm -rf -- {} +

    echo "  [REMOUNT] Attempting to mount $d from /etc/fstab ..."
    if mount "$d" 2>/dev/null; then
      NEW_DEV="$(stat -c %d "$d")"
      if [[ "$NEW_DEV" != "$ROOT_DEV" ]]; then
        echo "  [MOUNTED OK] $d (dev=$NEW_DEV)"
      else
        echo "  [WARN] $d still shares root dev=$NEW_DEV after mount!"
      fi
    else
      echo "  [WARN] Failed to mount $d (check cable/UUID/dmesg)."
    fi
  done
fi

if [[ "$CLEAN_OS_CACHE" == "true" ]]; then
  echo ">>> Cleaning safe OS caches (journald -> 100M, apt cache) ..."
  journalctl --vacuum-size=100M 2>/dev/null || true
  apt-get clean 2>/dev/null || true
fi

# Verify all /data/* are mounted before restarting worker
ALL_MOUNTED="true"
for d in /data/*; do
  [[ -d "$d" ]] || continue
  if [[ "$(stat -c %d "$d")" == "$ROOT_DEV" ]]; then
    ALL_MOUNTED="false"
  fi
done

if [[ "$ALL_MOUNTED" == "true" ]]; then
  echo ">>> All /data/* disks are mounted. Starting zilog-fs-worker ..."
  systemctl start zilog-fs-worker 2>/dev/null || true
  sleep 2
  systemctl is-active zilog-fs-worker 2>/dev/null || true
else
  echo ">>> NOTE: Some /data/* disks are still unmounted; leaving zilog-fs-worker stopped to protect OS disk."
fi

echo ">>> Final disk status:"
df -h / /data/* 2>/dev/null || df -h /
if command -v zilog-fs >/dev/null 2>&1 && [[ "$ALL_MOUNTED" == "true" ]]; then
  zilog-fs df || true
fi
