#!/usr/bin/env bash
set -euo pipefail

# zilog-FS Multi-Node Chaos / Monkey Test
# Auto-discovers ALL active disks across all cluster nodes from `zilog-fs disk list`.
# Waits until cluster is healthy (under-replicated=0, missing=0),
# wipes 1 random disk across any node (local or remote via SSH),
# waits for automatic background recovery back to under-replicated=0, and repeats.

SSH_USER="root"
SSH_PASS="${ZILOG_SSH_PASS:-P@ssw0rd*1}"
LOG_FILE="/var/log/zilog-fs/monkey_test.log"
POLL_SECS=5
COOLDOWN_SECS=10
MAX_ROUNDS=0   # 0 = infinite until Ctrl+C
MODE="random"  # random | roundrobin
DRY_RUN=0

usage() {
    cat <<EOF
Usage: $0 [options]
  --rounds N        Number of wipe-and-recover rounds (default: 0 = infinite)
  --poll-secs N     Status polling interval in seconds (default: 5)
  --cooldown N      Extra wait after under-replicated=0 before next wipe (default: 10)
  --random          Pick a random disk across all nodes (default)
  --roundrobin      Cycle through all cluster disks in order
  --dry-run         Simulate wipes without deleting files
  -h, --help        Show this help
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --rounds) MAX_ROUNDS="$2"; shift 2 ;;
        --poll-secs) POLL_SECS="$2"; shift 2 ;;
        --cooldown) COOLDOWN_SECS="$2"; shift 2 ;;
        --random) MODE="random"; shift ;;
        --roundrobin) MODE="roundrobin"; shift ;;
        --dry-run) DRY_RUN=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) echo "Unknown option: $1" >&2; usage; exit 1 ;;
    esac
done

if ! command -v sshpass >/dev/null 2>&1; then
    echo "ERROR: sshpass is required for remote node wipes" >&2
    exit 1
fi

mkdir -p "$(dirname "$LOG_FILE")"
LOCAL_IPS=" $(hostname -I) 127.0.0.1 "

log() {
    local ts
    ts="$(date '+%Y-%m-%d %H:%M:%S')"
    echo "[$ts] $*" | tee -a "$LOG_FILE"
}

is_local_ip() {
    local ip="$1"
    [[ "$LOCAL_IPS" == *" $ip "* ]]
}

# Discover all active disks from `zilog-fs disk list` -> entries of "disk_id|ip|data_dir|desc"
discover_disks() {
    DISKS=()
    while IFS= read -r line; do
        [[ -z "$line" ]] && continue
        DISKS+=("$line")
    done < <(
        zilog-fs disk list | awk '
            NR > 1 && $2 == "active" {
                disk_id = $1
                url = $NF
                desc = $(NF-1)
                ip = url
                sub(/^https?:\/\//, "", ip)
                sub(/:.*/, "", ip)
                dir = desc
                sub(/^[^:]+:/, "", dir)
                if (ip != "" && dir ~ /\/zilog_fs/) {
                    print disk_id "|" ip "|" dir "|" desc
                }
            }
        '
    )
}

# Parse `zilog-fs status` -> sets GLOBAL: TOTAL_FILES UNDER_REP MISSING_FILES
read_status() {
    local out line
    out="$(zilog-fs status 2>&1)" || {
        log "WARN: 'zilog-fs status' failed: $out"
        return 1
    }
    line="$(echo "$out" | grep -E 'Files:' | head -n1 || true)"
    if [[ -z "$line" ]]; then
        log "WARN: Could not parse Files line from status output"
        return 1
    fi
    TOTAL_FILES="$(echo "$line" | sed -nE 's/.*Files:[[:space:]]*([0-9]+).*/\1/p')"
    UNDER_REP="$(echo "$line" | sed -nE 's/.*under-replicated:[[:space:]]*([0-9]+).*/\1/p')"
    MISSING_FILES="$(echo "$line" | sed -nE 's/.*missing\/0-replica:[[:space:]]*([0-9]+).*/\1/p')"
    TOTAL_FILES="${TOTAL_FILES:-0}"
    UNDER_REP="${UNDER_REP:-0}"
    MISSING_FILES="${MISSING_FILES:-0}"
    return 0
}

wait_until_healthy() {
    local start_ts now elapsed last_under="-1"
    start_ts="$(date +%s)"
    while true; do
        if read_status; then
            if [[ "$MISSING_FILES" -gt 0 ]]; then
                log "ALERT: missing/0-replica=${MISSING_FILES} detected! Stopping monkey test to prevent data loss."
                zilog-fs df | tee -a "$LOG_FILE"
                exit 2
            fi
            now="$(date +%s)"
            elapsed=$((now - start_ts))
            if [[ "$UNDER_REP" != "$last_under" ]]; then
                log "Status: files=${TOTAL_FILES} under-replicated=${UNDER_REP} missing=${MISSING_FILES} (elapsed=${elapsed}s)"
                last_under="$UNDER_REP"
            fi
            if [[ "$UNDER_REP" -eq 0 ]]; then
                return 0
            fi
        fi
        sleep "$POLL_SECS"
    done
}

wipe_disk() {
    local ip="$1"
    local dir="$2"
    if [[ -z "$dir" || "$dir" == "/" || "$dir" != */zilog_fs* ]]; then
        log "ERROR: Refusing to wipe unsafe path '$dir' on $ip"
        exit 1
    fi

    if is_local_ip "$ip"; then
        if [[ "$DRY_RUN" -eq 1 ]]; then
            log "[DRY-RUN][LOCAL $ip] Would run: rm -rf '${dir}'/zilog.* && sync"
        else
            rm -rf "${dir:?}"/zilog.* && sync
        fi
    else
        if [[ "$DRY_RUN" -eq 1 ]]; then
            log "[DRY-RUN][REMOTE $ip] Would run via SSH: rm -rf '${dir}'/zilog.* && sync"
        else
            SSHPASS="$SSH_PASS" sshpass -e ssh \
                -o StrictHostKeyChecking=no \
                -o UserKnownHostsFile=/dev/null \
                -o ConnectTimeout=5 \
                -o LogLevel=ERROR \
                "${SSH_USER}@${ip}" \
                "rm -rf '${dir}'/zilog.* && sync"
        fi
    fi
}

discover_disks
if [[ ${#DISKS[@]} -eq 0 ]]; then
    echo "ERROR: No active disks discovered from 'zilog-fs disk list'" >&2
    exit 1
fi

log "=== Starting zilog-FS Multi-Node Monkey Test ==="
log "Discovered ${#DISKS[@]} active disk(s) across cluster:"
for d in "${DISKS[@]}"; do
    IFS='|' read -r did dip ddir ddesc <<< "$d"
    log "  - ${did} @ ${dip} (${ddesc})"
done
log "Mode: $MODE | Poll: ${POLL_SECS}s | Cooldown: ${COOLDOWN_SECS}s | Max rounds: ${MAX_ROUNDS} | Dry-run: ${DRY_RUN}"

round=0
idx=0

trap 'log "=== Monkey Test stopped by user after $round round(s) ==="; exit 0' INT TERM

while true; do
    if [[ "$MAX_ROUNDS" -gt 0 && "$round" -ge "$MAX_ROUNDS" ]]; then
        log "=== Completed all $MAX_ROUNDS round(s) successfully! ==="
        break
    fi

    round=$((round + 1))
    log "--- Round #${round}: waiting for cluster healthy (under-replicated=0, missing=0) ---"
    wait_until_healthy

    if [[ "$round" -gt 1 && "$COOLDOWN_SECS" -gt 0 ]]; then
        log "Cluster healthy! Cooldown ${COOLDOWN_SECS}s before next wipe..."
        sleep "$COOLDOWN_SECS"
        wait_until_healthy
    fi

    # Refresh active disk list before each round
    discover_disks
    if [[ ${#DISKS[@]} -eq 0 ]]; then
        log "ERROR: No active disks available!"
        exit 1
    fi

    if [[ "$MODE" == "random" ]]; then
        pick=$((RANDOM % ${#DISKS[@]}))
    else
        pick=$((idx % ${#DISKS[@]}))
        idx=$((idx + 1))
    fi
    IFS='|' read -r target_id target_ip target_dir target_desc <<< "${DISKS[$pick]}"

    log ">>> Round #${round}: WIPING ${target_id} on ${target_ip} (${target_desc}) <<<"
    wipe_disk "$target_ip" "$target_dir"

    wipe_ts="$(date +%s)"
    log "Wiped ${target_id} (${target_desc}). Waiting for master background scrub to detect & fully recover..."

    sleep "$POLL_SECS"
    if read_status; then
        log "Post-wipe snapshot: files=${TOTAL_FILES} under-replicated=${UNDER_REP} missing=${MISSING_FILES}"
        if [[ "$MISSING_FILES" -gt 0 ]]; then
            log "ALERT: missing/0-replica=${MISSING_FILES} after wipe! Aborting monkey test."
            zilog-fs df | tee -a "$LOG_FILE"
            exit 2
        fi
    fi

    wait_until_healthy
    rec_secs=$(( $(date +%s) - wipe_ts ))
    log "<<< Round #${round} RECOVERED in ${rec_secs}s (target=${target_id} ${target_desc}, files=${TOTAL_FILES}, under-replicated=0, missing=0) >>>"
    zilog-fs df | tee -a "$LOG_FILE"
done
