#!/usr/bin/env bash
set -euo pipefail
# Test 03: Latency SLA regression test (catches redb mtime reload storms & slow CLI/NFS ops).
# Uses Python `time.monotonic()` so NTP/VM wall-clock adjustments cannot cause false spikes.

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
NFS_MNT="${NFS_MNT:-/mnt/zilog-fs}"
MAX_NFS_P95_MS="${MAX_NFS_P95_MS:-150}"
MAX_CLI_P95_MS="${MAX_CLI_P95_MS:-500}"
ITERS="${ITERS:-10}"

python3 - "$CONFIG" "$NFS_MNT" "$MAX_NFS_P95_MS" "$MAX_CLI_P95_MS" "$ITERS" <<'PY'
import os, subprocess, sys, time

cfg, nfs_mnt, max_nfs_s, max_cli_s, iters_s = sys.argv[1:6]
max_nfs = float(max_nfs_s)
max_cli = float(max_cli_s)
iters = int(iters_s)
failed = False

def check_sla(label, limit, cmd):
    global failed
    # Warm up once
    subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    vals = []
    for _ in range(iters):
        t0 = time.monotonic()
        r = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        dt = (time.monotonic() - t0) * 1000.0
        if r.returncode != 0:
            print(f"FAIL: {label} exited {r.returncode}")
            failed = True
            return
        vals.append(dt)
    vals.sort()
    p50 = vals[len(vals) // 2]
    p95 = vals[min(len(vals) - 1, int((len(vals) - 1) * 0.95))]
    mx = vals[-1]
    print(f"{label:<20} p50={p50:5.1f}ms p95={p95:5.1f}ms max={mx:5.1f}ms (limit={limit:.0f}ms)")
    if p95 > limit:
        print(f"FAIL: {label} p95={p95:.1f}ms exceeded limit={limit:.0f}ms")
        failed = True

check_sla("nfs ls /", max_nfs, ["ls", nfs_mnt])
deep = os.path.join(nfs_mnt, "immich-rs", "ftp")
if os.path.isdir(deep):
    check_sla("nfs ls deep", max_nfs, ["ls", deep])
check_sla("cli ls /", max_cli, ["zilog-fs", "--config", cfg, "ls", "/"])
check_sla("cli status", max_cli, ["zilog-fs", "--config", cfg, "status"])
check_sla("cli df", max_cli, ["zilog-fs", "--config", cfg, "df"])

if failed:
    sys.exit(1)
PY
