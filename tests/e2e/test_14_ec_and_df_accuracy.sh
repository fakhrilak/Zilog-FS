#!/usr/bin/env bash
set -euo pipefail

# Test 14: Hybrid Erasure Coding (EC k+m) & `zilog-fs df` vs `du` accuracy.
# Verifies:
#   1. S3 single-PUT >= ec_min_size_mb uses EC 2+1 (when enabled & >=3 disks),
#      passes full GET SHA-256 and cross-shard Range GET.
#   2. `zilog-fs put-direct` >= ec_min_size_mb uses EC 2+1 and passes `zilog-fs get` SHA-256.
#   3. Small files (< ec_min_size_mb) stay on fast replication (hybrid EC).
#   4. `zilog-fs df` reported `zilog.blk` size matches `du` allocated bytes (no sparse inflation).

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
S3_URL="${S3_URL:-http://127.0.0.1:9000}"
MASTER="${MASTER:-http://127.0.0.1:9001}"
PREFIX="_zilog_tests/t14_ec_$$"
TMP_DIR="/tmp/zilog_test_t14_$$"
mkdir -p "$TMP_DIR"

cleanup() {
  rm -rf "$TMP_DIR" 2>/dev/null || true
  for f in s3_6m.bin direct_6m.bin small_64k.bin; do
    zilog-fs --config "$CONFIG" rm "${PREFIX}/${f}" >/dev/null 2>&1 || true
  done
}
trap cleanup EXIT

python3 - "$CONFIG" "$S3_URL" "$MASTER" "$PREFIX" "$TMP_DIR" <<'PY'
import hashlib, os, re, subprocess, sys, urllib.request

cfg, s3_url, master, prefix, tmp_dir = sys.argv[1:6]

# Read EC config from zilog-fs.toml
cfg_txt = open(cfg).read()
def get_int(key, default=0):
    m = re.search(rf'^\s*{key}\s*=\s*(\d+)', cfg_txt, re.M)
    return int(m.group(1)) if m else default

ec_k = get_int("ec_data_shards", 0)
ec_m = get_int("ec_parity_shards", 0)
ec_min_mb = get_int("ec_min_size_mb", 4)
ec_active = ec_k > 0 and ec_m > 0

# Count active disks from `zilog-fs df`
df_out = subprocess.check_output(["zilog-fs", "--config", cfg, "df"], text=True)
active_rows = []
for line in df_out.splitlines()[1:]:
    parts = line.split()
    if len(parts) >= 7 and parts[1] == "active":
        # size has value + unit (e.g. "6.7 GiB" or "916.3 MiB" or "0 B")
        active_rows.append(line)

print(f"Config: ec={ec_k}+{ec_m} (min={ec_min_mb} MiB), active_disks={len(active_rows)}")

# 1. Test S3 single-PUT >= ec_min_size_mb
big_size = max(ec_min_mb + 2, 6) * 1024 * 1024
big_data = os.urandom(big_size)
big_sha = hashlib.sha256(big_data).hexdigest()
big_tmp = os.path.join(tmp_dir, "big.bin")
with open(big_tmp, "wb") as f:
    f.write(big_data)

s3_key = f"{prefix}/s3_6m.bin"
req = urllib.request.Request(f"{s3_url}/{s3_key}", data=big_data, method="PUT")
with urllib.request.urlopen(req, timeout=120) as r:
    assert r.status in (200, 201), f"S3 PUT status={r.status}"

st_s3 = subprocess.check_output(["zilog-fs", "--config", cfg, "stat", s3_key], text=True)
if ec_active and len(active_rows) >= ec_k + ec_m:
    expected_tag = f"EC {ec_k}+{ec_m}"
    assert expected_tag in st_s3, f"Expected '{expected_tag}' in S3 stat:\n{st_s3}"
    print(f"  [OK] S3 single-PUT stored as {expected_tag}")
else:
    print("  [INFO] EC disabled or < k+m disks; verified S3 PUT integrity")

with urllib.request.urlopen(f"{s3_url}/{s3_key}", timeout=120) as r:
    got_sha = hashlib.sha256(r.read()).hexdigest()
assert got_sha == big_sha, f"S3 full GET SHA256 mismatch: {got_sha} != {big_sha}"

# Cross-shard Range GET (bytes 2MiB..4MiB)
r_start, r_end = 2 * 1024 * 1024, 4 * 1024 * 1024 - 1
rreq = urllib.request.Request(f"{s3_url}/{s3_key}", headers={"Range": f"bytes={r_start}-{r_end}"})
with urllib.request.urlopen(rreq, timeout=120) as r:
    part = r.read()
assert part == big_data[r_start:r_end + 1], "S3 cross-shard Range GET mismatch"
print("  [OK] S3 full GET + cross-shard Range GET SHA-256 matched")

# 2. Test put-direct >= ec_min_size_mb
direct_key = f"{prefix}/direct_6m.bin"
subprocess.check_call(
    ["zilog-fs", "--config", cfg, "put-direct", master, big_tmp, direct_key],
    stdout=subprocess.DEVNULL,
)
st_dir = subprocess.check_output(["zilog-fs", "--config", cfg, "stat", direct_key], text=True)
if ec_active and len(active_rows) >= ec_k + ec_m:
    expected_tag = f"EC {ec_k}+{ec_m}"
    assert expected_tag in st_dir, f"Expected '{expected_tag}' in put-direct stat:\n{st_dir}"
    print(f"  [OK] put-direct stored as {expected_tag}")

direct_out = os.path.join(tmp_dir, "direct_out.bin")
subprocess.check_call(
    ["zilog-fs", "--config", cfg, "get", direct_key, direct_out],
    stdout=subprocess.DEVNULL,
)
with open(direct_out, "rb") as f:
    got_dir_sha = hashlib.sha256(f.read()).hexdigest()
assert got_dir_sha == big_sha, f"put-direct GET SHA256 mismatch: {got_dir_sha} != {big_sha}"
print("  [OK] put-direct GET SHA-256 matched")

# 3. Test small file (< ec_min_size_mb) stays replicated
small_data = os.urandom(64 * 1024)
small_sha = hashlib.sha256(small_data).hexdigest()
small_key = f"{prefix}/small_64k.bin"
sreq = urllib.request.Request(f"{s3_url}/{small_key}", data=small_data, method="PUT")
with urllib.request.urlopen(sreq, timeout=60) as r:
    assert r.status in (200, 201)
st_sm = subprocess.check_output(["zilog-fs", "--config", cfg, "stat", small_key], text=True)
assert "EC " not in st_sm, f"Small 64 KiB file should stay replicated, got:\n{st_sm}"
with urllib.request.urlopen(f"{s3_url}/{small_key}", timeout=60) as r:
    assert hashlib.sha256(r.read()).hexdigest() == small_sha
print("  [OK] Small 64 KiB file stayed replicated (hybrid EC) and matched SHA-256")

# 4. Verify `zilog-fs df` zilog.blk size matches `du -B1` (no sparse st_size inflation)
UNIT_MULT = {
    "B": 1,
    "KiB": 1024,
    "MiB": 1024 ** 2,
    "GiB": 1024 ** 3,
    "TiB": 1024 ** 4,
}
checked_disks = 0
for line in df_out.splitlines()[1:]:
    m = re.match(
        r'^\s*(\S+)\s+active\s+([\d.]+)\s+(B|KiB|MiB|GiB|TiB)\s+.*?\s+\S+:(/\S+)\s*$',
        line,
    )
    if not m:
        continue
    disk_id, val_s, unit, disk_path = m.groups()
    blk_path = os.path.join(disk_path, "zilog.blk")
    if not os.path.exists(blk_path):
        continue
    df_bytes = float(val_s) * UNIT_MULT[unit]
    du_out = subprocess.check_output(["du", "-B1", blk_path], text=True).split()[0]
    du_bytes = float(du_out)
    diff = abs(df_bytes - du_bytes)
    tol = max(du_bytes * 0.15, 128 * 1024 * 1024)
    assert diff <= tol, (
        f"df vs du mismatch on {disk_id}: df={val_s} {unit} ({df_bytes:.0f} B) "
        f"vs du={du_bytes:.0f} B (diff={diff:.0f} B > tol={tol:.0f} B)"
    )
    checked_disks += 1
    print(f"  [OK] {disk_id}: df={val_s} {unit} matches du={du_bytes / (1024**3):.2f} GiB")

assert checked_disks > 0, "No local active disks checked for df vs du"
print("PASS: hybrid EC (S3 + put-direct + small-file) and df-vs-du accuracy verified")
PY
