#!/usr/bin/env bash
set -euo pipefail

# test_25_ec_range_latency.sh
# Verifies fast block-level Range reads on EC 2+1 (>4 MiB) objects:
#   - Uploads a 6 MiB file via zilog-fs put-direct
#   - Reads small byte ranges across BOTH data shard 0 and data shard 1
#   - Verifies byte-for-byte correctness and low probe latency (<500ms)
#   - Cleans up the test file afterwards

TEST_DIR="/_zilog_tests/ec_range_$$"
LOCAL_FILE="$(mktemp)"
VPATH="${TEST_DIR}/sample_6m.bin"

cleanup() {
  rm -f "$LOCAL_FILE"
  zilog-fs rm "$VPATH" >/dev/null 2>&1 || true
  zilog-fs rmdir "$TEST_DIR" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Generate deterministic 6 MiB payload (>4 MiB EC threshold)
python3 - <<PYEOF
import hashlib
size = 6 * 1024 * 1024
buf = bytearray()
i = 0
while len(buf) < size:
    buf.extend(hashlib.sha256(f"blk-{i}".encode()).digest())
    i += 1
open("$LOCAL_FILE", "wb").write(buf[:size])
PYEOF

zilog-fs mkdir "$TEST_DIR" >/dev/null 2>&1 || true
zilog-fs put-direct "${MASTER_URL:-http://127.0.0.1:9001}" "$LOCAL_FILE" "$VPATH" >/dev/null

# Verify small Range reads across shard 0, middle boundary, and shard 1 over NFS
MNT="${NFS_MNT:-/mnt/zilog-fs}"
NFS_FILE="${MNT}${VPATH}"
if [[ -f "$NFS_FILE" ]]; then
  python3 - <<PYEOF
import time
src = open("$LOCAL_FILE", "rb").read()
offsets = [0, 1024 * 1024, 3 * 1024 * 1024 - 16, 4 * 1024 * 1024 + 123, 6 * 1024 * 1024 - 64]
with open("$NFS_FILE", "rb", buffering=0) as f:
    for off in offsets:
        t0 = time.monotonic()
        f.seek(off)
        got = f.read(32)
        dt_ms = (time.monotonic() - t0) * 1000
        exp = src[off:off+32]
        assert got == exp, f"mismatch at offset {off}"
        print(f"  NFS range offset={off} len=32 -> OK ({dt_ms:.1f}ms)")
        assert dt_ms < 500, f"range read too slow at {off}: {dt_ms:.1f}ms"
PYEOF
else
  echo "  SKIP NFS check ($NFS_FILE not visible)"
fi

# Verify S3 Range read if an active S3 user exists in policies.toml
if curl -s -o /dev/null --max-time 2 http://127.0.0.1:9000/; then
  python3 - <<PYEOF
import hashlib, hmac, datetime, urllib.request, urllib.error, time, tomllib

ak = sk = None
try:
    d = tomllib.load(open("/etc/zilog-fs/policies.toml", "rb"))
    for u in d.get("users", []):
        if u.get("s3_access_key") and u.get("s3_secret_key"):
            ak, sk = u["s3_access_key"], u["s3_secret_key"]
            break
except Exception:
    pass
if not ak:
    print("  SKIP S3 check (no S3 credentials found)")
    raise SystemExit(0)

src = open("$LOCAL_FILE", "rb").read()
vkey = "$VPATH".lstrip("/")
host, region = "127.0.0.1:9000", "us-east-1"

for off in (0, 3 * 1024 * 1024 - 16, 5 * 1024 * 1024):
    end = off + 31
    rng = f"bytes={off}-{end}"
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    ds = now.strftime("%Y%m%d")
    uri = "/" + vkey
    ph = hashlib.sha256(b"").hexdigest()
    hdrs = {"host": host, "range": rng, "x-amz-content-sha256": ph, "x-amz-date": amz_date}
    ch = "".join(f"{k}:{hdrs[k]}\n" for k in sorted(hdrs))
    sh = ";".join(sorted(hdrs))
    creq = f"GET\n{uri}\n\n{ch}\n{sh}\n{ph}"
    scope = f"{ds}/{region}/s3/aws4_request"
    sts = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashlib.sha256(creq.encode()).hexdigest()}"
    def hm(k, m): return hmac.new(k, m.encode(), hashlib.sha256).digest()
    k = hm(hm(hm(hm(("AWS4"+sk).encode(), ds), region), "s3"), "aws4_request")
    sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
    auth = f"AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={sh}, Signature={sig}"
    req = urllib.request.Request(f"http://{host}{uri}", headers={
        "Host": host, "Range": rng, "x-amz-date": amz_date,
        "x-amz-content-sha256": ph, "Authorization": auth
    })
    t0 = time.monotonic()
    with urllib.request.urlopen(req, timeout=5) as r:
        got = r.read()
        dt_ms = (time.monotonic() - t0) * 1000
        assert r.status == 206, f"expected 206 got {r.status}"
        assert got == src[off:end+1], f"S3 range mismatch at {off}"
        print(f"  S3  range {rng} -> 206 OK ({dt_ms:.1f}ms)")
        assert dt_ms < 500, f"S3 range read too slow at {off}: {dt_ms:.1f}ms"
PYEOF
fi
echo "PASS: EC 2+1 fast Range read integrity & latency"
