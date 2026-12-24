#!/usr/bin/env bash
set -euo pipefail

# Test 18: S3 Multipart Upload (Create -> UploadPart -> Complete & Abort) with EC 2+1.
# Verifies multipart assembly, full GET + cross-shard Range GET SHA-256, and Abort cleanup.

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
S3_URL="${S3_URL:-http://127.0.0.1:9000}"
PREFIX="_zilog_tests/t18_mp_$$"

cleanup() {
  zilog-fs --config "$CONFIG" rm "${PREFIX}/mp_10m.bin" >/dev/null 2>&1 || true
}
trap cleanup EXIT

python3 - "$CONFIG" "$S3_URL" "$PREFIX" <<'PY'
import hashlib, os, re, subprocess, sys, urllib.request
import xml.etree.ElementTree as ET

cfg, s3_url, prefix = sys.argv[1:4]
key = f"{prefix}/mp_10m.bin"

def req(method, path, data=None, headers=None):
    r = urllib.request.Request(f"{s3_url}/{path}", data=data, method=method, headers=headers or {})
    with urllib.request.urlopen(r, timeout=120) as resp:
        return resp.status, dict(resp.headers), resp.read()

# 1. Complete Multipart Upload: 2 x 5 MiB parts = 10 MiB
st, _, body = req("POST", f"{key}?uploads")
assert st == 200, f"InitiateMultipart status={st}"
root = ET.fromstring(body)
upload_id = root.find(".//{*}UploadId").text
assert upload_id, "missing UploadId"

part1 = os.urandom(5 * 1024 * 1024)
part2 = os.urandom(5 * 1024 * 1024)
full = part1 + part2
expected_sha = hashlib.sha256(full).hexdigest()

etags = []
for idx, data in enumerate([part1, part2], start=1):
    st, hdrs, _ = req("PUT", f"{key}?partNumber={idx}&uploadId={upload_id}", data=data)
    assert st == 200, f"UploadPart {idx} status={st}"
    etag = hdrs.get("ETag") or hdrs.get("etag") or ""
    assert etag, f"missing ETag for part {idx}"
    etags.append((idx, etag))

parts_xml = "".join(f"<Part><PartNumber>{i}</PartNumber><ETag>{e}</ETag></Part>" for i, e in etags)
complete_xml = f"<CompleteMultipartUpload>{parts_xml}</CompleteMultipartUpload>".encode()
st, _, _ = req("POST", f"{key}?uploadId={upload_id}", data=complete_xml,
               headers={"Content-Type": "application/xml"})
assert st == 200, f"CompleteMultipartUpload status={st}"

st_out = subprocess.check_output(["zilog-fs", "--config", cfg, "stat", key], text=True)
cfg_txt = open(cfg).read()
m_k = re.search(r"^\s*ec_data_shards\s*=\s*(\d+)", cfg_txt, re.M)
m_m = re.search(r"^\s*ec_parity_shards\s*=\s*(\d+)", cfg_txt, re.M)
if m_k and m_m and int(m_k.group(1)) > 0 and int(m_m.group(1)) > 0:
    tag = f"EC {m_k.group(1)}+{m_m.group(1)}"
    assert tag in st_out, f"Expected {tag} on completed multipart object:\n{st_out}"
    print(f"  [OK] Multipart 10 MiB stored as {tag}")

# Verify full GET + cross-part/cross-shard Range GET
st, _, got = req("GET", key)
assert st == 200 and hashlib.sha256(got).hexdigest() == expected_sha, "full GET SHA-256 mismatch"
r_start, r_end = 4 * 1024 * 1024, 6 * 1024 * 1024 - 1
st, _, part = req("GET", key, headers={"Range": f"bytes={r_start}-{r_end}"})
assert st in (200, 206) and part == full[r_start:r_end + 1], "Range GET mismatch"
print("  [OK] Multipart full GET + cross-part Range GET SHA-256 matched")

# 2. Abort Multipart Upload must leave no object behind
akey = f"{prefix}/mp_abort.bin"
st, _, abody = req("POST", f"{akey}?uploads")
assert st == 200
auid = ET.fromstring(abody).find(".//{*}UploadId").text
req("PUT", f"{akey}?partNumber=1&uploadId={auid}", data=b"x" * 1024)
st, _, _ = req("DELETE", f"{akey}?uploadId={auid}")
assert st in (200, 204), f"AbortMultipartUpload status={st}"
try:
    req("HEAD", akey)
    raise AssertionError("aborted multipart object should not exist")
except urllib.error.HTTPError as e:
    assert e.code == 404, f"expected 404 after abort, got {e.code}"
print("  [OK] AbortMultipartUpload cleaned up cleanly (404 on HEAD)")

print("PASS: S3 multipart upload (EC + Range + Abort) verified")
PY
