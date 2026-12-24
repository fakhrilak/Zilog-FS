#!/usr/bin/env bash
set -euo pipefail

# Test 22: Aborted / killed mid-upload leaves no partial file entry or missing blocks.

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
S3_URL="${S3_URL:-http://127.0.0.1:9000}"
PREFIX="_zilog_tests/t22_abort_$$"

BASE_MISSING=$(zilog-fs --config "$CONFIG" status | awk -F'missing/0-replica: ' '/Files:/ {split($2,a,")"); print a[1]}')

# Send a truncated S3 PUT (close socket after sending partial body)
python3 - "$S3_URL" "$PREFIX" <<'PY'
import socket, sys, urllib.parse

s3_url, prefix = sys.argv[1:3]
u = urllib.parse.urlparse(s3_url)
host, port = u.hostname, u.port or 80
path = f"/{prefix}/aborted_put.bin"

sock = socket.create_connection((host, port), timeout=10)
req = (
    f"PUT {path} HTTP/1.1\r\n"
    f"Host: {host}:{port}\r\n"
    f"Content-Length: {20 * 1024 * 1024}\r\n"
    f"Connection: close\r\n\r\n"
).encode()
sock.sendall(req + (b"A" * 65536))
sock.close()
PY

sleep 0.5

# Object must NOT exist in metadata
if zilog-fs --config "$CONFIG" stat "${PREFIX}/aborted_put.bin" >/dev/null 2>&1; then
  echo "FAIL: aborted mid-upload object should not be committed"
  zilog-fs --config "$CONFIG" rm "${PREFIX}/aborted_put.bin" >/dev/null 2>&1 || true
  exit 1
fi
echo "  [OK] Truncated mid-upload S3 PUT was not committed"

AFTER_MISSING=$(zilog-fs --config "$CONFIG" status | awk -F'missing/0-replica: ' '/Files:/ {split($2,a,")"); print a[1]}')
if (( AFTER_MISSING > BASE_MISSING )); then
  echo "FAIL: missing/0-replica increased after mid-upload abort (${BASE_MISSING} -> ${AFTER_MISSING})"
  exit 1
fi
echo "  [OK] Cluster healthy (missing/0-replica: ${BASE_MISSING} -> ${AFTER_MISSING})"
echo "PASS: mid-upload abort left no partial entries or missing blocks"
