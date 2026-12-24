#!/usr/bin/env bash
set -euo pipefail
# Test 12: Auth & cluster token enforcement on Master control API (9001) and Worker API (7001).

CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
MASTER="${MASTER:-http://127.0.0.1:9001}"
WORKER="${WORKER:-http://127.0.0.1:7001}"

TOKEN=$(awk -F'"' '/^cluster_token[[:space:]]*=/ {print $2; exit}' "$CONFIG")
if [[ -z "$TOKEN" ]]; then
  echo "SKIP: cluster_token is empty in $CONFIG"
  exit 0
fi

check_rejected() {
  local label="$1" method="$2" url="$3" hdr="${4:-}"
  local code
  if [[ -n "$hdr" ]]; then
    code=$(curl -sS -o /dev/null -w "%{http_code}" -X "$method" -H "$hdr" "$url")
  else
    code=$(curl -sS -o /dev/null -w "%{http_code}" -X "$method" "$url")
  fi
  if [[ "$code" != "401" && "$code" != "403" ]]; then
    echo "FAIL: $label returned HTTP $code (expected 401/403)"
    exit 1
  fi
  echo "  OK $label -> HTTP $code"
}

check_rejected "master /cluster/meta no token" GET "${MASTER}/cluster/meta"
check_rejected "master /cluster/meta bad token" GET "${MASTER}/cluster/meta" "X-Zilog-Token: invalid-token-xyz"
check_rejected "worker /evict-self no token" POST "${WORKER}/evict-self"
check_rejected "worker /evict-self bad token" POST "${WORKER}/evict-self" "X-Zilog-Token: invalid-token-xyz"
WORKER_DISK=$(awk -F'"' '/^id[[:space:]]*=/ {print $2; exit}' /etc/zilog-fs/worker.toml 2>/dev/null || echo "")
if [[ -n "$WORKER_DISK" ]]; then
  check_rejected "worker /disks/${WORKER_DISK}/meta no token" GET "${WORKER}/disks/${WORKER_DISK}/meta"
  check_rejected "worker /disks/${WORKER_DISK}/meta bad token" GET "${WORKER}/disks/${WORKER_DISK}/meta" "X-Zilog-Token: invalid-token-xyz"
  check_rejected "worker /disks/${WORKER_DISK}/blocks/read no token" GET "${WORKER}/disks/${WORKER_DISK}/blocks/read?ids=0&size=1&block_size=4096"
fi

# Valid token must succeed on master control endpoint
OK_CODE=$(curl -sS -o /dev/null -w "%{http_code}" -H "X-Zilog-Token: ${TOKEN}" "${MASTER}/cluster/status")
if [[ "$OK_CODE" != "200" ]]; then
  echo "FAIL: master /cluster/status with valid token returned HTTP ${OK_CODE}"
  exit 1
fi
echo "  OK master /cluster/status valid token -> HTTP ${OK_CODE}"
echo "PASS: auth token enforcement OK"
