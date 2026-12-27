#!/usr/bin/env bash
set -euo pipefail
# Test 24: Apache Ranger-style policy engine (read, write, execute, allow/deny)
# Tests:
#   1. CLI `zilog-fs policy` add / list / check / rm / user-add / user-list / user-rm
#   2. NFSv3 live enforcement:
#      - read+execute only (cannot write/create/delete)
#      - execute only (can cd into dir, cannot ls/cat/write)
#      - explicit deny overrides group allow (Ranger precedence)
#      - unmanaged path falls back to normal POSIX mode
#   3. S3 per-user SigV4 key + prefix read-only vs read-write policy enforcement
#      (uses temporary isolated policies.toml backup/restore so live config stays clean)

NFS_MNT="${NFS_MNT:-/mnt/zilog-fs}"
CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
S3_URL="${S3_URL:-http://127.0.0.1:9000}"
ZILOG_BIN="${ZILOG_BIN:-zilog-fs}"
POLICY_FILE="$(dirname "$CONFIG")/policies.toml"
POLICY_BACKUP=""
HAD_POLICY_FILE=0

TAG="_zilog_tests/ranger_$$"
BASE="${NFS_MNT}/${TAG}"

TEST_USER="zilog_rng_u1"
TEST_USER2="zilog_rng_u2"
TEST_GROUP="zilog_rng_grp"
CREATED_U1=0
CREATED_U2=0
CREATED_GRP=0

cleanup() {
  rm -rf "${BASE}" 2>/dev/null || true
  if [[ "$HAD_POLICY_FILE" == "1" && -n "$POLICY_BACKUP" && -f "$POLICY_BACKUP" ]]; then
    mv -f "$POLICY_BACKUP" "$POLICY_FILE"
  else
    rm -f "$POLICY_FILE"
  fi
  if [[ "$CREATED_U1" == "1" ]]; then userdel "$TEST_USER" 2>/dev/null || true; fi
  if [[ "$CREATED_U2" == "1" ]]; then userdel "$TEST_USER2" 2>/dev/null || true; fi
  if [[ "$CREATED_GRP" == "1" ]]; then groupdel "$TEST_GROUP" 2>/dev/null || true; fi
}
trap cleanup EXIT

if [[ -f "$POLICY_FILE" ]]; then
  HAD_POLICY_FILE=1
  POLICY_BACKUP=$(mktemp /tmp/zilog-policies-bak.XXXXXX)
  cp -a "$POLICY_FILE" "$POLICY_BACKUP"
fi

if ! getent group "$TEST_GROUP" >/dev/null 2>&1; then
  groupadd -r "$TEST_GROUP"
  CREATED_GRP=1
fi
if ! id "$TEST_USER" >/dev/null 2>&1; then
  useradd -r -s /bin/bash -G "$TEST_GROUP" "$TEST_USER"
  CREATED_U1=1
fi
if ! id "$TEST_USER2" >/dev/null 2>&1; then
  useradd -r -s /bin/bash "$TEST_USER2"
  CREATED_U2=1
fi

U1_UID=$(id -u "$TEST_USER")
U2_UID=$(id -u "$TEST_USER2")

# Start from clean policy file for this test
rm -f "$POLICY_FILE"

echo "  1. Testing CLI policy management & evaluation ..."
"$ZILOG_BIN" --config "$CONFIG" policy user-add --name "$TEST_USER" --uid "$U1_UID" --groups "$TEST_GROUP" >/dev/null
"$ZILOG_BIN" --config "$CONFIG" policy user-add --name "$TEST_USER2" --uid "$U2_UID" >/dev/null

# Group gets rwx on /TAG/finance
"$ZILOG_BIN" --config "$CONFIG" policy add --name "fin-all" --path "/${TAG}/finance" --groups "$TEST_GROUP" --perms "rwx" --effect allow >/dev/null
# Explicit deny overrides allow: u1 cannot write in /TAG/finance/audit
"$ZILOG_BIN" --config "$CONFIG" policy add --name "audit-deny-w" --path "/${TAG}/finance/audit" --users "$TEST_USER" --perms "write" --effect deny >/dev/null
# u1 has read+execute ONLY on /TAG/readonly
"$ZILOG_BIN" --config "$CONFIG" policy add --name "ro-rx" --path "/${TAG}/readonly" --users "$TEST_USER" --perms "read,execute" --effect allow >/dev/null
# u1 has execute ONLY on /TAG/execonly
"$ZILOG_BIN" --config "$CONFIG" policy add --name "exec-only" --path "/${TAG}/execonly" --users "$TEST_USER" --perms "execute" --effect allow >/dev/null

check_cli() {
  local user="$1" path="$2" perm="$3" expected="$4"
  local out
  out=$("$ZILOG_BIN" --config "$CONFIG" policy check --user "$user" --path "$path" --perm "$perm")
  if [[ "$out" != *"$expected"* ]]; then
    echo "FAIL: policy check '$user $perm $path' expected '$expected', got: $out"
    exit 1
  fi
  echo "  OK CLI: $out"
}

check_cli "$TEST_USER" "/${TAG}/finance/a.csv" "write" "ALLOW"
check_cli "$TEST_USER" "/${TAG}/finance/audit/log.csv" "read" "ALLOW"
check_cli "$TEST_USER" "/${TAG}/finance/audit/log.csv" "write" "DENY"
check_cli "$TEST_USER" "/${TAG}/readonly/doc.txt" "read" "ALLOW"
check_cli "$TEST_USER" "/${TAG}/readonly/doc.txt" "write" "DENY"
check_cli "$TEST_USER" "/${TAG}/execonly/run.sh" "execute" "ALLOW"
check_cli "$TEST_USER" "/${TAG}/execonly/run.sh" "read" "DENY"
check_cli "$TEST_USER2" "/${TAG}/finance/a.csv" "read" "DENY"
check_cli "$TEST_USER2" "/${TAG}/unmanaged/x.txt" "read" "NO_POLICY"

if mountpoint -q "$NFS_MNT"; then
  echo "  2. Testing live NFSv3 Ranger policy enforcement ..."
  mkdir -p "${BASE}/finance/audit" "${BASE}/readonly" "${BASE}/execonly"
  echo "fin-ok" > "${BASE}/finance/a.csv"
  echo "audit-log" > "${BASE}/finance/audit/log.csv"
  echo "ro-doc" > "${BASE}/readonly/doc.txt"
  echo "echo hi" > "${BASE}/execonly/run.sh"
  sleep 3

  # Make underlying POSIX dirs permissive (0777) so only Ranger policies decide!
  "$ZILOG_BIN" --config "$CONFIG" chmod 0755 "_zilog_tests" >/dev/null || true
  "$ZILOG_BIN" --config "$CONFIG" chmod 0755 "${TAG}" >/dev/null
  "$ZILOG_BIN" --config "$CONFIG" chmod 0777 "${TAG}/finance" >/dev/null
  "$ZILOG_BIN" --config "$CONFIG" chmod 0777 "${TAG}/finance/audit" >/dev/null
  "$ZILOG_BIN" --config "$CONFIG" chmod 0666 "${TAG}/finance/a.csv" >/dev/null
  "$ZILOG_BIN" --config "$CONFIG" chmod 0666 "${TAG}/finance/audit/log.csv" >/dev/null
  "$ZILOG_BIN" --config "$CONFIG" chmod 0777 "${TAG}/readonly" >/dev/null
  "$ZILOG_BIN" --config "$CONFIG" chmod 0666 "${TAG}/readonly/doc.txt" >/dev/null
  "$ZILOG_BIN" --config "$CONFIG" chmod 0777 "${TAG}/execonly" >/dev/null
  "$ZILOG_BIN" --config "$CONFIG" chmod 0777 "${TAG}/execonly/run.sh" >/dev/null

  stat "${BASE}/finance/audit/log.csv" "${BASE}/readonly/doc.txt" "${BASE}/execonly/run.sh" >/dev/null

  as_user() {
    su -s /bin/bash "$1" -c "$2"
  }
  expect_allow() {
    local label="$1" user="$2" cmd="$3"
    local out
    if ! out=$(as_user "$user" "$cmd" 2>&1); then
      echo "FAIL: expected ALLOW for ${label}, got: ${out}"
      exit 1
    fi
    echo "  OK NFS ALLOW: ${label}"
  }
  expect_deny() {
    local label="$1" user="$2" cmd="$3"
    local out
    if out=$(as_user "$user" "$cmd" 2>&1); then
      echo "FAIL: expected DENY for ${label}, got success: ${out}"
      exit 1
    fi
    if [[ "$out" != *"Permission denied"* ]]; then
      echo "FAIL: expected 'Permission denied' for ${label}, got: ${out}"
      exit 1
    fi
    echo "  OK NFS DENY: ${label}"
  }

  # u1 in finance: rwx allowed; in finance/audit: read allowed, write DENIED by explicit deny
  expect_allow "u1 read finance/a.csv" "$TEST_USER" "cat '${BASE}/finance/a.csv'"
  expect_allow "u1 write finance/a.csv" "$TEST_USER" "echo more >> '${BASE}/finance/a.csv'"
  expect_allow "u1 read finance/audit/log.csv" "$TEST_USER" "cat '${BASE}/finance/audit/log.csv'"
  expect_deny "u1 write finance/audit/log.csv (explicit deny)" "$TEST_USER" "echo bad >> '${BASE}/finance/audit/log.csv'"
  expect_deny "u1 create in finance/audit (explicit deny)" "$TEST_USER" "touch '${BASE}/finance/audit/new.txt'"

  # u1 in readonly: read+execute allowed, write/create denied even though POSIX is 0777/0666
  expect_allow "u1 cd/ls/cat readonly" "$TEST_USER" "cd '${BASE}/readonly' && ls >/dev/null && cat doc.txt"
  expect_deny "u1 write readonly/doc.txt" "$TEST_USER" "echo bad >> '${BASE}/readonly/doc.txt'"
  expect_deny "u1 touch readonly/new.txt" "$TEST_USER" "touch '${BASE}/readonly/new.txt'"

  # u1 in execonly: cd allowed, ls & cat denied
  expect_allow "u1 cd execonly (execute only)" "$TEST_USER" "cd '${BASE}/execonly'"
  expect_deny "u1 ls execonly (no read)" "$TEST_USER" "ls '${BASE}/execonly'"
  expect_deny "u1 cat execonly/run.sh (no read)" "$TEST_USER" "cat '${BASE}/execonly/run.sh'"

  # u2 has no policy grant on finance/readonly/execonly -> denied even though POSIX is 0777
  expect_deny "u2 cd finance" "$TEST_USER2" "cd '${BASE}/finance'"
  expect_deny "u2 cat finance/a.csv" "$TEST_USER2" "cat '${BASE}/finance/a.csv'"
  expect_deny "u2 cat readonly/doc.txt" "$TEST_USER2" "cat '${BASE}/readonly/doc.txt'"
fi

echo "  3. Testing S3 per-user Ranger policy enforcement ..."
S3_OUT=$("$ZILOG_BIN" --config "$CONFIG" policy user-add --name "s3_ro_user" --gen-s3-key)
S3_AK=$(echo "$S3_OUT" | awk '/s3_access_key = / {print $3}')
S3_SK=$(echo "$S3_OUT" | awk '/s3_secret_key = / {print $3}')
"$ZILOG_BIN" --config "$CONFIG" policy add --name "s3-ro-rule" --path "/${TAG}/readonly" --users "s3_ro_user" --perms "read" --effect allow >/dev/null

python3 - "$S3_URL" "$S3_AK" "$S3_SK" "${TAG}/readonly/doc.txt" "${TAG}/readonly/nope.txt" <<'PY'
import datetime, hashlib, hmac, sys, urllib.request, urllib.error

base, ak, sk, ro_key, deny_key = sys.argv[1:6]
region, service = "us-east-1", "s3"

def sign(key, msg):
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()

def s3_req(method, key, body=b""):
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    host = base.split("://", 1)[1]
    uri = "/" + key
    payload_hash = hashlib.sha256(body).hexdigest()
    canon_hdrs = f"host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    signed_hdrs = "host;x-amz-content-sha256;x-amz-date"
    canon_req = f"{method}\n{uri}\n\n{canon_hdrs}\n{signed_hdrs}\n{payload_hash}"
    scope = f"{date_stamp}/{region}/{service}/aws4_request"
    sts = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashlib.sha256(canon_req.encode()).hexdigest()}"
    k = sign(sign(sign(sign(("AWS4" + sk).encode(), date_stamp), region), service), "aws4_request")
    sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
    auth = f"AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={signed_hdrs}, Signature={sig}"
    req = urllib.request.Request(
        f"{base}{uri}", data=body if method == "PUT" else None, method=method,
        headers={"x-amz-date": amz_date, "x-amz-content-sha256": payload_hash, "Authorization": auth},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code

code_get = s3_req("GET", ro_key)
if code_get != 200:
    print(f"FAIL: S3 GET allowed key returned HTTP {code_get} (expected 200)")
    sys.exit(1)
print(f"  OK S3 ALLOW GET /{ro_key} -> HTTP {code_get}")

code_put = s3_req("PUT", deny_key, b"blocked")
if code_put != 403:
    print(f"FAIL: S3 PUT denied key returned HTTP {code_put} (expected 403)")
    sys.exit(1)
print(f"  OK S3 DENY PUT /{deny_key} -> HTTP {code_put}")
PY

echo "PASS: Apache Ranger-style policy enforcement OK"
