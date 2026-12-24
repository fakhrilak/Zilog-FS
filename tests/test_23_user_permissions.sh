#!/usr/bin/env bash
set -euo pipefail
# Test 23: NFSv3 POSIX user/group permission enforcement.
# Verifies that users without matching uid/gid/mode cannot enter (cd/ls), read,
# write, create, or delete restricted paths on the NFS mount.

NFS_MNT="${NFS_MNT:-/mnt/zilog-fs}"
CONFIG="${CONFIG:-/etc/zilog-fs/zilog-fs.toml}"
ZILOG_BIN="${ZILOG_BIN:-zilog-fs}"
TAG="_zilog_tests/perm_$$"
BASE="${NFS_MNT}/${TAG}"

TEST_USER="zilog_perm_u1"
TEST_USER2="zilog_perm_u2"
TEST_GROUP="zilog_perm_grp"

CREATED_U1=0
CREATED_U2=0
CREATED_GRP=0

cleanup() {
  rm -rf "${BASE}" 2>/dev/null || true
  if [[ "$CREATED_U1" == "1" ]]; then userdel "$TEST_USER" 2>/dev/null || true; fi
  if [[ "$CREATED_U2" == "1" ]]; then userdel "$TEST_USER2" 2>/dev/null || true; fi
  if [[ "$CREATED_GRP" == "1" ]]; then groupdel "$TEST_GROUP" 2>/dev/null || true; fi
}
trap cleanup EXIT

if ! mountpoint -q "$NFS_MNT"; then
  echo "SKIP: NFS mount not active at $NFS_MNT"
  exit 0
fi

# Create temporary group and users (u1 is in TEST_GROUP, u2 is not).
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
U1_GID=$(id -g "$TEST_USER")
U2_UID=$(id -u "$TEST_USER2")
U2_GID=$(id -g "$TEST_USER2")
GRP_GID=$(getent group "$TEST_GROUP" | cut -d: -f3)

echo "  Setting up fixtures under ${BASE} (u1=${U1_UID}:${U1_GID}, u2=${U2_UID}:${U2_GID}, grp=${GRP_GID}) ..."
mkdir -p "${BASE}/owner_only" "${BASE}/group_dir" "${BASE}/public_dir" "${BASE}/u1_dir"
echo "top-secret" > "${BASE}/owner_only/secret.txt"
echo "group-data" > "${BASE}/group_dir/team.txt"
echo "public-data" > "${BASE}/public_dir/info.txt"
echo "u1-private" > "${BASE}/u1_dir/note.txt"
echo "ro-data" > "${BASE}/public_dir/ro.txt"
echo "no-read" > "${BASE}/public_dir/private.txt"
# Wait for NFS 2s write-idle debounce to flush staged files into cluster metadata.
sleep 3

# Apply strict permissions via zilog-fs CLI (ensures metadata is updated immediately before NFS access).
"$ZILOG_BIN" --config "$CONFIG" chmod 0755 "${TAG}" >/dev/null
"$ZILOG_BIN" --config "$CONFIG" chmod 0700 "${TAG}/owner_only" >/dev/null
"$ZILOG_BIN" --config "$CONFIG" chown 0:0 "${TAG}/owner_only" >/dev/null
"$ZILOG_BIN" --config "$CONFIG" chmod 0600 "${TAG}/owner_only/secret.txt" >/dev/null

"$ZILOG_BIN" --config "$CONFIG" chmod 0750 "${TAG}/group_dir" >/dev/null
"$ZILOG_BIN" --config "$CONFIG" chown "0:${GRP_GID}" "${TAG}/group_dir" >/dev/null
"$ZILOG_BIN" --config "$CONFIG" chmod 0640 "${TAG}/group_dir/team.txt" >/dev/null
"$ZILOG_BIN" --config "$CONFIG" chown "0:${GRP_GID}" "${TAG}/group_dir/team.txt" >/dev/null

"$ZILOG_BIN" --config "$CONFIG" chmod 0755 "${TAG}/public_dir" >/dev/null
"$ZILOG_BIN" --config "$CONFIG" chown 0:0 "${TAG}/public_dir" >/dev/null
"$ZILOG_BIN" --config "$CONFIG" chmod 0644 "${TAG}/public_dir/info.txt" >/dev/null
"$ZILOG_BIN" --config "$CONFIG" chmod 0644 "${TAG}/public_dir/ro.txt" >/dev/null
"$ZILOG_BIN" --config "$CONFIG" chmod 0600 "${TAG}/public_dir/private.txt" >/dev/null

"$ZILOG_BIN" --config "$CONFIG" chmod 0700 "${TAG}/u1_dir" >/dev/null
"$ZILOG_BIN" --config "$CONFIG" chown "${U1_UID}:${U1_GID}" "${TAG}/u1_dir" >/dev/null
"$ZILOG_BIN" --config "$CONFIG" chmod 0600 "${TAG}/u1_dir/note.txt" >/dev/null
"$ZILOG_BIN" --config "$CONFIG" chown "${U1_UID}:${U1_GID}" "${TAG}/u1_dir/note.txt" >/dev/null

# Also ensure parent _zilog_tests is traversable.
"$ZILOG_BIN" --config "$CONFIG" chmod 0755 "_zilog_tests" >/dev/null || true

# Flush NFS metadata cache by listing root of test dir once as root.
stat "${BASE}/owner_only" "${BASE}/group_dir" "${BASE}/public_dir" "${BASE}/u1_dir" >/dev/null

as_user() {
  local user="$1" cmd="$2"
  su -s /bin/bash "$user" -c "$cmd"
}

expect_deny() {
  local label="$1" user="$2" cmd="$3"
  local out
  if out=$(as_user "$user" "$cmd" 2>&1); then
    echo "FAIL: expected Permission denied for ${label} (user=${user}), got success: ${out}"
    exit 1
  fi
  if [[ "$out" != *"Permission denied"* ]]; then
    echo "FAIL: expected 'Permission denied' for ${label} (user=${user}), got: ${out}"
    exit 1
  fi
  echo "  OK DENY: ${label}"
}

expect_allow() {
  local label="$1" user="$2" cmd="$3"
  local out
  if ! out=$(as_user "$user" "$cmd" 2>&1); then
    echo "FAIL: expected ALLOW for ${label} (user=${user}), got error: ${out}"
    exit 1
  fi
  echo "  OK ALLOW: ${label}"
}

# 1. Root-only directory (0700 root:root): non-root cannot enter, list, or read.
expect_deny "u1 cd owner_only" "$TEST_USER" "cd '${BASE}/owner_only'"
expect_deny "u1 ls owner_only" "$TEST_USER" "ls '${BASE}/owner_only'"
expect_deny "u1 cat owner_only/secret.txt" "$TEST_USER" "cat '${BASE}/owner_only/secret.txt'"

# 2. Public directory (0755 root:root): non-root can enter/list/read 0644, cannot read 0600, cannot write/create/delete.
expect_allow "u1 cd & ls public_dir" "$TEST_USER" "cd '${BASE}/public_dir' && ls >/dev/null"
expect_allow "u1 cat public_dir/info.txt" "$TEST_USER" "cat '${BASE}/public_dir/info.txt'"
expect_deny "u1 cat public_dir/private.txt (0600)" "$TEST_USER" "cat '${BASE}/public_dir/private.txt'"
expect_deny "u1 write public_dir/ro.txt (0644 root:root)" "$TEST_USER" "echo bad >> '${BASE}/public_dir/ro.txt'"
expect_deny "u1 touch public_dir/new.txt" "$TEST_USER" "touch '${BASE}/public_dir/new.txt'"
expect_deny "u1 rm public_dir/info.txt" "$TEST_USER" "rm -f '${BASE}/public_dir/info.txt'"

# 3. Group directory (0750 root:zilog_perm_grp): member u1 allowed, non-member u2 denied.
expect_allow "u1 (group member) cd group_dir" "$TEST_USER" "cd '${BASE}/group_dir' && ls >/dev/null"
expect_allow "u1 (group member) cat group_dir/team.txt" "$TEST_USER" "cat '${BASE}/group_dir/team.txt'"
expect_deny "u1 (group member) create in 0750 group_dir" "$TEST_USER" "touch '${BASE}/group_dir/nope.txt'"
expect_deny "u2 (non-member) cd group_dir" "$TEST_USER2" "cd '${BASE}/group_dir'"
expect_deny "u2 (non-member) ls group_dir" "$TEST_USER2" "ls '${BASE}/group_dir'"
expect_deny "u2 (non-member) cat group_dir/team.txt" "$TEST_USER2" "cat '${BASE}/group_dir/team.txt'"

# 4. User-owned directory (0700 u1:u1): u1 can enter/read/write/create/delete, u2 denied.
expect_allow "u1 cd & cat u1_dir/note.txt" "$TEST_USER" "cd '${BASE}/u1_dir' && cat note.txt"
expect_allow "u1 create & rm in u1_dir" "$TEST_USER" "echo ok > '${BASE}/u1_dir/created.txt' && cat '${BASE}/u1_dir/created.txt' && rm '${BASE}/u1_dir/created.txt'"
expect_deny "u2 cd u1_dir" "$TEST_USER2" "cd '${BASE}/u1_dir'"
expect_deny "u2 ls u1_dir" "$TEST_USER2" "ls '${BASE}/u1_dir'"
expect_deny "u2 cat u1_dir/note.txt" "$TEST_USER2" "cat '${BASE}/u1_dir/note.txt'"

# 5. Root still has full access to everything.
cat "${BASE}/owner_only/secret.txt" >/dev/null
cat "${BASE}/u1_dir/note.txt" >/dev/null
echo "  OK ALLOW: root full access"

echo "PASS: NFSv3 POSIX user/group permission enforcement OK"
