#!/usr/bin/env bash
# Entrypoint untuk container zilog-fs. Role: master | worker
# Env:
#   ZILOG_TOKEN        cluster token (dari Secret)           [wajib]
#   ZILOG_REPLICATION  replication factor master (default 2)
#   ZILOG_MIN_REPL     min replication master (default 1)
#   ZILOG_MASTER_URL   control URL master untuk worker       (worker)
#   POD_NAME / POD_NAMESPACE / WORKER_SERVICE                (worker, downward API)
#   WORKER_DISKS       jumlah disk per worker (default 1), mount /data/0N
set -euo pipefail
ROLE="${1:-master}"
STATE=/var/lib/zilog-fs
CFG="$STATE/zilog-fs.toml"
: "${ZILOG_TOKEN:?ZILOG_TOKEN wajib diisi}"

wait_tcp() { # host port
  until (exec 3<>"/dev/tcp/$1/$2") 2>/dev/null; do echo "menunggu $1:$2 ..."; sleep 2; done
}

case "$ROLE" in
master)
  mkdir -p "$STATE" /var/zilog-fs/tmp /var/log/zilog-fs
  if [ ! -f "$CFG" ]; then
    zilog-fs --config "$CFG" init -r "${ZILOG_REPLICATION:-2}" -m "${ZILOG_MIN_REPL:-1}"
  fi
  # pastikan token sesuai Secret
  if grep -q '^cluster_token' "$CFG"; then
    sed -i "s|^cluster_token.*|cluster_token = \"${ZILOG_TOKEN}\"|" "$CFG"
  else
    sed -i "1i cluster_token = \"${ZILOG_TOKEN}\"" "$CFG"
  fi
  exec zilog-fs --config "$CFG" master \
    --s3-listen 0.0.0.0:9000 --control-listen 0.0.0.0:9001 --nfs-listen 0.0.0.0:2049
  ;;
worker)
  : "${ZILOG_MASTER_URL:?ZILOG_MASTER_URL wajib untuk worker}"
  : "${POD_NAME:?}" "${POD_NAMESPACE:?}" "${WORKER_SERVICE:?}"
  ORD="${POD_NAME##*-}"
  ADV="http://${POD_NAME}.${WORKER_SERVICE}.${POD_NAMESPACE}.svc:7001"
  hostport="${ZILOG_MASTER_URL#http://}"
  wait_tcp "${hostport%%:*}" "${hostport##*:}"
  DISKS=()
  for i in $(seq 1 "${WORKER_DISKS:-1}"); do
    d=$(printf '/data/%02d' "$i"); mkdir -p "$d/zilog_fs"
    DISKS+=(--disk "w${ORD}-d${i}=$d/zilog_fs")
  done
  exec zilog-fs --config "$STATE/worker-unused.toml" worker \
    --listen 0.0.0.0:7001 --advertise "$ADV" \
    --master "$ZILOG_MASTER_URL" --token "$ZILOG_TOKEN" "${DISKS[@]}"
  ;;
*) exec "$@" ;;
esac
