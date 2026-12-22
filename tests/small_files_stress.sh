#!/usr/bin/env bash
# Stress test: write many small files on the NFS mount (cargo-target-like workload)
# while measuring `ls` latency concurrently, then verify content.
# Usage: tests/small_files_stress.sh [MOUNT_DIR] [N_FILES] [PARALLEL]
# bash tests/small_files_stress.sh /mnt/zilog-fs/immich-rs/ftp/admin/stress-small 500 8
set -u
MNT="${1:-/mnt/zilog-fs/immich-rs/ftp/admin/stress-small}"
N="${2:-5000}"
J="${3:-8}"
mkdir -p "$MNT" || { echo "cannot mkdir $MNT"; exit 2; }
D="$MNT/run-$$"; mkdir -p "$D"
echo "dir=$D files=$N parallel=$J"

# background ls latency probe (ms), every 0.5s
LAT=$(mktemp); (
  while [ -e "$D/.running" ]; do
    s=$(date +%s%N); ls -l "$D" >/dev/null 2>&1; e=$(date +%s%N)
    echo $(( (e-s)/1000000 )) >> "$LAT"; sleep 0.5
  done ) & touch "$D/.running"; sleep 0.1; PROBE=$!

writer() { # $1=worker id
  local w=$1 i
  mkdir -p "$D/w$w/.fingerprint"
  for ((i=w; i<N; i+=J)); do
    f="$D/w$w/f$i.txt"
    printf 'file-%s-payload-%s\n' "$i" "$(printf '%*s' $((i%200)) '' | tr ' ' x)" > "$f.tmp" \
      && mv "$f.tmp" "$f" || echo "WRITE FAIL $f" >&2
    [ $((i%50)) -eq 0 ] && : > "$D/w$w/.fingerprint/.cargo-lock-$i"
  done
}
START=$(date +%s.%N)
for ((w=0; w<J; w++)); do writer $w & done
wait $(jobs -p | grep -v "^$PROBE$") 2>/dev/null
END=$(date +%s.%N)
rm -f "$D/.running"; wait $PROBE 2>/dev/null

sleep 4   # let 2s debounce flush settle
ok=0; bad=0
for ((i=0; i<N; i++)); do
  w=$((i%J)); f="$D/w$w/f$i.txt"
  exp="file-$i-payload-$(printf '%*s' $((i%200)) '' | tr ' ' x)"
  if [ "$(cat "$f" 2>/dev/null)" = "$exp" ]; then ok=$((ok+1)); else bad=$((bad+1)); fi
done
dots=$(find "$D" -name '.cargo-lock-*' | wc -l)
T=$(echo "$END - $START" | bc)
echo "write time=${T}s rate=$(echo "$N / $T" | bc) files/s"
echo "verify ok=$ok bad=$bad dotfiles=$dots (expected $(( (N+49)/50 )))"
if [ -s "$LAT" ]; then
  sort -n "$LAT" | awk '{a[NR]=$1} END{printf "ls -l latency during writes: n=%d p50=%dms p95=%dms max=%dms\n",NR,a[int(NR*0.5)+1],a[int(NR*0.95)+1],a[NR]}'
fi
rm -f "$LAT"
[ "$bad" -eq 0 ] && echo PASS || { echo FAIL; exit 1; }
