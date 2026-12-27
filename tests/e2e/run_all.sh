#!/usr/bin/env bash
set -euo pipefail

# Single executor for the Zilog-FS production-grade live test suite.
# Run after every change to verify integrity, latency, recovery, jobs, and compatibility.
#
# Usage:
#   ./tests/e2e/run_all.sh
#   ALLOW_RESTART_TEST=1 ./tests/e2e/run_all.sh
#   ALLOW_MONKEY_TEST=1 ./tests/e2e/run_all.sh # include chaos wipe-and-recover test
#   ./tests/e2e/run_all.sh --clean             # clean all test files/folders and exit
#   ./tests/e2e/run_all.sh --clean-all         # clean test files/folders + finished job logs

TESTS_DIR="$(cd "$(dirname "$0")" && pwd)"
BENCH_DIR="$(cd "${TESTS_DIR}/../bench" && pwd)"
if [[ "${1:-}" == "--clean" ]]; then
  exec bash "${TESTS_DIR}/clean.sh"
elif [[ "${1:-}" == "--clean-all" ]]; then
  exec bash "${TESTS_DIR}/clean.sh" --all
fi

ALLOW_MONKEY_TEST="${ALLOW_MONKEY_TEST:-0}"
MONKEY_ROUNDS="${MONKEY_ROUNDS:-1}"

SCRIPTS=(
  "test_01_mixed_integrity.sh"
  "test_02_crash_recovery.sh"
  "test_03_latency_sla.sh"
  "test_04_disk_full_guard.sh"
  "test_05_rebalance_jobs.sh"
  "test_07_soak_leaks.sh"
  "test_08_compat_matrix.sh"
  "test_09_multiproc_race.sh"
  "test_10_block_boundaries.sh"
  "test_11_special_paths.sh"
  "test_12_auth_security.sh"
  "test_13_rebalance_cancel.sh"
  "test_14_ec_and_df_accuracy.sh"
  "test_15_status_latency_during_sync.sh"
  "test_16_decom_recom_rebalance.sh"
  "test_17_ec_recovery_and_savings.sh"
  "test_18_s3_multipart_ec.sh"
  "test_19_overwrite_trash_reclaim.sh"
  "test_20_online_rebalance_rw.sh"
  "test_21_metadata_backup_restore.sh"
  "test_22_mid_upload_abort_no_leak.sh"
  "test_23_user_permissions.sh"
  "test_24_ranger_policies.sh"
  "test_25_ec_range_latency.sh"
  "monkey_test.sh"
)

RESULTS=()
FAILED=0

echo "================================================================="
echo "  Zilog-FS Production-Grade Test Suite"
echo "================================================================="

for script in "${SCRIPTS[@]}"; do
  if [[ "$script" == "monkey_test.sh" && "$ALLOW_MONKEY_TEST" != "1" ]]; then
    RESULTS+=("$(printf "%-34s %-8s %6s" "$script" "SKIP" "-")")
    continue
  fi

  if [[ "$script" == "monkey_test.sh" ]]; then
    path="${BENCH_DIR}/${script}"
  else
    path="${TESTS_DIR}/${script}"
  fi
  echo ""
  echo ">>> Running ${script} ..."
  t0=$(date +%s)
  if [[ "$script" == "monkey_test.sh" ]]; then
    if bash "$path" --rounds "$MONKEY_ROUNDS"; then
      t1=$(date +%s)
      RESULTS+=("$(printf "%-34s %-8s %5ds" "$script" "PASS" "$((t1 - t0))")")
    else
      t1=$(date +%s)
      RESULTS+=("$(printf "%-34s %-8s %5ds" "$script" "FAIL" "$((t1 - t0))")")
      FAILED=$((FAILED + 1))
    fi
  elif bash "$path"; then
    t1=$(date +%s)
    RESULTS+=("$(printf "%-34s %-8s %5ds" "$script" "PASS" "$((t1 - t0))")")
  else
    t1=$(date +%s)
    RESULTS+=("$(printf "%-34s %-8s %5ds" "$script" "FAIL" "$((t1 - t0))")")
    FAILED=$((FAILED + 1))
  fi
done

echo ""
echo "=========================== SUMMARY ============================="
for line in "${RESULTS[@]}"; do
  echo "  $line"
done
echo "================================================================="

if (( FAILED > 0 )); then
  echo "RESULT: ${FAILED} test(s) FAILED"
  exit 1
fi

echo "RESULT: ALL TESTS PASSED"
