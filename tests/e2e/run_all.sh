#!/usr/bin/env bash
set -euo pipefail

# Single executor for the Zilog-FS production-grade live test suite.
# Requires an explicit parameter (`--all`, `--id`, `<ID>`, `--menu`, `--list`, `--clean`).
#
# Usage:
#   ./tests/e2e/run_all.sh                     # show menu/list of test IDs & usage
#   ./tests/e2e/run_all.sh --all               # run all default E2E tests (alias: `all`)
#   ./tests/e2e/run_all.sh --list              # show menu/list of test IDs
#   ./tests/e2e/run_all.sh --menu              # interactive menu to pick test(s)
#   ./tests/e2e/run_all.sh 03                  # run single test by ID (e.g. 3 or 03)
#   ./tests/e2e/run_all.sh 01,03,14            # run multiple tests (comma-separated)
#   ./tests/e2e/run_all.sh --id 01,03,20       # run multiple tests via --id
#   ./tests/e2e/run_all.sh latency             # run test(s) matching keyword
#   ./tests/e2e/run_all.sh --clean             # clean all test files/folders and exit
#   ./tests/e2e/run_all.sh --clean-all         # clean test files/folders + finished job logs

TESTS_DIR="$(cd "$(dirname "$0")" && pwd)"
BENCH_DIR="$(cd "${TESTS_DIR}/../bench" && pwd)"

ALLOW_MONKEY_TEST="${ALLOW_MONKEY_TEST:-0}"
MONKEY_ROUNDS="${MONKEY_ROUNDS:-1}"

# Registry: "ID|SCRIPT|DEFAULT_IN_ALL|DESCRIPTION"
REGISTRY=(
  "01|test_01_mixed_integrity.sh|1|Concurrent NFS + S3 + put-direct SHA-256 integrity"
  "02|test_02_crash_recovery.sh|1|Persistence & mount sanity (optional master restart)"
  "03|test_03_latency_sla.sh|1|NFS & CLI latency SLA (p50/p95/max)"
  "04|test_04_disk_full_guard.sh|1|Active disk free-space threshold check"
  "05|test_05_rebalance_jobs.sh|1|Background rebalance job list/status/cancel"
  "06|test_06_bitrot_repair.sh|0|Standalone Rust unit/integration suite (cargo test)"
  "07|test_07_soak_leaks.sh|1|Repeated S3 PUT/GET/DELETE RSS/FD/stage leak soak"
  "08|test_08_compat_matrix.sh|1|S3 & NFS compatibility matrix (mv, Range, CopyObject)"
  "09|test_09_multiproc_race.sh|1|Multi-process CLI + S3 + NFS write race"
  "10|test_10_block_boundaries.sh|1|Off-by-one block boundaries (0..65537 B)"
  "11|test_11_special_paths.sh|1|Spaces, brackets, Unicode, deep nested paths"
  "12|test_12_auth_security.sh|1|X-Zilog-Token 401/403 enforcement on master & worker"
  "13|test_13_rebalance_cancel.sh|1|Graceful rebalance cancel + backup & integrity check"
  "14|test_14_ec_and_df_accuracy.sh|1|Hybrid EC k+m placement & df accuracy"
  "15|test_15_status_latency_during_sync.sh|1|status/df p95 latency during background sync"
  "16|test_16_decom_recom_rebalance.sh|1|Isolated 3-disk decom -> recom -> rebalance lifecycle"
  "17|test_17_ec_recovery_and_savings.sh|1|Isolated 3-disk EC 2+1 wipe & auto-rebuild"
  "18|test_18_s3_multipart_ec.sh|1|S3 Multipart upload + EC + cross-part Range + Abort"
  "19|test_19_overwrite_trash_reclaim.sh|1|Isolated 3-disk overwrite, rm/restore, empty-trash"
  "20|test_20_online_rebalance_rw.sh|1|Isolated 3-disk online rebalance with concurrent R/W"
  "21|test_21_metadata_backup_restore.sh|1|Metadata backup & restore integrity check"
  "22|test_22_mid_upload_abort_no_leak.sh|1|Truncated mid-transfer S3 PUT abort safety"
  "23|test_23_user_permissions.sh|1|NFSv3 POSIX user/group permission enforcement"
  "24|test_24_ranger_policies.sh|1|Apache Ranger-style path policies across CLI/NFS/S3"
  "25|test_25_ec_range_latency.sh|1|EC Range GET latency benchmark"
  "monkey|monkey_test.sh|0|Multi-node chaos disk-wipe & auto-recovery test"
)

print_usage() {
  cat <<'EOF'
Usage:
  ./tests/e2e/run_all.sh <OPTIONS | ID ...>

Options:
      --all            Run all default E2E tests (alias: `all`)
      --id <IDS>       Run specific test ID(s), e.g. --id 01,03,14
  -l, --list           Show all test IDs and descriptions
  -i, --menu           Interactive menu to select test(s)
      --clean          Clean test files/folders via clean.sh
      --clean-all      Clean test files/folders + finished job logs
  -h, --help           Show this help message

Examples:
  ./tests/e2e/run_all.sh --all              # run all default E2E tests
  ./tests/e2e/run_all.sh all                # run all default E2E tests
  ./tests/e2e/run_all.sh --list             # show test menu/IDs
  ./tests/e2e/run_all.sh --menu             # interactive prompt menu
  ./tests/e2e/run_all.sh 03                 # run test_03_latency_sla.sh
  ./tests/e2e/run_all.sh 01,03,20           # run tests 01, 03, and 20
  ./tests/e2e/run_all.sh --id 01,14         # run tests 01 and 14
  ./tests/e2e/run_all.sh rebalance          # run all tests matching 'rebalance'
  ./tests/e2e/run_all.sh monkey             # run chaos monkey_test.sh
EOF
}

print_list() {
  echo "======================================================================================"
  echo "  Zilog-FS E2E Test Suite Menu"
  echo "======================================================================================"
  printf "  %-7s %-36s %-7s %s\n" "ID" "SCRIPT" "IN_ALL" "DESCRIPTION"
  echo "--------------------------------------------------------------------------------------"
  for row in "${REGISTRY[@]}"; do
    IFS='|' read -r id script in_all desc <<< "$row"
    local flag="yes"
    [[ "$in_all" == "0" ]] && flag="opt"
    printf "  %-7s %-36s %-7s %s\n" "$id" "$script" "$flag" "$desc"
  done
  echo "======================================================================================"
  echo "Run all:          ./tests/e2e/run_all.sh --all"
  echo "Run by ID:        ./tests/e2e/run_all.sh 03         (or: 01,03,14 / --id 01,03)"
  echo "Interactive menu: ./tests/e2e/run_all.sh --menu"
}

SELECTED_ROWS=()
add_unique_row() {
  local candidate="$1"
  for existing in "${SELECTED_ROWS[@]:-}"; do
    [[ "$existing" == "$candidate" ]] && return 0
  done
  SELECTED_ROWS+=("$candidate")
}

resolve_selector() {
  local raw="$1"
  local tok
  IFS=',' read -ra tokens <<< "$raw"
  for tok in "${tokens[@]}"; do
    tok="$(echo "$tok" | xargs)"
    [[ -z "$tok" ]] && continue
    if [[ "$tok" == "all" || "$tok" == "ALL" ]]; then
      for row in "${REGISTRY[@]}"; do
        IFS='|' read -r id _script in_all _desc <<< "$row"
        if [[ "$in_all" == "1" || "$id" == "monkey" ]]; then
          add_unique_row "$row"
        fi
      done
      continue
    fi
    # Normalize single-digit numeric ID (e.g. 3 -> 03)
    local norm="$tok"
    if [[ "$tok" =~ ^[0-9]$ ]]; then
      norm="0${tok}"
    fi
    local matched=0
    for row in "${REGISTRY[@]}"; do
      IFS='|' read -r id script _in_all desc <<< "$row"
      if [[ "$id" == "$norm" || "$script" == "$tok" ]]; then
        add_unique_row "$row"
        matched=1
      fi
    done
    if (( matched == 0 )); then
      # Fallback: case-insensitive substring match against script name or description
      local lower_tok="${tok,,}"
      for row in "${REGISTRY[@]}"; do
        IFS='|' read -r id script _in_all desc <<< "$row"
        if [[ "${script,,}" == *"$lower_tok"* || "${desc,,}" == *"$lower_tok"* ]]; then
          add_unique_row "$row"
          matched=1
        fi
      done
    fi
    if (( matched == 0 )); then
      echo "ERROR: Unknown test ID or keyword: '$tok'" >&2
      echo "Run './tests/e2e/run_all.sh --list' to see valid IDs." >&2
      exit 2
    fi
  done
}

# Running with no arguments displays the menu & usage instead of launching all tests accidentally.
if (( $# == 0 )); then
  print_list
  exit 0
fi

MODE="select"
SELECTORS=()

while (( $# > 0 )); do
  case "$1" in
    -h|--help)
      print_usage
      exit 0
      ;;
    -l|--list)
      print_list
      exit 0
      ;;
    -i|--menu)
      MODE="menu"
      shift
      ;;
    --all)
      MODE="all"
      shift
      ;;
    --clean)
      exec bash "${TESTS_DIR}/clean.sh"
      ;;
    --clean-all)
      exec bash "${TESTS_DIR}/clean.sh" --all
      ;;
    --id)
      shift
      if (( $# == 0 )); then
        echo "ERROR: --id requires an argument (e.g. --id 01,03)" >&2
        exit 2
      fi
      SELECTORS+=("$1")
      shift
      ;;
    --id=*)
      SELECTORS+=("${1#--id=}")
      shift
      ;;
    -*)
      echo "ERROR: Unknown option '$1'. Use --help for usage." >&2
      exit 2
      ;;
    *)
      SELECTORS+=("$1")
      shift
      ;;
  esac
done

EXPLICIT_MONKEY=0
if [[ "$MODE" == "menu" ]]; then
  print_list
  echo ""
  read -r -p "Pilih ID test (contoh: 03 atau 01,03,14 atau all, q untuk batal): " choice
  if [[ -z "$choice" || "$choice" == "q" || "$choice" == "Q" ]]; then
    echo "Cancelled."
    exit 0
  fi
  [[ "${choice,,}" == *"monkey"* ]] && EXPLICIT_MONKEY=1
  resolve_selector "$choice"
elif [[ "$MODE" == "all" ]]; then
  resolve_selector "all"
else
  for sel in "${SELECTORS[@]}"; do
    [[ "${sel,,}" == *"monkey"* ]] && EXPLICIT_MONKEY=1
    resolve_selector "$sel"
  done
fi

RESULTS=()
FAILED=0

echo "================================================================="
echo "  Zilog-FS Production-Grade Test Suite (${#SELECTED_ROWS[@]} selected)"
echo "================================================================="

for row in "${SELECTED_ROWS[@]}"; do
  IFS='|' read -r id script _in_all _desc <<< "$row"

  if [[ "$script" == "monkey_test.sh" && "$ALLOW_MONKEY_TEST" != "1" && "$EXPLICIT_MONKEY" != "1" ]]; then
    RESULTS+=("$(printf "%-6s %-34s %-8s %6s" "$id" "$script" "SKIP" "-")")
    continue
  fi

  if [[ "$script" == "monkey_test.sh" ]]; then
    path="${BENCH_DIR}/${script}"
  else
    path="${TESTS_DIR}/${script}"
  fi
  echo ""
  echo ">>> [${id}] Running ${script} ..."
  t0=$(date +%s)
  if [[ "$script" == "monkey_test.sh" ]]; then
    if bash "$path" --rounds "$MONKEY_ROUNDS"; then
      t1=$(date +%s)
      RESULTS+=("$(printf "%-6s %-34s %-8s %5ds" "$id" "$script" "PASS" "$((t1 - t0))")")
    else
      t1=$(date +%s)
      RESULTS+=("$(printf "%-6s %-34s %-8s %5ds" "$id" "$script" "FAIL" "$((t1 - t0))")")
      FAILED=$((FAILED + 1))
    fi
  elif bash "$path"; then
    t1=$(date +%s)
    RESULTS+=("$(printf "%-6s %-34s %-8s %5ds" "$id" "$script" "PASS" "$((t1 - t0))")")
  else
    t1=$(date +%s)
    RESULTS+=("$(printf "%-6s %-34s %-8s %5ds" "$id" "$script" "FAIL" "$((t1 - t0))")")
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
