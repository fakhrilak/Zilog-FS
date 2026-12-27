# Zilog-FS Test Suite

Production-grade verification suite for Zilog-FS. **Run `tests/e2e/run_all.sh` (live E2E) and `cargo test` (Rust integration tests) after every code or build change** to confirm data integrity, latency SLAs, recovery, background jobs, and S3/NFS compatibility.

## Directory Layout

- `tests/*.rs` — Rust integration test suites (`cargo test`)
- `tests/e2e/*.sh` — Live-cluster E2E shell test scripts (`run_all.sh`, `clean.sh`, `test_01..test_25`)
- `tests/bench/*.sh` — Benchmarks & chaos/stress scripts (`bench_5gb.sh`, `monkey_test.sh`, `put_direct_test.sh`, `small_files_stress.sh`)

## Quick Start

```bash
# Run Rust integration test suites (use /data/01/cargo-target on zilog-cloud)
CARGO_TARGET_DIR=/data/01/cargo-target cargo test -j 2

# Show menu / list of all test IDs (default when run with no args)
/root/Zilog-FS/tests/e2e/run_all.sh
/root/Zilog-FS/tests/e2e/run_all.sh --list

# Interactive menu prompt
/root/Zilog-FS/tests/e2e/run_all.sh --menu

# Run full live-cluster E2E test suite (explicit --all or all)
/root/Zilog-FS/tests/e2e/run_all.sh --all

# Run specific test(s) by ID or keyword
/root/Zilog-FS/tests/e2e/run_all.sh 03
/root/Zilog-FS/tests/e2e/run_all.sh 01,03,14
/root/Zilog-FS/tests/e2e/run_all.sh --id 01,20
/root/Zilog-FS/tests/e2e/run_all.sh rebalance

# Include master restart recovery check
ALLOW_RESTART_TEST=1 /root/Zilog-FS/tests/e2e/run_all.sh --all

# Include chaos wipe-and-recover monkey test
ALLOW_MONKEY_TEST=1 MONKEY_ROUNDS=1 /root/Zilog-FS/tests/e2e/run_all.sh --all

# Clean all test files/folders created by test scripts
/root/Zilog-FS/tests/e2e/clean.sh
# Or via run_all.sh:
/root/Zilog-FS/tests/e2e/run_all.sh --clean
# Also clear finished job logs/json (keeps running jobs & metadata backups):
/root/Zilog-FS/tests/e2e/clean.sh --all
```

All live scripts write under isolated `/_zilog_tests/<tag>/` prefixes and clean up automatically on exit.

## Suite Overview

| Script | Purpose | Key Env Overrides |
|---|---|---|
| `run_all.sh` | Single executor that runs all scripts and prints a PASS/FAIL summary table (`--clean` / `--clean-all` delegates to `clean.sh`) | `RUN_CARGO_TESTS=0\|1`, `ALLOW_RESTART_TEST=0\|1` |
| `clean.sh` | Removes all `/_zilog_tests`, `/_small_files_stress`, `/_bench_5gb`, and `/tmp/zilog*test*` artifacts (`--all` also removes finished job JSON/logs) | `CONFIG`, `NFS_MNT` |
| `test_01_mixed_integrity.sh` | Concurrent NFS + S3 + `put-direct` writes plus intentional ENOENT/error ops; verifies SHA-256 of every file matches (catches `block_id` collisions and cache invalidation bugs) | `N_NFS`, `N_S3`, `N_DIRECT` |
| `test_02_crash_recovery.sh` | Persistence and mount sanity check; optionally restarts `zilog-fs-master.service` and verifies data survives | `ALLOW_RESTART_TEST=0\|1` |
| `test_03_latency_sla.sh` | Regression check for NFS (`ls /`, deep dir) and CLI (`ls`, `status`, `df`) latency p50/p95/max (catches metadata reload storms) | `MAX_NFS_P95_MS=150`, `MAX_CLI_P95_MS=500`, `ITERS=10` |
| `test_04_disk_full_guard.sh` | Verifies active disks stay below free-space threshold | `MAX_DISK_PCT=90` |
| `test_05_rebalance_jobs.sh` | Verifies background jobs return immediately with a job ID and support `job list`, `job status`, and `job cancel` while NFS stays responsive | `CONFIG`, `NFS_MNT` |
| `test_06_bitrot_repair.sh` | Standalone Rust unit/integration test runner (`cargo test --release`); not run by `run_all.sh` | — |
| `test_07_soak_leaks.sh` | Repeated S3 PUT/GET/DELETE cycles while checking `master` RSS growth, open FDs, and stale `zilog-nfs-stage-*` directory count | `CYCLES=30`, `MAX_RSS_GROW_MB=200`, `MAX_STALE_STAGE=2` |
| `test_08_compat_matrix.sh` | S3 (`PUT`, `HEAD`, `GET`, `Range`, `CopyObject`, `DELETE`) and NFS (atomic `mv`, dotfiles, `truncate`, nested `mkdir`) matrix | `S3_URL`, `BUCKET`, `NFS_MNT` |
| `test_09_multiproc_race.sh` | Multi-process write race: separate CLI `zilog-fs put` + S3 PUT + NFS writes concurrently with SHA-256 verification | `N_CLI`, `N_S3`, `N_NFS` |
| `test_10_block_boundaries.sh` | Off-by-one block boundaries (`0`, `1`, `4095`, `4096`, `4097`, `8191..8193`, `65535..65537` B) on S3, `Range`, and NFS | `S3_URL`, `BUCKET`, `NFS_MNT` |
| `test_11_special_paths.sh` | Spaces, brackets (`[ICLOUD]`), `+`, `#`, `&`, Unicode, and deep nested paths across NFS and CLI | `CONFIG`, `NFS_MNT` |
| `test_12_auth_security.sh` | Verifies missing/invalid `X-Zilog-Token` is rejected (`401`/`403`) on master (`9001`) and worker (`7001`) APIs while valid token succeeds | `MASTER`, `WORKER` |
| `test_13_rebalance_cancel.sh` | Launches `zilog-fs rebalance`, cancels it gracefully via `job cancel`, verifies pre-rebalance metadata backup exists, zero new missing blocks, and SHA-256 integrity of seeded files | `CONFIG`, `NFS_MNT` |
| `test_14_ec_and_df_accuracy.sh` | Verifies hybrid `EC k+m` via S3 single-PUT (full GET + cross-shard Range GET), `put-direct`, small-file replication fast path, and `zilog-fs df` vs `du` allocated-size accuracy | `CONFIG`, `S3_URL`, `MASTER` |
| `test_15_status_latency_during_sync.sh` | Launches a background `sync` job and verifies `zilog-fs status` and `zilog-fs df` p95 latency stay within SLA (catches lock contention between sync I/O and control/status queries) | `CONFIG`, `ITERS=10`, `MAX_STATUS_P95_MS=500` |
| `test_16_decom_recom_rebalance.sh` | Isolated temporary 3-disk lifecycle test starting from 0: `init` -> seed 20 mixed files -> `decom d3` -> verify SHA-256 -> `recom d3` -> `rebalance` -> verify data spread to `d3` and SHA-256 (never touches live cluster) | — |
| `test_17_ec_recovery_and_savings.sh` | Isolated 3-disk hybrid `EC 2+1` test: creates 6 MiB EC file vs 512 KiB replicated file, compares storage overhead (`1.50x` vs `2.00x`), wipes `d3/zilog.blk`, verifies degraded read, runs `sync --wait` to auto-rebuild missing EC shard (`under-replicated: 0`) | — |
| `test_18_s3_multipart_ec.sh` | S3 Multipart upload (`Create` -> `UploadPart` -> `Complete` + `Abort`) verifying `EC 2+1` placement, full GET & cross-part Range GET SHA-256, and Abort cleanup | `CONFIG`, `S3_URL` |
| `test_19_overwrite_trash_reclaim.sh` | Isolated 3-disk test for 5× large overwrites, `rm` -> `restore`, and `empty-trash` verifying no live-block truncation regression and intact SHA-256 | — |
| `test_20_online_rebalance_rw.sh` | Isolated 3-disk test running `rebalance` concurrently with live `put`/`get` operations and verifying SHA-256 of all seeded + live files | — |
| `test_21_metadata_backup_restore.sh` | Isolated test verifying automatic `jobs/backups/pre-rebalance-*.meta` backup can fully restore deleted metadata with 100% SHA-256 integrity | — |
| `test_22_mid_upload_abort_no_leak.sh` | Sends a truncated mid-transfer S3 PUT (closes socket early) and verifies no partial file is committed and `missing/0-replica` does not increase | `CONFIG`, `S3_URL` |
| `test_23_user_permissions.sh` | Verifies NFSv3 POSIX user/group permission enforcement (`0700` owner-only, `0750` group, `0755` public, `0600`/`0644` files) — unauthorized users get `Permission denied` on `cd`/`ls`/`cat`/write/create/delete | `CONFIG`, `NFS_MNT` |
| `test_24_ranger_policies.sh` | Verifies Apache Ranger-style path policies (`read`, `write`, `execute`, `allow`/`deny` override) across CLI (`zilog-fs policy`), NFSv3 (even on `0777` dirs), and S3 per-user SigV4 keys | `CONFIG`, `NFS_MNT`, `S3_URL` |
| `monkey_test.sh` | Multi-node chaos test: waits for healthy cluster, wipes 1 random disk, and waits for full auto-recovery (skipped in `run_all.sh` unless `ALLOW_MONKEY_TEST=1`) | `ALLOW_MONKEY_TEST=0\|1`, `MONKEY_ROUNDS=1`, `ZILOG_SSH_PASS` |

## Additional Benchmarks & Stress Tests

- `small_files_stress.sh [MOUNT_DIR] [N_FILES] [PARALLEL]` — Concurrent small-file NFS stress test with atomic `mv`, dotfiles, and byte-for-byte verification.
- `bench_5gb.sh [--cleanup]` — Uploads 5 GiB via `put-direct` (`20 × 256 MiB`) while probing NFS/CLI latency concurrently.
- `put_direct_test.sh` / `monkey_test.sh` — Direct upload and randomized stress scripts.
- `integration.rs` — Rust integration test suite (`cargo test --test integration`).

## Release / Change Checklist (for AI & Developers)

1. Make code changes.
2. Bump version in `Cargo.toml` (e.g. `0.1.1` → `0.1.2`) and document changes in `CHANGELOG.md`.
3. Build release: `cargo build --release -j 2`.
4. Install `/usr/local/bin/zilog-fs` atomically and restart `zilog-fs-master.service` (and `zilog-fs-worker.service` if worker code changed).
5. Run `/root/Zilog-FS/tests/run_all.sh` and `tests/small_files_stress.sh` to confirm all checks pass.
