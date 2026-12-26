# Changelog

All notable changes to Zilog-FS are documented in this file.
Convention: bump the version in `Cargo.toml` (e.g. `0.1.1` → `0.1.2`) on every build/release and add an entry here.

## [0.2.17] - 2026-12-26
### Fixed
- **Skip background scrub when a `sync` job is running** (`src/s3.rs`):
  - Previously the background scrub loop only skipped when a `rebalance` job was active; now it also skips while a `sync` job is running to prevent concurrent load and races.

## [0.2.16] - 2026-12-25
### Performance
- **Zero-clone fast path pada `read_ec_range()` (`src/fs/io.rs`)**:
  - Menambahkan `read_range_from_single_disk()` sehingga setiap pembacaan range / NFS `READ` pada chunk EC 2+1 tidak lagi membuat `BTreeMap`, meng-clone `disk_id`, atau meng-clone seluruh `BlockExtents` chunk.
- Integration test baru `test_ec_range_read_across_shards` di `tests/integration.rs` (verifikasi baca range di shard 0, shard 1, dan lintas batas shard).

## [0.2.15] - 2026-12-25
### Fixed
- **`find_lost_files()` / `zilog-fs sync --list-lost --include-corrupt` kini ikut memeriksa chunk EC (erasure-coded)** (`src/fs/cluster.rs`, `src/fs/io.rs`):
  - Sebelumnya `--list-lost --include-corrupt` hanya memverifikasi SHA-256 pada file non-EC sehingga file EC 2+1 yang shard-nya rusak/gagal reconstruct tidak terdeteksi (muncul `0 unrecoverable` padahal `sync --fast` melaporkannya unrecoverable).
  - Sekarang `find_lost_files(true)` memanggil `read_ec_chunk()` untuk setiap chunk EC yang memiliki `>= data_shards` dan menandainya `"corrupt"` bila rekonstruksi atau validasi SHA-256 gagal.
- Integration test baru `find_lost_files_detects_corrupt_ec_chunks` di `tests/integration.rs`.

## [0.2.14] - 2026-12-25
### Performance / Concurrency
- **Incremental / batched hole compaction (`src/fs/cluster.rs`)**:
  - Menambahkan `compact_disk_holes_batch()` dan `compact_all_active_disk_holes_cooperative()` yang mengunci cluster hanya per batch kecil (`<= 16.384` blok / ~64 MiB pada `block_size=4096`), langsung menyimpan metadata + sync peers, melepas lock, dan memberi jeda `50ms` antar batch supaya operasi tulis/hapus (`rm`, `put`, `mv`, NFS, S3) tetap responsif selama compaction.
  - **Hemat RAM signifikan**: merencanakan pasangan `(src_blk, dst_blk)` per batch dari state allocator terlebih dahulu lalu memperbarui pointer file hanya dengan `HashMap<u64, u64>` berukuran `<= 16.384` entri (menghapus `owner_map` seluruh disk dan clone `String` per blok).
  - Menambahkan flag CLI `--no-compact` pada `zilog-fs rebalance` (diteruskan ke background job) untuk melewati fase hole compaction saat jam sibuk.
  - Menambahkan pengecekan pembatalan job (`is_cancel_requested()`) antar batch compaction.
- Integration test baru `incremental_compaction_preserves_data_and_reclaims_holes` di `tests/integration.rs`.

## [0.2.13] - 2026-12-25
### Safety / Fixed
- **Worker mount guard — cegah tulis ke OS root disk saat `/data/*` copot (`src/worker.rs`)**:
  - Otomatis mendeteksi path `/data/*`, `/mnt/*`, `/media/*` (atau override `require_mount = true/false` per disk di `worker.toml`).
  - Saat startup maupun setiap request (`health`, `meta`, `blocks/write`, `blocks/truncate`, `blocks/relocate`), jika `st_dev` disk sama dengan `/` atau berubah dari device awal saat mount, worker menolak akses dengan HTTP `503` (tidak membuat folder & tidak menulis ke `/`).
  - Ditambahkan opsi `stop_on_unmount = true` di `worker.toml` agar proses worker langsung berhenti saat ada disk yang copot di runtime.
  - **Self-healing mount & pembersih otomatis terintegrasi di worker**: saat disk `/data/*` copot (`st_dev == st_dev("/")`), `try_self_heal_mount()` membaca UUID dari `/etc/fstab`. Jika UUID masih ada di `/dev/disk/by-uuid/<uuid>`, worker otomatis membersihkan file nyasar di mount point yang copot lalu menjalankan `mount <mount_point>` dan memverifikasi `st_dev != root_dev`. Jika UUID tidak ada (disk benar-benar hilang), worker menolak menulis (`503`) dan berhenti.
- **Script pembersih local disk aman (`scripts/cleanup_local_disk.sh`)**:
  - Mendeteksi folder `/data/*` yang tidak ter-mount (`st_dev == st_dev("/")`), menampilkan ukuran, menghentikan `zilog-fs-worker`, lalu membersihkan isinya tanpa pernah menyentuh disk yang sedang ter-mount. Mendukung `--dry-run`, `--os-cache`, dan `--yes`.
- Unit test baru `mount_guard_tests` di `src/worker.rs`.

## [0.2.12] - 2026-12-25
### Memory Optimization
- **Kembalikan heap bebas ke OS lewat `libc::malloc_trim(0)`** (`src/fs/mod.rs`, `src/s3.rs`):
  - Ditambahkan `trim_heap()` yang dipanggil setelah `refresh_shared_state()` mengganti cache `ZilogFs`, setelah background `sync_cooperative()`, dan di akhir siklus `run_scrub_daemon()` agar halaman arena `glibc malloc` yang sudah bebas langsung dikembalikan ke kernel Linux.
- **Hindari reload duplikat `ZilogFs` saat startup** (`src/s3.rs`): membaca config `vip`/`vip_interface` lewat `with_cached_readonly()` alih-alih `ZilogFs::open_readonly()` terpisah.
- **Batasi `ZilogNfs::dir_cache`** (`src/nfs.rs`): maksimal 256 direktori agar penjelajahan pohon folder besar tidak menumbuhkan RSS tanpa batas.
- **`shrink_to_fit()` pada `DiskAllocator::free_blocks`** (`src/metadata.rs`) setelah `compact_tail()`.

## [0.2.11] - 2026-12-24
### Performance
- **Tingkatkan NFSv3 `rtpref` dari `124 KiB` ke `1 MiB`** (`vendor/nfsserve/src/vfs.rs`): menghilangkan ratusan RPC baca kecil saat streaming video melalui `/mnt/zilog-fs` sehingga throughput sekuensial NFS setara S3A.

## [0.2.10] - 2026-12-24
### Performance
- **Fast block-level `read_range()` untuk objek EC (`src/fs/io.rs`)**:
  - Menambahkan `read_ec_range()` yang membaca **hanya blok `4 KiB` yang diminta** langsung dari data shard pemiliknya (fallback otomatis ke `read_ec_chunk()` penuh jika shard offline/gagal), sehingga probe `Range` video `EC 2+1` (`> 4 MB`) di NFS & S3A tidak lagi men-decode seluruh objek.
  - Pada `read_ec_chunk()`, langsung berhenti membaca parity shard begitu seluruh `data_shards` sudah terkumpul.

## [0.2.9] - 2026-12-24
### Added
- **Apache Ranger-style Policy Engine (`src/policy.rs`, `policies.toml`)**:
  - Granular `read`, `write`, `execute` path-prefix policies with `allow` / `deny` effect (`deny` always overrides `allow`, default-deny for managed paths, fallback to POSIX `uid`/`gid`/`mode` when no policy covers a path).
  - CLI management under `zilog-fs policy`: `list`, `add`, `rm`, `check`, `user-add` (`--gen-s3-key`), `user-list`, `user-rm`.
  - NFSv3 integration via `NFSFileSystem::check_policy` (`vendor/nfsserve/src/vfs.rs`, `nfs_handlers.rs`, `src/nfs.rs`) with `(mtime, len)` cached `policies.toml` reload.
  - S3 gateway per-user SigV4 authentication and Ranger policy enforcement (`GET`/`HEAD` -> `read`, `PUT`/`DELETE`/`POST` -> `write`, `CopyObject` checks source `read` + target `write`).
  - Added `tests/test_24_ranger_policies.sh` and registered it in `tests/run_all.sh` and `tests/README.md`.

## [0.2.8] - 2026-12-24
### Added
- **NFSv3 & CLI POSIX user/group permission enforcement**:
  - Exposed `auth_unix` fields (`stamp`, `machinename`, `uid`, `gid`, `gids`) in `vendor/nfsserve/src/rpc.rs`.
  - Enforced POSIX `uid`/`gid`/supplementary-group `rwx` permissions across `NFSPROC3_ACCESS`, `LOOKUP`, `READDIR`, `READDIRPLUS`, `READ`, `WRITE`, `CREATE`, `MKDIR`, `REMOVE`, `RENAME`, and `SETATTR` in `vendor/nfsserve/src/nfs_handlers.rs` (returning `NFS3ERR_ACCES`/`NFS3ERR_PERM` when a caller lacks access to a directory or file).
  - Defaulted `CREATE` `uid`/`gid` from `AUTH_UNIX` caller credentials when clients omit them.
  - Upgraded `check_posix_perm` in `src/fs/namespace.rs` to check supplementary groups (`getgroups`) and added `check_parent_dirs_exec()` to enforce directory traversal (`0o1`) on ancestor directories in `src/fs/namespace.rs` and `src/fs/io.rs`.
  - Added `tests/test_23_user_permissions.sh` and registered it in `tests/run_all.sh` and `tests/README.md`.

## [0.2.7] - 2026-12-24

### Fixed
- **Reject truncated S3 PUT & Multipart UploadPart bodies (`src/s3.rs`)**: caught by `test_22_mid_upload_abort_no_leak.sh` — previously `read_to_end()` silently accepted premature TCP EOF and committed a truncated object when the client closed the socket before sending `Content-Length` bytes. Both single-PUT and `UploadPart` now validate `received == Content-Length`, delete any partial stage file, and return HTTP `400 IncompleteBody` without committing.

## [0.2.6] - 2026-12-24

### Fixed
- **Include `.edits` WAL sidecar in `backup_metadata_snapshot()` (`src/jobs.rs`)**: caught by `test_21_metadata_backup_restore.sh` — pre-rebalance metadata backups now also copy `<meta>.edits` so restoring from a backup preserves recent uncheckpointed writes (and prunes old `.edits` sidecars together with `.meta`).

## [0.2.5] - 2026-12-24

### Added
- **EC shard auto-repair in `sync_cooperative()` (`src/ec.rs`, `src/fs/cluster.rs`)**: added `reconstruct_shards()` and lock-free EC shard rebuilding in background/manual `sync`. When a disk/shard is lost on an `EC k+m` chunk (with `>= k` shards intact), `sync` reconstructs all shards via Reed-Solomon, verifies the reconstructed payload matches `chunk.sha256`, writes missing shard(s) back to active disk(s), updates metadata, and returns `under-replicated` to `0`.

### Tests
- Added `tests/test_18_s3_multipart_ec.sh`, `tests/test_19_overwrite_trash_reclaim.sh`, `tests/test_20_online_rebalance_rw.sh`, `tests/test_21_metadata_backup_restore.sh`, and `tests/test_22_mid_upload_abort_no_leak.sh`, and updated `tests/test_17_ec_recovery_and_savings.sh` to assert EC shard auto-repair (`under-replicated: 0`).

## [0.2.4] - 2026-12-24

### Added
- **List & prune corrupt `0 healthy replicas` files (`src/fs/cluster.rs`, `src/main.rs`)**: added `find_lost_files(include_corrupt)` and `zilog-fs sync --list-lost` / `--include-corrupt` flags (also supported with `--prune-lost`). Verifies SHA-256 on under-replicated non-EC files so entries with `0` valid surviving replicas can be listed and removed cleanly instead of being re-scanned indefinitely by background scrub.

## [0.2.3] - 2026-12-24

### Performance
- **Lock-free I/O in `sync_cooperative()` (`src/fs/cluster.rs`)**: refactored background sync/recovery to reuse `with_cached_readonly` (eliminating repeated full `redb` reloads in Phases 0/1/2) and perform replica verification, SHA-256 hashing, reads, and parallel writes completely outside the cluster lock and metadata cache write lock. Short `with_cached_mut` critical sections are held only for block allocation and committing updated replica maps (with stale-overwrite protection and preserved 0-replica safety). Keeps `zilog-fs status`, `df`, `ls`, NFS, and S3 fast even during active recovery.
- **EC-aware candidate filtering in `sync_cooperative()`**: Phase 1 now checks EC chunks against `data_shards + parity_shards` instead of `replication_factor`.

### Tests
- Added `tests/test_15_status_latency_during_sync.sh` (registered in `tests/run_all.sh` and `tests/README.md`) to enforce `zilog-fs status` and `zilog-fs df` p95 latency SLAs while a background `sync` job is actively running.

## [0.2.2] - 2026-12-24

### Fixed
- **Prevent live-block truncation in `compact_all_active_disks()` and `reclaim_orphan_blocks()` (`src/fs/cluster.rs`, `src/fs/io.rs`)**: `reclaim_orphan_blocks()` now purges any live referenced block IDs from `free_blocks` and raises `next_block` to at least `max_used + 1`; `compact_all_active_disks()` clamps tail compaction and `remote_truncate()` to `>= (max_live_block + 1) * block_size` so `empty-trash` or file overwrites can never truncate `zilog.blk` across live replicas.

## [0.2.1] - 2026-12-24

### Fixed
- **Accurate `zilog-fs df` disk usage matching `du` (`src/worker.rs`, `src/fs/cluster.rs`, `src/fs/display.rs`)**: added `blk_allocated_bytes` (`st_blocks * 512` on Unix) to `WorkerStats` and `DiskUsage` so `zilog-fs df` reports real on-disk allocated bytes instead of inflated apparent sparse sizes (`st_size`), while keeping `blk_bytes` (`st_size`) for block offset bounds validation.
- **Prevent post-compaction sparse `zilog.blk` jumps (`src/fs/mod.rs`)**: `ensure_shared_state()` now resets `allocator_high_water` on full metadata reloads when `IN_FLIGHT_UPLOADS == 0`, preventing `zilog-fs-master` from re-allocating at pre-compaction block offsets after rebalance/compaction truncates `zilog.blk`.
- **Pause master background scrub during active rebalance (`src/jobs.rs`, `src/s3.rs`)**: added `has_running_job_of_kind()` so the master's background `sync_cooperative` loop skips while a `rebalance` job is active.
- **EC chunk accounting (`src/fs/io.rs`, `src/fs/cluster.rs`)**: fixed `blocks_written` increment in `put_file_from_reader` for EC chunks, and updated `status()` to evaluate EC chunks against `data_shards` / `data_shards + parity_shards`.

### Added
- **Full `EC k+m` write coverage (`src/fs/io.rs`, `src/fs/direct.rs`, `src/fs/display.rs`)**: wired hybrid Reed-Solomon EC encoding into `put_file_shared()` (S3 single-PUT / NFS) and `put_direct` (`direct_alloc`/`direct_commit`), and enhanced `zilog-fs stat` to display `EC k+m` shard layout per chunk.

## [0.2.0] - 2026-12-24

### Fixed
- **Prevent permanent 0-replica wipe in `sync_replica_map()` (`src/fs/cluster.rs`)**: `sync_replica_map()` no longer frees blocks or clears `replica_blocks` to `[]` when zero healthy replicas are observed (e.g. during a transient read error or background compaction race). Bad replica blocks are only freed when at least one verified healthy replica exists.

### Added
- **Hybrid Reed-Solomon Erasure Coding (`EC k+m`, e.g. `EC 2+1`)** (`src/ec.rs`, `src/config.rs`, `src/metadata.rs`, `src/fs/io.rs`, `src/fs/cluster.rs`):
  - Added pure-Rust `reed-solomon-erasure = "6"` dependency and `src/ec.rs` with `encode_stripe`, `decode_stripe`, and single-loss recovery unit tests.
  - Added opt-in config fields in `zilog-fs.toml`: `ec_data_shards` (default `0` / disabled), `ec_parity_shards` (default `0`), and `ec_min_size_mb` (default `4`).
  - Added backward-compatible `#[serde(default)]` `ec: Option<EcStripe>` and `ec_shard_index` fields on `FileChunk`.
  - When enabled on `>= k + m` active disks, chunks `>= ec_min_size_mb` are stored as `k` data + `m` parity shards (1 shard per disk, `1.5×` overhead for `EC 2+1` instead of `2.0×`) with automatic degraded-read reconstruction on full reads and `read_range`. Smaller files continue using fast replication.
  - `sync_cooperative` and `rebalance_cooperative` preserve EC chunks safely without mis-treating distinct shards as identical replicas.

## [0.1.7] - 2026-12-24

### Performance
- **Coalesced hole compaction (`src/worker.rs`, `src/fs/cluster.rs`)**: added `apply_relocate_moves()` to batch consecutive descending-source / ascending-destination 4 KiB compaction moves into contiguous sequential read/write syscalls (up to 4 MiB per batch) instead of 4 syscalls per 4 KiB block, and chunked `remote_relocate_blocks` RPCs to 16,384 moves per request with live progress logs and bounded worker RAM.

## [0.1.6] - 2026-12-24

### Fixed
- **Background job log location** (`src/jobs.rs`, `src/fs/peer.rs`): `job_log_path()` now resolves to `<log_dir>/jobs/<id>.log` (e.g. `/var/log/zilog-fs/jobs/<id>.log`) using `resolve_log_dir()` instead of writing `.log` files under `/etc/zilog-fs/jobs/`.

## [0.1.5] - 2026-12-24

### Added
- **Graceful `SIGINT`/`SIGTERM` cancellation for `rebalance` & `sync`** (`src/jobs.rs`, `src/error.rs`, `src/fs/cluster.rs`, `src/main.rs`): `zilog-fs job cancel` now sets an atomic cancel flag instead of killing the process mid-operation. `stream_relocate_replica`, `rebalance_cooperative`, `sync_cooperative`, and `compact_all_active_disk_holes` stop cleanly at safe boundaries, roll back uncommitted destination blocks, and persist metadata before exiting (marking the job `cancelled` rather than `failed`).
- **Automatic pre-rebalance metadata backup** (`src/jobs.rs`, `src/fs/cluster.rs`): snapshots `zilog-fs.meta` to `<config_dir>/jobs/backups/pre-rebalance-<ts>.meta` before rebalance starts (keeping the 10 newest snapshots).
- **Test case `tests/test_13_rebalance_cancel.sh` & cleanup script `tests/clean.sh`** (`tests/run_all.sh --clean`): verifies rebalance cancel produces zero new missing blocks, creates a metadata backup, and provides one-command cleanup for all test files/folders.

## [0.1.4] - 2026-12-24

### Performance
- **Hot in-RAM cache for `/cluster/status`, `/cluster/df`, and `/cluster/ls`** (`src/s3.rs`, `src/main.rs`): switched those control endpoints from `ZilogFs::open_readonly` to `ZilogFs::with_cached_readonly`, and enabled CLI `ls` to use `/cluster/ls` against the live master (dramatically cutting CLI `ls`/`status`/`df` latency).

## [0.1.3] - 2026-12-24

### Fixed
- **Cross-process block-ID collision (`test_09_multiproc_race.sh`)**: CLI `zilog-fs put` against the live cluster config (`/etc/zilog-fs/zilog-fs.toml`) now routes through the master's single authoritative allocator (`put_direct` `/v2/alloc` + `/v2/commit`) when master is reachable, preventing separate CLI processes from colliding with in-flight NFS/S3 allocations.

### Performance
- **Fast CLI `status` and `df` via live master**: `zilog-fs status` and `zilog-fs df` now query the running master's hot in-RAM cache (`/cluster/status`, `/cluster/df`) instead of reloading `zilog-fs.meta` + replaying `.edits` on disk for every CLI call (falls back to `open_readonly` if master is unreachable).

## [0.1.2] - 2026-12-24

### Security
- **Worker API token enforcement** (`src/worker.rs`, `src/fs/mod.rs`, `src/fs/direct.rs`): all worker data and metadata routes (`/disks/<id>/meta`, `/disks/<id>/blocks/*`, and legacy paths) now require a valid `X-Zilog-Token` header when configured (`/health` remains open for liveness probes). All master/CLI/direct worker HTTP client calls automatically attach `X-Zilog-Token`.

### Added
- **Extended test suite (`tests/test_09`..`test_12`)**: multi-process write race (`CLI + S3 + NFS`), block-boundary off-by-one (`0..65537 B` + `Range`), special/Unicode/deep paths, and worker/master auth enforcement (including `/disks/<id>/meta` and `/blocks/read`).

## [0.1.1] - 2026-12-24

### Added
- **Pure-Rust `redb` + MessagePack (`rmp-serde`) metadata storage** (`src/metadata.rs`) with automatic backward-compatible migration from legacy JSON and SQLite `zilog-fs.meta`.
- **Non-blocking detached background job system** (`src/jobs.rs`) for `rebalance`, `sync`, `decom`, `decom-host`, `recom`, and `recom-host` (supports `--wait` for foreground execution), plus `zilog-fs job list|status|logs|cancel`.
- **Auto-cleanup of stale `zilog-nfs-stage-<pid>-*` directories** on `ZilogNfs::new()` startup (`src/nfs.rs`).
- **Production-grade test suite** (`tests/run_all.sh`, `tests/test_01_*.sh`..`test_08_*.sh`, `tests/bench_5gb.sh`, and `tests/README.md`).

### Fixed
- **Critical S3 vs NFS block-ID collision / silent data corruption**: routed S3 write paths (`PUT`, `CopyObject`, `CompleteMultipartUpload`, `mkdir`, `DELETE` in `src/s3.rs`) through the shared `with_cached_mut` / `put_file_shared` allocator and added `allocator_high_water` protection (`src/fs/mod.rs`).
- **Cache invalidation bug**: `with_cached_mut` no longer wipes the in-memory metadata cache and in-flight allocations on application errors (`FileNotFound`, `PermissionDenied`, etc.)—only on I/O or DB errors (`src/fs/mod.rs`).
- **NFS latency storm (`4.49s` → `0.026s`)**: switched `zilog-fs.meta` cache stamp from `(mtime, len)` to `(inode, len)` because `redb::Database::open()` updates `mtime` even on read-only opens (`src/fs/mod.rs`).
- **NFS freeze during heavy uploads**: changed `replay_edits_from_offset()` `alloc_from_sets` from O(blocks) per-block `HashSet::remove()` to O(extents) range updates (`src/metadata.rs`), and skipped redundant `catch_up_edits()` when only `mtime` changed (`src/fs/mod.rs`).

### Changed / Performance
- **Streaming rebalance & worker writes**: `stream_relocate_replica` (`src/fs/cluster.rs`) and `handle_write_blocks` (`src/worker.rs`) now stream in bounded slices (`<= 16 MiB` / `<= 4 MiB`) instead of buffering entire files in RAM.
- **Coalesced contiguous reads**: added extent run coalescing to `read_blocks_from_disk` (`src/fs/io.rs`) and `handle_read_blocks` (`src/worker.rs`).
- **Compaction optimization**: deferred internal hole compaction until after rebalance finishes, replaced O(N²) `BlockExtents::set_at` loops with batched `set_many` (`src/metadata.rs`, `src/fs/cluster.rs`), and added periodic progress logs.
- **Cooperative rebalance checkpointing**: larger responsive micro-batches (`32 moves / 256 MiB / 3s / 25ms yield`) with full metadata checkpointing every 200 moves so `.edits` stays compact.

## [0.1.0] - 2026-12-23
- Initial replicated virtual filesystem release (S3 gateway, NFSv3 server, worker nodes, SQLite metadata).
