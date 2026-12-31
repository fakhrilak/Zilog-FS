# Changelog

All notable changes to Zilog-FS are documented in this file.
Convention: bump the version in `Cargo.toml` (e.g. `0.1.1` → `0.1.2`) on every build/release and add an entry here.

## [0.2.39] - 2026-12-29
### Performance / Fixed
- **Hilangkan bottleneck `sync` ~70 detik/file akibat `HashSet` `free_blocks` pada `replay_edits` & `compact_tail` (`src/metadata.rs`)**:
  - `DiskAllocator::compact_tail()` kini memakai `sort_unstable()` + `dedup()` + `pop()` in-place (**0 alokasi `HashSet<u64>`**) dengan `shrink_to_fit()` hanya bila excess capacity > 65.536 elemen, menghilangkan lonjakan RAM multi-GB dan CPU spinning pada cluster dengan jutaan `free_blocks`.
  - `replay_edits_file_from_offset()` kini hanya melacak delta `added`/`removed` per disk untuk edit yang baru masuk (bukan menyalin seluruh `free_blocks` ke `HashSet` tiap kali 1 edit bertambah di `.edits`), dilengkapi range guard `[min_r, max_r]` pada `retain()` dan hanya memanggil `compact_tail()` bila ada blok yang dibebaskan (`!delta.added.is_empty()`).
- **Master Control API `/cluster/sync`, `/cluster/sync/status`, `/cluster/sync/cancel` (`src/s3.rs`, `src/main.rs`, `src/fs/cluster.rs`)**:
  - Menyelaraskan `zilog-fs sync` dengan `rebalance` (`v0.2.30`) dan `defrag` (`v0.2.35`): otomatis berjalan di dalam proses Master memakai cache RAM aktif (**0 ms reload `zilog-fs.meta`**, tanpa duplikasi RAM ~2,8 GB, tanpa replay `.edits` lintas proses, dan berbagi `IN_FLIGHT_UPLOADS`), dengan fallback lokal bila Master tidak aktif.
  - Background scrub Master (`serve_master`) kini juga mengecek `rebalance_state().running` dan `sync_state().running` (melengkapi `v0.2.17`) agar tidak pernah bentrok dengan job Master-hosted.
- **Percepatan Online Rebalance & Compaction secara aman tanpa missing block / under-replicated (`src/fs/cluster.rs`)**:
  - `rebalance_online_with_options()` kini memproses `plan_batch` (hingga 256 move / 256 MiB per scan) dalam sub-batch paralel **4 worker lock-free** (`PARALLEL_MOVES = 4`) dengan 1 short lock alokasi (Fase 2a), 1 short lock commit + verifikasi `still_matches` + hardlink sibling atomic swap + rollback penuh bila gagal/cancel (Fase 3), serta shared global bandwidth pacer (`rebalance_max_mb_per_sec`).
  - `compact_all_active_disk_holes_online()` mengganti alokasi `HashSet<u64>` + `VecDeque<u64>` per batch dengan **two-pointer scan in-place** (`front`/`back` + `drain(0..front)`) dan menambahkan extent-range pre-filter `[min_src, max_src]` pada Fase 1 & Fase 3 sehingga melewati >99,9% file non-tail dalam O(1).
- Menambahkan 3 regression test baru:
  - `incremental_edits_replay_with_large_free_blocks_stays_fast_and_exact` di `tests/async_metadata_checkpoint.rs`.
  - `parallel_subbatch_rebalance_and_two_pointer_compaction_zero_missing_zero_under_replicated` dan `master_control_api_sync_runs_in_ram_and_repairs_under_replicated_zero_missing` di `tests/online_rebalance.rs`.

## [0.2.38] - 2026-12-28
### Added
- **Online Erasure Coding (EC k+m) Shard Rebalance (`src/fs/cluster.rs`)**:
  - `rebalance_online_with_options()` kini mendukung pemindahan shard **EC `k+m`** (mis. `EC 2+1`) secara 2-fase lock-free dan throttled (`rebalance_max_mb_per_sec`), tidak lagi melewati chunk dengan `c.ec.is_some()`.
  - Fase 1 merencanakan pemindahan shard per disk (`copy_bytes = stripe.shard_size`) dengan menjaga invariant: tidak pernah menaruh 2 shard dari stripe yang sama pada disk yang sama (maupun host yang sama pada cluster multi-host).
  - Fase 2b membaca eksklusif dari `max_id` (karena tiap disk EC menyimpan shard yang berbeda) dengan validasi panjang baca penuh & throttle bandwidth live-reload.
  - Fase 3 memverifikasi metadata & extent sumber belum berubah (aman terhadap concurrent write/delete/defrag), memperbarui `replica_blocks` **dan** `ec_shard_index` secara atomik pada file utama + seluruh hardlink sibling, lalu membebaskan blok lama sekali.
- Menambahkan 2 regression test di `tests/online_rebalance.rs`:
  - `online_rebalance_moves_ec_2_1_shards_and_preserves_integrity_and_hardlinks` (ekspansi 3 → 5 disk + online compaction + hardlink + degraded read setelah disk0 dihapus).
  - `online_rebalance_ec_mid_cancel_zero_missing_blocks` (cancel di tengah jalan + resume -> `missing_files == 0`, `under_replicated_files == 0`, data 100% utuh).
### Fixed
- `ZilogFs::get()` (`read_verified_from_replicas()` di `src/fs/io.rs`) kini memanggil `read_ec_chunk()` untuk chunk EC `k+m` (sebelumnya hanya `get_to_writer()` yang memanggil jalur EC).

## [0.2.37] - 2026-12-28
### Fixed
- **Compaction EOF guard & per-disk error resilience (`src/fs/cluster.rs`, `src/worker.rs`)**:
  - `compact_all_active_disk_holes_online()` kini mengecek ukuran EOF aktual `zilog.blk` di worker (`remote_health` / `fs::metadata`) sebelum merencanakan blok ekor `src_blk`, sehingga tidak pernah gagal `UnexpectedEof` (`HTTP 500`) jika `alloc.next_block` sempat lebih besar dari EOF pasca disconnect/remount disk.
  - `remote_relocate_blocks()` kini menyertakan body pesan error asli dari worker pada HTTP non-2xx.
  - Jika 1 disk mengalami error I/O saat compaction, slot tujuan di-rollback bersih dan compaction tetap lanjut ke disk sehat lainnya tanpa membatalkan seluruh job rebalance.
- Menambahkan regression test `online_compaction_clamps_to_actual_blk_eof_without_500_or_missing_blocks` di `tests/online_rebalance.rs`.

## [0.2.36] - 2026-12-27
### Performance
- **CLI Fast-Path via Master RAM (`src/s3.rs`, `src/main.rs`)**:
  - Menambahkan endpoint read-only lock-free `/cluster/du`, `/cluster/count`, `/cluster/stat`, serta dukungan `human=1` pada `/cluster/ls` di Master Control API (`:9001`, memakai `ZilogFs::with_cached_readonly`).
  - Menghubungkan `zilog-fs du`, `zilog-fs count`, `zilog-fs stat`, dan `zilog-fs ls -H` ke `try_remote_master_get()` (dengan URL-encoding untuk path spesial & fallback `http://127.0.0.1:9001` meski tanpa `worker.toml`), menurunkan latensi `zilog-fs du -h /repo` dari **~10,5 detik → < 150 ms** tanpa reload `zilog-fs.meta` dari disk.

## [0.2.35] - 2026-12-27
### Added
- **Online Extent Defragmentation (`zilog-fs defrag`) (`src/metadata.rs`, `src/fs/cluster.rs`, `src/s3.rs`, `src/main.rs`)**:
  - Menambahkan `DiskAllocator::allocate_contiguous()` dan `ZilogFs::defrag_online_with_options()` dengan protokol **2-fase lock-free copy-on-write + verifikasi SHA-256**:
    - Memindai secara batch (hingga 128 replika / 256 MiB per scan, diurutkan dari jumlah extent terbanyak dulu) semua replika dengan `runs.len() >= min_runs` (default `16`).
    - Mengalokasikan blok contiguous baru (`1` extent `[start, len]`) di disk yang sama tanpa menyentuh blok lama, menyalin streaming 4 MiB secara **100% lock-free** dengan throttle live-reload `rebalance_max_mb_per_sec`, memverifikasi SHA-256, lalu swap pointer atomik termasuk semua hardlink sibling sebelum membebaskan blok lama (0 risiko missing block walau di-cancel di tengah jalan).
  - Menambahkan Master Control API `/cluster/defrag`, `/cluster/defrag/status`, `/cluster/defrag/cancel` dan perintah CLI `zilog-fs defrag [--wait] [--min-runs 16] [--max-mb-per-sec N]` yang terintegrasi penuh dengan `zilog-fs job list/status/cancel`.
- Integration test baru di `tests/online_defrag.rs` (2 test: defrag paralel R/W + hardlink sibling safety + collapse ke 1 extent, serta mid-cancel safety `missing_files == 0` + resume).

## [0.2.34] - 2026-12-27
### Performance / Added
- **2-Phase Lock-Free & Throttled Online Compaction (`src/fs/cluster.rs`)**:
  - Mengubah `compact_all_active_disk_holes_cooperative` → `compact_all_active_disk_holes_online` menjadi protokol **2-fase copy-then-swap tanpa menahan lock saat copy disk**:
    - Fase 1 (lock `< 5 ms`, di bawah `IN_FLIGHT_UPLOADS`): reservasi hingga `4.096` slot bebas rendah (`16 MiB`) dan catat SHA-256 pemilik immutable untuk tiap `src_blk` ekor (menjaga `src_blk` tetap aktif untuk pembaca paralel).
    - Fase 2 (**100% tanpa cluster lock**): salin blok `src_blk -> dst_blk` pada worker tanpa truncate, dibatasi oleh `rebalance_max_mb_per_sec` (live-reloaded).
    - Fase 3 (lock `< 5 ms`): verifikasi SHA-256 pemilik tidak berubah (mencegah race bila file dihapus & blok dialokasi ulang saat Fase 2), swap pointer atomik termasuk semua hardlink sibling, simpan lewat incremental edit log (`save_file_and_sync_peers`, tanpa dump `redb` penuh per batch), lalu `compact_tail` & truncate `zilog.blk`.
  - Sekarang `zilog-fs rebalance` (dengan compaction penuh, **tanpa perlu `--no-compact`**) aman dijalankan secara paralel bersama `rsync`, NFSv3, maupun S3 tanpa berdampak ke user.
- Menambahkan regression test `online_rebalance_with_compaction_parallel_rw_no_stall_and_shrinks_blk` dan `online_compaction_mid_cancel_leaves_zero_missing_blocks` di `tests/online_rebalance.rs`.

## [0.2.33] - 2026-12-27
### Performance
- **Batch planning untuk Online Rebalance (`src/fs/cluster.rs`)**:
  - Fase 1 (`with_cached_readonly`) kini mengumpulkan hingga **128 kandidat / 256 MiB per 1× scan metadata** (diurutkan dari terbesar dulu dan menghitung simulasi `load` secara inkremental), menggantikan scan penuh `metadata.files` pada setiap 1 file.
  - Menurunkan `YIELD_MS` antar move dari `15 ms` → `2 ms` (throttle `rebalance_max_mb_per_sec` tetap menjaga bandwidth).
  - Mempercepat rebalance file kecil (~1 MiB) pada cluster >145k file hingga **~10× lebih cepat** sambil tetap mempertahankan re-verifikasi `still_matches` + hardlink sibling safety pada Fase 3 (0 risiko error/missing block).

## [0.2.32] - 2026-12-27
### Performance / Fixed
- **Optimasi ukuran `zilog-fs.meta` & hilangkan double-write checkpoint di `/` SSD (`src/metadata.rs`, `src/fs/mod.rs`)**:
  - `DiskAllocator::allocate()` kini mengurutkan block ID hasil alokasi secara ascending (`sort_unstable`) sehingga blok yang dipakai ulang dari `free_blocks` terkompresi menjadi 1 extent run-length `[start, len]` (bukan ribuan entry `[id, 1]` karena `pop()` mundur) sekaligus menjaga I/O disk worker tetap sequential.
  - Menambahkan `ClusterMetadata::write_redb_to_path()` yang menulis database `redb` **langsung** ke `.meta.ckpt.tmp` / `.meta.tmp` (menghilangkan double-copy via `/tmp` + lonjakan RAM `Vec<u8>` sebesar ukuran DB) sambil mengurutkan & menduplikasi-dedup `alloc.free_blocks` pada snapshot off-lock agar ratusan ribu–jutaan blok bebas dari `rebalance` terkompresi jadi beberapa KB.
  - `save_and_sync_peers()` kini memakai `save_for_master_to_disk()` saat `peers` kosong (tanpa membaca ulang file DB ke RAM).
- Menambahkan regression test `allocator_reuses_freed_blocks_ascending_and_redb_checkpoint_compacts_free_blocks` di `tests/async_metadata_checkpoint.rs`.

## [0.2.31] - 2026-12-27
### Fixed / Performance
- **Hilangkan stall NFSv3 (`Input/output error (5)`) saat awal `rebalance` (`src/fs/cluster.rs`, `src/fs/io.rs`, `src/s3.rs`)**:
  - Menghapus pemanggilan sinkron `reclaim_orphan_blocks()`, `compact_all_active_disks()`, dan `save_and_sync_peers()` (dump `redb` 539 MB) dari dalam `with_cached_mut` di awal `rebalance_online_with_options` yang sebelumnya memblokir semua `stat`/`ls`/`rsync` NFSv3 hingga timeout 30 detik.
  - Mengubah `reclaim_orphan_blocks()` (`src/fs/io.rs`) dari `HashSet<u64>` (ratusan juta entry, >4 GiB RAM & beberapa menit CPU pada 700 GiB disk) menjadi **bitmap `Vec<u64>`** (~22 MiB & <150 ms).
  - Menambahkan fast-path lock-free pada `/cluster/join` (`src/s3.rs`) untuk worker yang sudah `active` dengan endpoint & description identik (tanpa membuka/reload `redb` 539 MB atau menulis ulang `zilog-fs.toml`).
- **Symlink tidak lagi dihitung sebagai `missing/0-replica` (`src/fs/cluster.rs`)**:
  - `status()` dan `sync_cooperative()` kini melewati `entry.symlink_target.is_some()` sehingga symlink tidak lagi dilaporkan sebagai `missing/0-replica` maupun dicek ulang sebagai `UNRECOVERABLE` setiap `rebalance`/`sync`.
- Menambahkan regression test `symlinks_are_not_counted_as_missing_and_rebalance_startup_never_blocks_reads` di `tests/online_rebalance.rs`.

## [0.2.30] - 2026-12-27
### Performance / Added / Fixed
- **Online Lock-Free Rebalance ala HDFS Balancer (`src/fs/cluster.rs`, `src/config.rs`, `src/s3.rs`, `src/main.rs`)**:
  - Mengubah `rebalance_online_with_options` / `rebalance_cooperative_with_options` menjadi protokol **2-fase lock-free copy-then-commit**:
    - Fase 1 (lock `< 5 ms` dari cache RAM): pilih kandidat & alokasikan blok tujuan di bawah `IN_FLIGHT_UPLOADS`.
    - Fase 2 (**tanpa cluster lock sama sekali**): stream-copy 4 MiB + verifikasi SHA-256 + **bandwidth throttle** (`rebalance_max_mb_per_sec` di `zilog-fs.toml`, live-reloaded tiap 2 detik tanpa restart, atau `--max-mb-per-sec` / `ZILOG_REBALANCE_MAX_MB_PER_SEC`).
    - Fase 3 (lock `< 5 ms`): verifikasi file tidak berubah/dihapus selama copy (aman bila `rsync` menimpa/menghapus file secara paralel), swap pointer replika atomik, dan bebaskan blok lama.
  - **Hardlink-aware rebalance**: deduplikasi hitungan beban `load` per `hardlink_id` dan memperbarui **semua sibling hardlink** secara atomik sebelum `free_extents` (mencegah dangling block pada file hardlink seperti `/repo/clouderaruntimerepo`).
  - **Master Control API (`/cluster/rebalance`, `/cluster/rebalance/status`, `/cluster/rebalance/cancel`)**: `zilog-fs rebalance` otomatis berjalan di dalam proses Master menggunakan cache metadata di RAM (**0 ms reload `zilog-fs.meta`**) dengan fallback lokal bila Master tidak aktif, tetap terintegrasi penuh dengan `zilog-fs job list/log/cancel`.
  - `compact_all_active_disk_holes_cooperative` kini juga menggunakan `with_cached_mut` (tanpa reload penuh `zilog-fs.meta` per batch).
- Integration test baru di `tests/online_rebalance.rs` (3 test: rebalance paralel dengan concurrent write/overwrite tanpa stall & korupsi, hardlink sibling & dedup safety saat rebalance + delete, serta bandwidth throttle dari `rebalance_max_mb_per_sec`).

## [0.2.29] - 2026-12-26
### Added
- **Dukungan Hardlink (`NFSPROC3_LINK`) & Symlink (`NFSPROC3_SYMLINK` / `READLINK`) penuh untuk OpenShift/`oc-mirror` & `rsync -H`** (`vendor/nfsserve`, `src/metadata.rs`, `src/fs/namespace.rs`, `src/fs/io.rs`, `src/fs/display.rs`, `src/nfs.rs`):
  - Mengaktifkan `NFSPROC3_LINK` dan flag `FSF_LINK` di `vendor/nfsserve`, serta mengimplementasikan `link()`, `symlink()`, dan `readlink()` di `ZilogNfs`.
  - Menambahkan field backwards-compatible `hardlink_id: Option<u64>` dan `symlink_target: Option<String>` di `FileEntry` (100% kompatibel dengan `zilog-fs.meta` `redb`/MessagePack lama saat restart/reboot).
  - Hardlink berbagi blok/chunk fisik yang sama (**0 byte disk tambahan di worker**), memakai `fileid` (inode) & `nlink` yang sama (di-cache O(1) per versi metadata agar performa `ls`/`getattr` tetap cepat), dan aman saat delete/rename/overwrite (*copy-on-write*, blok hanya dibebaskan saat link terakhir dihapus).
  - `zilog-fs du` / `count_under` kini menduplikasi-dedup ukuran file hardlink (dihitung 1× seperti `du` di ext4).
- Integration test baru di `tests/hardlink_and_symlink.rs` (4 test: hardlink lintas direktori & reboot/delete safety, copy-on-write overwrite, symlink/readlink 0-block & reboot, serta backwards-compatibility MessagePack 9-field lama).

## [0.2.28] - 2026-12-26
### Performance / Fixed
- **HDFS-Style Async / Non-Blocking Metadata Checkpoint (`src/metadata.rs`, `src/fs/mod.rs`)**:
  - Saat `<config>.edits` mencapai ambang `EDIT_CHECKPOINT_BYTES` (32 MiB, override `ZILOG_EDIT_CHECKPOINT_BYTES`), master tidak lagi men-serialize dan menulis snapshot metadata penuh secara sinkron di dalam write lock `with_cached_mut`.
  - Sekarang `append_edit_for_master()` merotasi `<config>.edits` → `<config>.edits.ckpt` secara atomik, mengambil snapshot clone memori di versi yang persis sama, lalu menulis `<config>.meta.ckpt.tmp` di background thread (`zilog-meta-ckpt`) **tanpa menahan lock**. Lock hanya diambil `< 1 ms` pada akhir swap atomik (`finish_async_checkpoint`) dan memperbarui `state.stamp.1` secara in-place sehingga `with_cached_readonly()` tidak pernah terblokir maupun memicu reload penuh.
  - Crash-safe: `load_for_master()` me-replay `<config>.edits.ckpt` secara idempoten (skip `version <= self.version`) sebelum `<config>.edits`.
- **Hapus `compact_all_active_disks()` sinkron dari jalur `commit()` / `put_file_shared()` / `put()` (`src/fs/io.rs`)**:
  - Overwrite file saat upload/sync tidak lagi memindai seluruh metadata & mengirim HTTP truncate ke worker di dalam write lock; compaction tetap berjalan kooperatif lewat `rebalance` / `sync`.
- **Configurable & Live-Reloadable `nfs_flush_idle_secs` (`src/config.rs`, `src/nfs.rs`)**:
  - Menambahkan opsi `nfs_flush_idle_secs` di `/etc/zilog-fs/zilog-fs.toml` (default dinaikkan dari `3s` ke `15s`; override env `ZILOG_NFS_FLUSH_IDLE_SECS`; live-reload otomatis setiap 2 detik tanpa perlu rebuild maupun restart; `rename()` tetap flush cepat `100 ms`).
  - Mencegah jeda sesaat (>3 detik) di tengah transfer file besar `rsync` memicu commit prematur dan fallback hydrate ke disk lokal (`stage-*.bin`) yang sebelumnya menyebabkan NFS timeout 30 detik.
- Integration test baru di `tests/async_metadata_checkpoint.rs` (3 test) dan `tests/nfs_direct_streaming.rs` (`mid_stream_pause_respects_nfs_flush_idle_secs_without_local_stage` + live reload `nfs_flush_idle_secs`).

## [0.2.27] - 2026-12-26
### Fixed
- **Menghilangkan livelock `NFS3ERR_JUKEBOX` permanen (`rsync blocked for more than 122 seconds` di `nfs_wb_all`)** (`src/nfs.rs`):
  - Sebelumnya jika RPC `WRITE` baru masuk saat `schedule_flush` sedang men-commit `StreamState`, `write()` menaikkan `cur.seq` sehingga saat `commit()` selesai, `st.committed = true` terset namun pengecekan `cur.seq == seq` gagal dan entry tidak dihapus dari `self.staged`. Akibatnya seluruh `WRITE` berikutnya pada file tersebut terus mengembalikan `NFS3ERR_JUKEBOX` selamanya.
  - Sekarang begitu `StreamState` berhasil di-commit, entry selalu dihapus dari `self.staged` berdasarkan identitas pointer `Arc::ptr_eq` sehingga retry `WRITE` berikutnya langsung membuka file baru yang sudah ter-commit dengan bersih.

## [0.2.26] - 2026-12-26
### Performance
- **Menghilangkan drop kecepatan ke KB/s akibat backoff `NFS3ERR_JUKEBOX` (5 detik) pada streaming NFSv3** (`src/nfs.rs`):
  - Sebelumnya `write()` hanya menunggu `250ms` sebelum mengembalikan `NFS3ERR_JUKEBOX` saat 2 chunk antre penuh, yang memicu penalty backoff 5–30 detik di kernel NFS Linux (`rpciod`) dan dapat memblokir paket penutup *hole* di chunk terdepan.
  - Sekarang: (1) paket pada chunk terdepan (`rel < chunk_bytes`) **tidak pernah** diblokir oleh `over_pending`/`over_global_ram` agar *hole* out-of-order selalu segera tertutup dan drain lancar, (2) antrean per-file & window diperluas dari `2` ke `4` chunk (tetap dibatasi keras oleh `nfs_max_stream_ram_mb`), dan (3) waktu tunggu `uploader_done` sebelum `JUKEBOX` dinaikkan dari `250ms` ke `3000ms` (masih jauh di bawah timeout `timeo=100` = 10 detik).

## [0.2.25] - 2026-12-26
### Performance / Fixed
- **S3 Single `PUT` & Multipart Upload kini streaming langsung lewat `SharedStreamWriter` (`src/s3.rs`)**:
  - **Single `PUT`**: tidak lagi memuat seluruh body HTTP ke RAM (`read_to_end`) atau menahan `lock_cluster` selama upload; kini di-stream per chunk (`batch_size_mb`) langsung ke disk/worker (**0 byte disk lokal**, maks 1 chunk di RAM, dan auto-rollback blok jika client putus / `IncompleteBody`).
  - **Multipart Upload (`CompleteMultipartUpload`)**: tidak lagi menyalin ulang semua part menjadi `assembled.bin` (menghemat 50% disk & menghilangkan copy lokal ganda); tiap `part_*` langsung di-stream ke `SharedStreamWriter` lalu langsung dihapus satu per satu.
  - Direktori staging multipart kini mengikuti `tmp_dir` dari `zilog-fs.toml` (bukan hardcode `/tmp`) dan membersihkan folder `mpu-<dead_pid>-*` yang tertinggal saat startup `serve_master()`.
- Integration test baru di `tests/s3_streaming.rs` (`s3_single_put_streams_multi_chunk_with_zero_tmp_files`, `s3_multipart_complete_streams_without_assembled_bin_and_cleans_up`, `s3_single_put_incomplete_body_rolls_back_cleanly`).

## [0.2.24] - 2026-12-26
### Fixed
- **Menghilangkan race condition `write()` vs `schedule_flush()` commit yang mengembalikan `NFS3ERR_IO` diam-diam (`close failed: Input/output error (5)`)** (`src/nfs.rs`):
  - Sebelumnya saat `rsync` mengalami jeda >2 detik lalu `WRITE` baru masuk bersamaan dengan task `schedule_flush` yang sedang men-commit & menghapus entry dari `self.staged`, `write()` belum menaikkan `seq` sebelum menunggu lock `state_arc`, sehingga setelah commit selesai `guard.get_mut(&vpath)` bernilai `None` dan langsung mengembalikan `NFS3ERR_IO`.
  - Sekarang `write()` menaikkan `s.seq` secara atomik *sebelum* operasi async agar flush yang sedang berjalan membatalkan penghapusan; jika entry sudah telanjur ter-commit, `write()` mengembalikan `NFS3ERR_JUKEBOX` (retryable) alih-alih `NFS3ERR_IO`, dan idle debounce `write()` dinaikkan dari `2s` ke `3s`.
- Menambahkan test regresi `write_racing_with_flush_commit_never_returns_eio` di `tests/nfs_direct_streaming.rs`.

## [0.2.23] - 2026-12-26
### Fixed
- **Deteksi retransmit RPC `WRITE` identik di NFSv3 agar tidak memicu `spill_stream_to_local` multi-GB dan timeout `close failed: Input/output error (5)`** (`src/nfs.rs`):
  - Saat client NFSv3 melakukan retransmisi `WRITE` dengan offset `< queued_bytes` pada upload file besar (mis. `4.34 GB` via `rsync`), sebelumnya kode langsung menjalankan `spill_stream_to_local` yang menarik balik seluruh data ter-stream ke disk lokal `/var/zilog-fs/tmp/stage-*.bin` (>10 detik → timeout NFSv3 → `EIO` saat `close()`).
  - Menambahkan `is_identical_stream_retransmit()` untuk memverifikasi isi byte pada offset tersebut; jika identik dengan data yang sudah masuk di stream/chunk, RPC langsung dikembalikan `Ok` (~1 ms) tanpa spill ke disk lokal. Hanya overwrite yang benar-benar berbeda yang melakukan spill.
- Menambahkan test `duplicate_retransmitted_write_below_queued_offset_does_not_spill` di `tests/nfs_direct_streaming.rs`.

## [0.2.22] - 2026-12-26
### Fixed
- **Hard RAM cap + `NFS3ERR_JUKEBOX` backpressure + batas blocking thread pool untuk mencegah OOM & freeze OS saat burst NFS** (`src/nfs.rs`):
  - Sebelumnya batas `nfs_max_stream_ram_mb` hanya memberi jeda `50ms` lalu tetap mengalokasikan `st.buf` / `pending_chunks`, sehingga burst write paralel (mis. `rsync` + `ffmpeg`) dapat menumpuk hingga >11 GB RAM dan ratusan thread blocking (load average >100).
  - Sekarang `write()` menegakkan **hard cap**: total RAM global `<= nfs_max_stream_ram_mb`, antrean `pending_chunks <= 2` per file, dan jendela `st.buf <= 2 * chunk_bytes`. Jika penuh, menunggu maksimal `250ms` lalu mengembalikan `NFS3ERR_JUKEBOX` (RFC 1813) agar client NFS Linux melakukan retry otomatis tanpa `EIO`, tanpa timeout, dan tanpa kebocoran RAM.
  - Membatasi `max_blocking_threads(32)` pada runtime Tokio di `serve_nfs()` (sebelumnya default 512) agar burst I/O tidak pernah memicu lonjakan thread OS.
- Menambahkan test `wide_out_of_order_jump_returns_jukebox_instead_of_growing_ram` di `tests/nfs_direct_streaming.rs`.

## [0.2.21] - 2026-12-26
### Fixed
- **Non-blocking async chunk uploader pada NFSv3 `WRITE` untuk mencegah timeout `nfs: server 127.0.0.1 not responding, timed out`** (`src/nfs.rs`):
  - Sebelumnya `write()` menunggu `writer.write_chunk()` secara sinkron di dalam RPC `WRITE` sambil memegang mutex per-file, sehingga burst write paralel (`rsync` file besar ~273 MB+) dapat memicu timeout NFSv3 `soft,timeo=100,retrans=2` dan error `close failed: Input/output error (5)`.
  - Sekarang `write()` hanya mengantrekan chunk penuh ke `pending_chunks` dan langsung mengembalikan RPC dalam `< 1 ms`, sementara task background `spawn_chunk_uploader()` mengirim chunk secara berurutan ke worker melalui `flush_sem`. `read()` juga mendukung pembacaan lintas 3 region (sudah di-upload, in-flight/pending di RAM, dan tail buffer).

### Added
- **Pengaturan buffer & konkurensi NFS langsung di `zilog-fs.toml`** (`src/config.rs`, `src/nfs.rs`):
  - Menambahkan opsi `nfs_max_stream_ram_mb` (default `512` MiB; dapat di-override env `ZILOG_NFS_MAX_STREAM_RAM_MB`) dan `nfs_max_concurrent_flushes` (default `3`; dapat di-override env `ZILOG_NFS_MAX_CONCURRENT_FLUSHES`).

## [0.2.20] - 2026-12-26
### Added
- **Direct chunked streaming NFSv3 writes ke cluster disk/worker tanpa staging full-file di disk lokal** (`src/fs/io.rs`, `src/nfs.rs`):
  - Menambahkan `SharedStreamWriter` di `src/fs/io.rs` untuk meng-upload file secara streaming per chunk (`batch_size_mb`, mendukung EC maupun replikasi) tanpa menahan metadata write lock saat I/O disk/network berjalan, lengkap dengan `read_uploaded_range()`, `spill_to_writer()`, `commit()`, dan auto-rollback blok pada `Drop` jika stream dibatalkan.
  - Mengubah `ZilogNfs` (`src/nfs.rs`) agar `create()`, `write()` file baru/kosong, dan `setattr(size = 0)` menampung data di buffer RAM dinamis (tumbuh sesuai ukuran data, maksimal 1 chunk) dengan `IntervalSet` untuk menggabungkan RPC `WRITE` paralel/out-of-order dari client NFS Linux, lalu langsung men-stream setiap chunk penuh ke worker melalui `flush_sem` tanpa membuat file `stage-*.bin` di `/var/zilog-fs/tmp`.
  - Menambahkan batas total RAM buffer streaming global (`DEFAULT_MAX_STREAM_RAM_MB = 256`, bisa diatur via env `ZILOG_NFS_MAX_STREAM_RAM_MB`) dengan backpressure ringan & early chunk flush (4 MiB) saat tekanan memori agar burst ribuan file tidak memicu OOM atau freeze OS.
  - Fallback otomatis ke file lokal sementara hanya dipakai saat memodifikasi file lama non-kosong di tempat atau *random-offset overwrite* / *shrink truncate* di bawah offset yang sudah ter-stream, dan langsung dibersihkan setelah flush selesai.
- Integration test baru di `tests/nfs_direct_streaming.rs`:
  - `direct_streaming_multi_chunk_uses_zero_local_stage_files` (upload 3.5 MiB multi-chunk dengan RPC out-of-order, baca lintas batas chunk+RAM sebelum commit, rename non-blocking, dan 0 file di `tmp_dir`).
  - `random_overwrite_below_streamed_offset_spills_safely_and_cleans_up`.
  - `truncate_existing_to_zero_then_write_streams_without_local_stage`.
  - `removed_in_flight_stream_reclaims_cluster_blocks_and_leaves_zero_stage_files`.
  - `read_latency_stays_fast_during_concurrent_multi_chunk_streaming`.

### Fixed
- **Perbaikan kebocoran file `stage-*.bin` di `/var/zilog-fs/tmp` pada path fallback staging** (`src/nfs.rs`):
  - Memperbaiki race condition di `write()` (menghapus file duplikat yang kalah race `staged.entry(...)` dan menghapus `.create(true)` agar write telat tidak membuat ulang file yang sudah di-flush).
  - Menghapus `old.temp_path` saat `create()` menimpa entry yang masih staged.
  - Menambahkan logging error dan retry exponential backoff (maks 5 kali) di `schedule_flush_with_delay()` agar kegagalan flush sementara tidak meninggalkan file staged secara diam-diam.
  - Mempercepat delay flush pasca-`rename()` dari `2000ms` menjadi `100ms` (tetap non-blocking & dibatasi `flush_sem`).
- Test regresi `concurrent_writes_and_recreate_leave_no_orphan_stage_files` di `tests/nfs_flush_concurrency.rs`.

## [0.2.19] - 2026-12-26
### Fixed
- **Non-blocking instant staged `rename()` di NFSv3 untuk mencegah `Input/output error (5)` timeout** (`src/nfs.rs`):
  - Sebelumnya `rename()` menunggu `flush_sem` dan `ZilogFs::put_file_shared()` secara sinkron sehingga file besar (mis. `4.33 GB` saat `rsync`) memicu timeout NFSv3 `soft,timeo=100,retrans=2` (~30 detik) dan ikut memblokir `rename()` file kecil di belakangnya.
  - Sekarang jika `src` masih ada di `self.staged`, `rename()` langsung memindahkan entri `src -> dst` di memori (< 1 ms), memperbarui inode table, lalu menjadwalkan flush background melalui `schedule_flush()` (tetap dibatasi oleh `flush_sem`).
- Memperbarui test `concurrent_rename_flushes_and_reads_stay_consistent` di `tests/nfs_flush_concurrency.rs` untuk memverifikasi pembacaan instan pasca-rename dan persistensi background flush.

## [0.2.18] - 2026-12-26
### Added
- **Optional `balance_by_free_space` disk placement mode** (`src/config.rs`, `src/fs/cluster.rs`, `src/fs/io.rs`):
  - Menambahkan flag config `balance_by_free_space: bool` (default `false` agar perilaku lama tetap terjaga).
  - Saat diaktifkan (`balance_by_free_space = true`), `select_target_disks_with_load()` mengurutkan kandidat disk berdasarkan host berbeda → sisa ruang kosong terbesar (dikurangi `extra_load * block_size` untuk upload multi-chunk) → fallback ke jumlah block terendah bila free space belum diketahui.
  - Menggunakan ulang cache `peek_cached_remote_health()` untuk disk remote dan `stat_fs_bytes()` untuk disk lokal tanpa request HTTP tambahan.
- Integration test baru di `tests/balance_by_free_space.rs` (`config_defaults_false_and_round_trips_true`, `free_space_mode_prefers_larger_free_disks_for_mixed_sizes`, `free_space_mode_falls_back_when_some_disks_are_unknown`, `free_space_mode_converges_mixed_disks_together`).

### Fixed
- **Batasi konkurensi flush upload NFS untuk mencegah OOM saat burst write (`rsync`)** (`src/nfs.rs`):
  - Menambahkan `tokio::sync::Semaphore` dengan default `DEFAULT_MAX_CONCURRENT_FLUSHES = 3` (bisa diatur via env `ZILOG_NFS_MAX_CONCURRENT_FLUSHES`, minimal `1`) pada `schedule_flush()` dan `rename()` sebelum memanggil `ZilogFs::put_file_shared()`.
  - Melakukan re-check `seq` setelah permit diperoleh agar file yang sudah di-overwrite/rename tidak ter-flush ganda.
  - Operasi `read()`, `lookup()`, `getattr()`, dan `readdir()` tidak menggunakan semaphore ini sehingga streaming video (`immich-rust` / `ffmpeg`) tetap responsif.
- Integration test baru di `tests/nfs_flush_concurrency.rs` (`default_and_clamped_flush_permits`, `concurrent_rename_flushes_and_reads_stay_consistent`, `debounced_write_flushes_cleanly_and_returns_permit`).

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
