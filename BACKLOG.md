# Backlog (Zilog-FS)

Dokumen ini berisi daftar tugas lanjutan untuk membuat **Zilog-FS** siap production skala lebih besar (multi-user / high-concurrency / Hive on S3). Ditulis agar mudah langsung dilanjutkan oleh AI atau developer berikutnya.

## Status Saat Ini (`v0.2.38` - 2026-12-28)
- Binary di `/root/Zilog-FS` (`v0.2.38`), deployed di `/usr/local/bin/zilog-fs`.
- Active disks (5): `/data/01`–`/data/03` (`458G` each) + `/data/04` (`1.8T`, WD20EARX) + `/data/05` (`2.7T`, OOS3000G) — total kapasitas **`5.8 TiB`**.
- Config `/etc/zilog-fs/zilog-fs.toml`:
  - `batch_size_mb = 32`, `balance_by_free_space = true`.
  - `nfs_max_stream_ram_mb = 512`, `nfs_max_concurrent_flushes = 3`, `nfs_flush_idle_secs = 30`.
  - `rebalance_max_mb_per_sec = 25` (live-reloaded tiap 2 detik).
- Perbaikan yang **sudah selesai** di `v0.2.18` – `v0.2.31`:
  - Batas konkurensi flush NFS (`DEFAULT_MAX_CONCURRENT_FLUSHES = 3`, `nfs_max_concurrent_flushes`) di `src/nfs.rs` + `src/config.rs`.
  - Fitur opsional `balance_by_free_space: bool` di `src/config.rs`, `src/fs/cluster.rs`, `src/fs/io.rs`.
  - Non-blocking instant staged `rename()` di `src/nfs.rs`.
  - **Direct chunked streaming** (`SharedStreamWriter` di `src/fs/io.rs`) untuk **NFSv3** (`src/nfs.rs`) dan **S3 Single PUT + Multipart Upload** (`src/s3.rs`) — **0 byte staging disk lokal** untuk upload sequential, async background chunk uploader, hard RAM cap (`nfs_max_stream_ram_mb`), deteksi retransmit identik, `NFS3ERR_JUKEBOX` backpressure non-stalling, batas `max_blocking_threads(32)`, serta perbaikan livelock `st.committed` & kebocoran `stage-*.bin`.
  - **HDFS-style Async / Non-Blocking Metadata Checkpoint** (`src/metadata.rs`, `src/fs/mod.rs`) + penghapusan `compact_all_active_disks()` sinkron dari jalur `commit()`/`put_file_shared()` (`src/fs/io.rs`).
  - **Configurable & Live-Reloadable `nfs_flush_idle_secs`** di `/etc/zilog-fs/zilog-fs.toml` (`src/config.rs`, `src/nfs.rs`, default `15s`).
  - **Hardlink (`NFSPROC3_LINK`) & Symlink (`NFSPROC3_SYMLINK`/`READLINK`) penuh** (`v0.2.29`) dengan shared-block refcount safety, dedup `zilog-fs du`, dan script [`scripts/dedup_hardlinks.py`](scripts/dedup_hardlinks.py).
  - **Online Lock-Free Rebalance ala HDFS Balancer** (`v0.2.30`–`v0.2.31`): 2-phase lock-free copy-then-commit, hardlink sibling safety, bandwidth throttle `rebalance_max_mb_per_sec`, Master Control API `/cluster/rebalance` (0 ms reload `redb`), `reclaim_orphan_blocks()` berbasis bitmap `Vec<u64>` (~22 MiB & <150 ms), fast-path `/cluster/join`, serta skip symlink di `status()` & `sync_cooperative()`.
  - Test suite lengkap: `tests/nfs_direct_streaming.rs`, `tests/nfs_flush_concurrency.rs`, `tests/s3_streaming.rs`, `tests/balance_by_free_space.rs`, `tests/async_metadata_checkpoint.rs`, `tests/hardlink_and_symlink.rs`, `tests/online_rebalance.rs`.

---

## P0 — Wajib Sebelum Production
### 1. Aktifkan Autentikasi & Pembatasan Jaringan
- **Masalah**: Log startup `zilog-fs-master` menunjukkan `auth=disabled`, dan port mendengarkan di `0.0.0.0:9000` (S3/S3A), `0.0.0.0:9001` (Control API), `0.0.0.0:2049` (NFSv3).
- **Area**: `src/s3.rs`, `src/config.rs`, konfigurasi firewall / systemd.
- **Target**:
  - Aktifkan auth/credential untuk S3 dan Control API di production config.
  - Dokumentasikan/terapkan pembatasan bind address atau aturan firewall/VLAN untuk port `9000`, `9001`, dan `2049`.
- **Verifikasi**: Request tanpa kredensial valid ke `:9000` dan `:9001` harus ditolak (`401`/`403`).

### 2. Per-Directory `dir_cache` dengan TTL / Selective Invalidation
- **Masalah**: Di `src/nfs.rs`, `dir_cache` di-invalidate seluruhnya setiap kali `zfs.metadata_version()` naik. Saat ada `rsync` atau banyak writer aktif, `ls -la /mnt/zilog-fs/` melambat (~2.6 detik hanya dengan 1 writer aktif) dan akan memburuk dengan puluhan/ratusan writer.
- **Area**: `src/nfs.rs` (`readdir()`, `dir_cache`, mutasi `create`/`mkdir`/`remove`/`rename`).
- **Target**:
  - Ubah invalidasi `dir_cache` menjadi **per direktori** (invalidate hanya direktori target & parent-nya) dan/atau tambahkan TTL singkat yang aman (mis. 1–2 detik) sehingga upload di `/repo/...` tidak mereset cache `/` atau `/immich-rs/...`.
- **Verifikasi**: Tambahkan test yang memastikan mutasi di subfolder A tidak mengosongkan cache direktori B, dan ukur latensi `ls` saat burst write.

### 3. Simpan & Kembalikan `mtime` Asli pada Metadata File
- **Masalah**: `src/nfs.rs` saat ini memakai `stable_default_nfstime()` (`Dec 17 00:00`) untuk file di ZilogFs. Akibatnya `rsync` tanpa `--size-only` mengira file lama (mis. `4.1 GB` installer) berbeda timestamp dan membaca ulang seluruh file via NFS (`nfs_file_read`) untuk delta-checksum.
- **Area**: `src/metadata.rs`, `src/nfs.rs` (`make_attr`, `setattr`, `attr_for_path_with_zfs`).
- **Target**:
  - Simpan `mtime` (epoch seconds/nanos) pada `FileEntry` / `DirEntry` dengan default kompatibel untuk metadata lama.
  - Dukung `setattr` `mtime` dari client NFS (`rsync -t` / `-a`).
- **Verifikasi**: Integration test yang melakukan `setattr` `mtime` lewat NFS lalu memastikan `getattr` dan `readdir` mengembalikan `mtime` yang sama setelah flush.

### 4. Hilangkan Semua `save_and_sync_peers()` Sinkron (Kesiapan Hive / Spark on S3)
- **Masalah**: Masih ada beberapa jalur mutasi (khususnya `delete` direktori di `src/fs/namespace.rs:93`, `rename` direktori di `src/fs/namespace.rs:312`, `empty_trash` di `src/fs/namespace.rs:170`, serta fallback checkpoint sinkron di `src/metadata.rs:912/961`) yang memanggil `save_and_sync_peers()` / `save_for_master()` secara sinkron di dalam write lock — menyebabkan jeda ~40–50 detik saat menulis ulang `zilog-fs.meta` (~515 MB) ke disk. Ini berisiko memicu timeout pada **Hive / Spark on S3** yang sering melakukan create/rename/delete direktori staging `_temporary/` saat commit tabel Parquet/ORC.
- **Area**: `src/fs/namespace.rs`, `src/metadata.rs`, `src/fs/mod.rs`, `src/s3.rs`.
- **Target**:
  - Tambahkan edit op inkremental untuk `DeletePrefix` / `RenamePrefix` di `zilog-fs.edits` agar `delete`/`rename` direktori dan `empty_trash` tidak pernah menulis ulang `zilog-fs.meta` secara sinkron di dalam write lock (serahkan konsolidasi ke async checkpoint `zilog-meta-ckpt`).
  - Pastikan jalur `S3 PUT` / `CompleteMultipartUpload` / `DeleteObjects` / `CopyObject` + `LIST` prefix Hive (digabung dengan P0 #2 per-directory `dir_cache`) tetap `< 50 ms` p99 tanpa jeda periodik walau metadata >500 MB.
- **Verifikasi**: Integration test simulasi commit Hive/Spark (buat banyak file di `_temporary/`, rename/move ke partisi target, hapus `_temporary/`) sambil menjalankan concurrent S3 `GET`/`LIST` dan memastikan p99 latency < 200 ms tanpa stall.

---

## P1 — Ketahanan & Skala Multi-User
### 4. Streaming / Backpressure Worker HTTP Body
- **Masalah**: Pada saat OOM sebelum patch `v0.2.18`, `zilog-fs-worker.service` sempat mencapai puncak **6.6 GiB – 8.4 GiB RAM** karena menerima payload shard besar sekaligus di memori.
- **Area**: `src/worker.rs`.
- **Target**:
  - Audit endpoint `/blocks/write` di worker untuk memastikan body di-stream/dibatasi per chunk tanpa alokasi memori berlebih atau duplikasi buffer saat banyak request paralel.
  - Tambahkan test beban ringan / batas memori untuk upload paralel ke worker.

### 5. CLI Backup & Restore Metadata Konsisten (SOP Backup Cluster = Backup Metadata + `rsync` per Disk)
- **Masalah**: Saat ini belum ada perintah CLI khusus untuk membuat snapshot backup metadata yang konsisten (baru ada backup internal otomatis `pre-rebalance-*.meta`). Untuk kebutuhan disaster recovery / migrasi server, dibutuhkan prosedur backup sederhana: backup metadata terlebih dahulu, lalu tinggal `rsync` masing-masing disk data (`/data/01`, `/data/02`, `/data/03`, dst.).
- **Area**: `src/main.rs`, `src/metadata.rs`, `src/fs/mod.rs` (atau `src/s3.rs` Control API untuk trigger online).
- **Target**:
  - Tambahkan perintah `zilog-fs meta backup --out <dir>` (dan `zilog-fs meta restore --from <dir>`) yang membuat snapshot metadata konsisten (`zilog-fs.toml`, `zilog-fs.meta` yang sudah terkonsolidasi dengan `edits`, plus file checksum SHA-256 & manifest disk ID/ukuran) secara aman tanpa perlu menghentikan layanan.
  - Dokumentasikan & dukung alur backup/restore cluster 2 langkah:
    1. **Backup metadata**: jalankan `zilog-fs meta backup --out <backup-meta-dir>`.
    2. **Sync data per disk**: `rsync` masing-masing direktori disk worker (`/data/01/zilog_fs`, `/data/02/zilog_fs`, `/data/03/zilog_fs`, dst.) secara independen ke media/server backup (bisa paralel per disk).
    3. **Restore**: pulihkan metadata + `zilog-fs.toml` dari hasil backup, cocokkan path/ID disk hasil `rsync`, lalu verifikasi integritas seluruh file dengan `zilog-fs sync --list-lost --include-corrupt`.
  - Catatan konsistensi: karena alokasi blok bersifat append/immutable selama tidak ada compaction yang menimpa blok aktif, disarankan opsi `--freeze-compact` sementara (atau menonaktifkan compaction selama jendela backup) agar `rsync` per disk tetap 100% konsisten dengan snapshot metadata yang baru dibuat.
- **Verifikasi**: Integration test yang menjalankan `meta backup` -> menyalin folder masing-masing disk via copy/`rsync` ke direktori baru (bahkan saat ada write baru setelah backup) -> restore dari backup metadata + salinan disk -> memverifikasi seluruh file sebelum backup lulus cek SHA-256 100%.

### 6. Pembersihan `dead_code` / Unused Imports Warning & CLI `zilog-fs job clean`
- **Masalah**:
  - `zilog-fs job` baru memiliki `list`, `status`, `logs`, dan `cancel` — belum ada perintah bawaan untuk membersihkan riwayat job selesai maupun auto-prune otomatis.
  - `cargo build` memunculkan beberapa warning yang bisa dibersihkan (`src/nfs.rs`: `CachedReadState`, `meta_stamp`, `refresh_cached_state`; `src/fs/cluster.rs`: unused imports `Read`, `Seek`, `SeekFrom`, `Write`, `stream_relocate_replica`; `src/fs/io.rs`: unused `HashSet`).
- **Target**:
  - Tambahkan `zilog-fs job clean [--keep N]` di `src/jobs.rs` + `src/main.rs` (selalu skip job `running` dan tidak menyentuh `backups/`), plus auto-prune bawaan (mis. simpan maksimal 50 job selesai terbaru).
  - Ekspos parameter tuning rebalance yang masih berupa konstanta internal (`rebalance_plan_batch_moves`, `rebalance_plan_batch_mb`, `rebalance_yield_ms`) ke `/etc/zilog-fs/zilog-fs.toml` dengan live-reload (mengikuti konvensi `rebalance_max_mb_per_sec` & `nfs_flush_idle_secs`).
  - Bersihkan warning `dead_code` / unused imports dan pastikan seluruh test tetap lulus.

---

## P2 — Operasional / Infrastruktur
### 7. Sebar Worker ke ≥ 2–3 Node Fisik
- Saat ini 3 disk (`/data/01`, `/data/02`, `/data/03`) berada di 1 mesin fisik (`zilog-cloud.zilog.zil`). Tambahkan worker di mesin terpisah supaya EC 2+1 / replikasi benar-benar tahan kegagalan node dan meningkatkan throughput I/O paralel.

### 8. Monitoring & Backup Metadata Rutin
- Pasang monitoring/alert untuk:
  - RSS RAM `zilog-fs-master` dan `zilog-fs-worker`.
  - Jumlah & ukuran file di `/var/zilog-fs/tmp/`.
  - Pesan `nfs: server 127.0.0.1 not responding` di kernel log.
- Jadwalkan backup metadata master (pakai `zilog-fs meta backup`) + `rsync` per disk dan uji restore berkala.

### 9. Menambah Disk Beda Ukuran (2TB & 3TB)
- Setelah disk 2TB dan 3TB ter-mount & bergabung sebagai worker disk, pantau pembagian blok dengan `balance_by_free_space = true` sudah aktif di `/etc/zilog-fs/zilog-fs.toml`.
- Verifikasi bahwa disk 2TB & 3TB menerima proporsi data lebih besar sejak awal sehingga disk 500GB tidak penuh duluan.
