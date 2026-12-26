# Pending Log / Backlog (Zilog-FS)

Dokumen ini berisi daftar tugas lanjutan untuk membuat **Zilog-FS** siap production skala lebih besar (multi-user / high-concurrency). Ditulis agar mudah langsung dilanjutkan oleh AI atau developer berikutnya.

## Status Saat Ini (`v0.2.19` - 2026-12-26)
- Binary aktif di `/usr/local/bin/zilog-fs` (`zilog-fs-master.service`, PID aktif setelah deploy `v0.2.19`).
- Config `/etc/zilog-fs/zilog-fs.toml`:
  - `batch_size_mb = 32` (diturunkan dari `128` untuk mencegah OOM saat burst write).
  - `balance_by_free_space = true` (prioritaskan sisa ruang kosong terbesar untuk disk beda ukuran).
- Perbaikan yang **sudah selesai** di `v0.2.18` & `v0.2.19`:
  - Batas konkurensi flush NFS (`DEFAULT_MAX_CONCURRENT_FLUSHES = 3`, env `ZILOG_NFS_MAX_CONCURRENT_FLUSHES`) di `src/nfs.rs` + test `tests/nfs_flush_concurrency.rs`.
  - Fitur opsional `balance_by_free_space: bool` di `src/config.rs`, `src/fs/cluster.rs`, `src/fs/io.rs` + test `tests/balance_by_free_space.rs`.
  - Non-blocking instant staged `rename()` di `src/nfs.rs` untuk menghilangkan timeout NFSv3 `Input/output error (5)` pada file besar.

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

---

## P1 — Ketahanan & Skala Multi-User
### 4. Reconcile / Cleanup File Staged saat Master Crash & Batas Ukuran `/var/zilog-fs/tmp/`
- **Masalah**: Write NFSv3 di-stage ke disk lokal `/var/zilog-fs/tmp/` lalu di-flush async via `schedule_flush()`. Jika master crash/reboot sebelum flush selesai, data yang masih staged hilang dan folder staging lama dibersihkan saat startup. Saat banyak writer bersamaan (mis. 200 user), staging lokal bisa memenuhi root disk.
- **Area**: `src/nfs.rs` (`ZilogNfs::new`, `write`, `schedule_flush`, `stage_dir`).
- **Target**:
  - Tambahkan batas total ukuran staging (atau backpressure / `ENOSPC` bersih sebelum root disk penuh).
  - Tambahkan metrik/log jumlah file staged & total bytes staged agar mudah dimonitor.
- **Catatan**: Jangan pernah me-flush `put_file_shared()` secara sinkron di dalam RPC `RENAME` karena akan memicu ulang timeout NFSv3 `soft,timeo=100,retrans=2`.

### 5. Streaming / Backpressure Worker HTTP Body
- **Masalah**: Pada saat OOM sebelum patch `v0.2.18`, `zilog-fs-worker.service` sempat mencapai puncak **6.6 GiB – 8.4 GiB RAM** karena menerima payload shard besar sekaligus di memori.
- **Area**: `src/worker.rs`.
- **Target**:
  - Audit endpoint `/blocks/write` di worker untuk memastikan body di-stream/dibatasi per chunk tanpa alokasi memori berlebih atau duplikasi buffer saat banyak request paralel.
  - Tambahkan test beban ringan / batas memori untuk upload paralel ke worker.

### 6. Pembersihan `dead_code` / Unused Imports Warning
- **Masalah**: `cargo build` memunculkan beberapa warning yang bisa dibersihkan:
  - `src/nfs.rs`: `CachedReadState`, `meta_stamp`, `refresh_cached_state` (dead code).
  - `src/fs/cluster.rs`: unused imports `Read`, `Seek`, `SeekFrom`, `Write`.
- **Target**: Bersihkan hanya jika memang tidak lagi dipakai, dan pastikan seluruh test tetap lulus.

---

## P2 — Operasional / Infrastruktur
### 7. Sebar Worker ke ≥ 2–3 Node Fisik
- Saat ini 3 disk (`/data/01`, `/data/02`, `/data/03`) berada di 1 mesin fisik (`zilog-cloud.zilog.zil`). Tambahkan worker di mesin terpisah supaya EC 2+1 / replikasi benar-benar tahan kegagalan node dan meningkatkan throughput I/O paralel.

### 8. Monitoring & Backup Metadata Rutin
- Pasang monitoring/alert untuk:
  - RSS RAM `zilog-fs-master` dan `zilog-fs-worker`.
  - Jumlah & ukuran file di `/var/zilog-fs/tmp/`.
  - Pesan `nfs: server 127.0.0.1 not responding` di kernel log.
- Jadwalkan backup metadata master dan uji restore berkala.

### 9. Menambah Disk Beda Ukuran (2TB & 3TB)
- Setelah disk 2TB dan 3TB ter-mount & bergabung sebagai worker disk, pantau pembagian blok dengan `balance_by_free_space = true` sudah aktif di `/etc/zilog-fs/zilog-fs.toml`.
- Verifikasi bahwa disk 2TB & 3TB menerima proporsi data lebih besar sejak awal sehingga disk 500GB tidak penuh duluan.
