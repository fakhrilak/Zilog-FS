# zilog-FS

**zilog-FS** adalah distributed block-storage virtual filesystem berbasis Rust dengan arsitektur **Master–Worker**, replikasi lintas node/disk yang dapat dikonfigurasi, **chunk striping** (default `128 MiB`), **Active-Passive Master HA (VIP Failover)**, serta dukungan protokol **S3 / S3A** dan **NFSv3**.

---

## 1. Arsitektur & Port Default

- **Master (`zilog-fs master`)**
  - Menyimpan metadata cluster terpusat di SQLite (`/etc/zilog-fs/zilog-fs.meta`) + append-only edit log (`/etc/zilog-fs/zilog-fs.edits`), konfigurasi di `/etc/zilog-fs/zilog-fs.toml`, dan log sync/rebalance di `/var/zilog-fs/zilog-fs.sync.log`.
  - Mengelola penempatan chunk, replikasi lintas host (jika multi-node, replika diletakkan di host berbeda; jika single-node, diletakkan di disk berbeda), auto-heal/scrub periodik ala HDFS (setiap 60 detik, cooperative micro-batch lock agar tidak memblokir NFS/S3/CLI), serta replikasi metadata **Active-Passive** ke Standby Master peer.
  - Pada mode HA (`vip` aktif), hanya **Active Master** (pemegang VIP) yang menerima operasi tulis & mutasi cluster; **Passive/Standby Master** menerima replikasi metadata secara otomatis dan akan langsung mengambil alih VIP jika Active Master mati.
  - Port default:
    - **`9000`**: S3 / S3A HTTP Gateway
    - **`9001`**: Master Control API (`/cluster/join`, `/cluster/state`, `/cluster/sync-meta`, `/cluster/binary`, `/cluster/evict-self`)
    - **`2049`**: NFSv3 TCP Server
- **Worker (`zilog-fs worker`)**
  - Menyimpan blok data mentah (`zilog.blk`) pada masing-masing direktori disk yang dikonfigurasi.
  - Tidak menyimpan file asli secara langsung di filesystem host, melainkan dalam block storage terkelola.
  - Port default:
    - **`7001`**: Worker Storage HTTP API (`/disks/<disk-id>/...`)

---

## 2. Build & Instalasi Binary

```bash
cd /root/zilog-fs
cargo build --release
cp target/release/zilog-fs /usr/local/bin/zilog-fs
```

Opsional, export path config agar tidak perlu menulis `--config` berulang kali:
```bash
export ZILOG_FS_CONFIG=/etc/zilog-fs/zilog-fs.toml
```
*(Default config sudah mengarah ke `/etc/zilog-fs/zilog-fs.toml`.)*

---

## 3. Setup Cluster (Master, Worker, & Active-Passive HA)

### A. Inisialisasi Master Pertama (contoh Node 1: `192.168.100.21`)

1. Inisialisasi cluster tanpa disk lokal (disk akan bergabung melalui service worker):
   ```bash
   zilog-fs init --config /etc/zilog-fs/zilog-fs.toml --replication 2 --min-replication 1
   ```
2. Install dan jalankan systemd service Master:
   ```bash
   zilog-fs install-service master --service-config /etc/zilog-fs/zilog-fs.toml
   systemctl daemon-reload
   systemctl enable --now zilog-fs-master.service
   ```
3. Ambil cluster join token:
   ```bash
   zilog-fs token
   ```

### B. Setup Worker (di Node 1 maupun Node 2, dst.)

1. Buat konfigurasi worker (`/etc/zilog-fs/worker.toml`). Gunakan `--clean` jika ingin mengosongkan `zilog.blk`/`zilog.meta` lama saat join:
   ```bash
   zilog-fs worker-init \
     --worker-config /etc/zilog-fs/worker.toml \
     --listen 0.0.0.0:7001 \
     --advertise http://192.168.100.21:7001 \
     --master http://192.168.100.21:9001 \
     --token <CLUSTER_TOKEN> \
     --clean \
     --disk /data/01/zilog_fs \
     --disk /data/02/zilog_fs \
     --disk /data/03/zilog_fs
   ```
   *(ID disk otomatis dibuat acak seperti `d-b2f27167`, dengan deskripsi `<hostname>:<path>`.)*
2. Install dan jalankan systemd service Worker *(pastikan `--advertise` memakai IP node worker tersebut)*:
   ```bash
   zilog-fs install-service worker --service-config /etc/zilog-fs/worker.toml
   systemctl daemon-reload
   systemctl enable --now zilog-fs-worker.service
   # Jika worker.toml diubah saat service sudah berjalan, lakukan restart:
   systemctl restart zilog-fs-worker.service
   ```
3. Verifikasi disk sudah tergabung:
   ```bash
   zilog-fs df
   ```

### C. Menambahkan Standby / Passive Master Kedua (contoh Node 2: `192.168.100.22`)

1. Join sebagai Standby/Passive Master baru dari Active Master existing:
   ```bash
   zilog-fs master-join --peer http://192.168.100.21:9001 --token <CLUSTER_TOKEN>
   ```
   *(Master yang baru join otomatis diset sebagai **Passive/Standby** dengan `vip_priority` lebih rendah dari Active Master agar tidak langsung merebut VIP saat join.)*
2. Install dan jalankan service Master di Node 2:
   ```bash
   zilog-fs install-service master --service-config /etc/zilog-fs/zilog-fs.toml
   systemctl daemon-reload
   systemctl enable --now zilog-fs-master.service
   ```
3. Pastikan kedua Master saling terdaftar sebagai peer:
   ```bash
   zilog-fs peer ls
   # Jika perlu menambah/menghapus peer secara manual:
   zilog-fs peer add http://192.168.100.22:9001
   zilog-fs peer rm http://192.168.100.22:9001
   ```
4. **Perilaku Active-Passive Failover:**
   - Semua perintah mutasi CLI (`put`, `rm`, `decom`, `rm-host`, `sync`, `rebalance`, dll.) hanya diizinkan di **Active Master** (pemegang VIP); jika dijalankan di Passive Master akan otomatis ditolak agar tidak terjadi split-brain.
   - Jika Active Master mati, Passive Master otomatis mengambil alih VIP dan menjadi Active Master.
   - Arahkan worker (`--master http://<VIP>:9001`), client NFS, dan client S3/S3A ke alamat **VIP** (`192.168.100.20`).

---

## 4. Konfigurasi (`/etc/zilog-fs/zilog-fs.toml`)

Parameter penting di `zilog-fs.toml`:
```toml
replication_factor = 2      # Jumlah replika target per chunk/file
min_replication = 1         # Minimal disk aktif agar cluster tetap hidup
block_size = 4096           # Ukuran blok internal (bytes)
batch_size_mb = 128         # Ukuran chunk striping (MiB, default 128 MiB seperti HDFS)
offline_grace_secs = 300    # Waktu tunggu (detik) sebelum blok disk mati dipindah/re-replicate
cluster_token = "..."
peers = ["http://192.168.100.22:9001"]

# Built-in Active-Passive VIP HA (tanpa aplikasi pihak ke-3 seperti Keepalived/HAProxy)
vip = "192.168.100.20/24"   # IP virtual kosong di subnet yang sama
vip_interface = "eth0"      # Interface jaringan Master
vip_priority = 100          # Active/Primary = 100, Standby/Passive = 80 (otomatis saat master-join)
```

*(Jika memakai `vip`, disarankan menambahkan `ExecStopPost=-/sbin/ip addr del 192.168.100.20/24 dev eth0` di `[Service]` pada `/etc/systemd/system/zilog-fs-master.service` agar VIP langsung dilepas saat service Master di-stop.)*

---

## 5. Operasional CLI Harian

### Upload, Download, & Direktori
```bash
# Buat direktori virtual
zilog-fs mkdir /data1

# Upload file (mendukung '/' atau '<dir>/' untuk mempertahankan nama file asli)
zilog-fs put /tmp/bigtest_750m.bin /
zilog-fs put /tmp/file.txt /data1/nama_baru.txt

# Download file
zilog-fs get /bigtest_750m.bin /tmp/out.bin

# Cetak isi file ke stdout
zilog-fs cat /data1/nama_baru.txt

# List direktori
zilog-fs ls /
zilog-fs ls -l /        # Detail ringkas: permission, owner, size, dan nama
zilog-fs ls -lH /       # Sama seperti -l dengan ukuran human-readable (MiB/GiB)
zilog-fs ls -D /        # Menampilkan versi, replica disk beserta worker/path, dan sha256

# Detail lengkap satu file/direktori (versi, sha256, replica disk, & chunk)
zilog-fs stat /bigtest_750m.bin

# Command dasar Linux / HDFS
zilog-fs du -h /                 # Pemakaian ruang per subdirektori/file (-s untuk total saja)
zilog-fs count -h /              # Jumlah direktori, file, dan total ukuran
zilog-fs mv /data1/a.txt /data1/b.txt
zilog-fs cp /data1/b.txt /data1/c.txt
zilog-fs head -n 20 /data1/b.txt
zilog-fs tail -n 20 /data1/b.txt
zilog-fs find / --name "*.mp4"
```

### Trash, Restore, & Hapus Permanen
```bash
# Hapus file (otomatis dipindah ke /.Trash/)
zilog-fs rm /bigtest_750m.bin

# Kembalikan file dari .Trash
zilog-fs restore /bigtest_750m.bin

# Hapus permanen file atau direktori beserta seluruh isinya secara rekursif
zilog-fs rm -f /bigtest_750m.bin
zilog-fs rm -f /testnfs
# Atau kosongkan seluruh .Trash
zilog-fs empty-trash
```

### Ownership & Permissions
```bash
zilog-fs chown cml_user1:cml_user1 /test.txt
zilog-fs chown cml_user1:root /
zilog-fs chmod 0755 /data1
```

---

## 6. Monitoring, Decom/Recom, Host Management, Sync, & Rebalance

```bash
# Status cluster, kapasitas total/terpakai, jumlah file under-replicated & missing/0-replica
zilog-fs status
zilog-fs status -d      # Sekaligus menampilkan penggunaan disk

# Pemakaian ruang aktual zilog.blk dan filesystem host
zilog-fs df

# Decommission 1 disk atau seluruh disk pada 1 host secara aman
zilog-fs decom d-8fcafa45
zilog-fs decom-host 192.168.100.22

# Recommission disk lama / seluruh host (otomatis truncate 0 B jika disk decom sudah 0 referensi)
zilog-fs recom d-8fcafa45 -p http://192.168.100.21:7001/disks/d-8fcafa45
zilog-fs recom-host 192.168.100.22

# Hapus host permanen dari cluster (evict config/token/data zilog.*, matikan service, & revoke IP)
zilog-fs rm-host 192.168.100.22
zilog-fs rm-host 192.168.100.22 --force

# Sinkronisasi manual (background scrub otomatis jalan tiap 60 detik di Active Master)
zilog-fs sync --fast        # Hanya perbaiki file under-replicated / disk wiped
zilog-fs sync               # Full deep checksum scrub (verifikasi SHA-256 semua replika)
zilog-fs sync --prune-lost  # Bersihkan metadata file yang kehilangan semua replika (0-replica)

# Lihat riwayat log sync & rebalance (/var/zilog-fs/zilog-fs.sync.log)
zilog-fs sync-status -n 30

# Ratakan distribusi chunk ke semua disk aktif & compact lubang (holes) pada zilog.blk
zilog-fs rebalance
```

> **Catatan Self-Healing Otomatis:** Active Master memantau seluruh disk setiap 60 detik secara non-blocking. Disk yang mati akan ditahan selama `offline_grace_secs` (default `300` detik / 5 menit) sebelum otomatis di-`decom` dan direplikasi ulang; disk yang ter-wipe (`zilog.blk` hilang/kosong) langsung terdeteksi dan otomatis di-rebuild di background tanpa mengganggu NFS/S3.

---

## 7. Operasional S3 & S3A Gateway (Port `9000`)

Master menjalankan S3-compatible HTTP gateway secara otomatis di port `9000` (atau dapat dijalankan terpisah dengan `zilog-fs s3 --listen 0.0.0.0:9000`).

### Generate Access Key & Secret Key (Opsional, AWS SigV4)
Secara default autentikasi S3 nonaktif jika `s3_access_key` / `s3_secret_key` belum diset di `zilog-fs.toml`. Untuk mengaktifkan dan meng-generate kredensial:
```bash
zilog-fs s3-key            # Tampilkan key (atau generate otomatis jika belum ada)
zilog-fs s3-key --rotate   # Generate ulang pasangan key baru
zilog-fs s3-key --disable  # Nonaktifkan autentikasi S3
```
Konfigurasi langsung aktif pada S3 gateway (config dibaca ulang otomatis ketika file berubah).

### TLS / HTTPS & Distribusi Sertifikat ke Worker
Tambahkan di `zilog-fs.toml` (atau otomatis ditulis oleh `zilog-fs tls init`):
```toml
tls_cert = "/etc/ssl/zilog/zilog.cer"
tls_key = "/etc/ssl/zilog/zilog.key"
```
Perintah manajemen sertifikat:
```bash
zilog-fs tls status                  # Lihat path & SHA-256 fingerprint sertifikat
zilog-fs tls init --distribute       # Generate self-signed cert & distribusi ke semua worker
zilog-fs tls rotate                  # Rotate self-signed cert & auto-distribute ke semua worker
zilog-fs tls distribute              # Push cert saat ini dari master ke semua worker aktif
```
- S3 gateway otomatis memakai HTTPS (`rustls`) saat `tls_cert` & `tls_key` ada, dan melakukan hot-reload ketika sertifikat berubah.
- Master menyediakan `GET /cluster/tls` (ditarik worker saat startup) dan `POST /cluster/tls/push`; worker menerima di `POST /internal/tls` (terproteksi `X-Zilog-Token`).

### Menggunakan AWS CLI
```bash
aws --endpoint-url http://192.168.100.21:9000 s3 ls
aws --endpoint-url http://192.168.100.21:9000 s3 mb s3://mybucket
aws --endpoint-url http://192.168.100.21:9000 s3 cp /tmp/test.bin s3://mybucket/test.bin
aws --endpoint-url http://192.168.100.21:9000 s3 ls s3://mybucket/
aws --endpoint-url http://192.168.100.21:9000 s3 cp s3://mybucket/test.bin /tmp/test_dl.bin
aws --endpoint-url http://192.168.100.21:9000 s3 rm s3://mybucket/test.bin
```
*(Path bucket `s3://mybucket/folder/file` dipetakan ke virtual path `/mybucket/folder/file` di zilog-FS.)*

### Menggunakan Hadoop / Apache Spark (`s3a://`)
Mendukung S3A path-style access, `ListObjectsV2` (delimiter & prefix), `Range` GET, `CopyObject`, `DeleteObjects` (bulk delete), serta Multipart Upload (`CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, `AbortMultipartUpload`).

Contoh konfigurasi Spark / Hadoop (`core-site.xml` atau `SparkConf`):
```properties
spark.hadoop.fs.s3a.endpoint=http://192.168.100.21:9000
spark.hadoop.fs.s3a.path.style.access=true
spark.hadoop.fs.s3a.connection.ssl.enabled=false
spark.hadoop.fs.s3a.access.key=zilog
spark.hadoop.fs.s3a.secret.key=zilog
spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem
spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
```

Contoh akses di PySpark / Spark:
```python
df = spark.read.parquet("s3a://mybucket/dataset/")
df.write.mode("overwrite").parquet("s3a://mybucket/output/")
```

---

## 8. Operasional NFSv3 Server (Port `2049`)

Master menjalankan server NFSv3 di port `2049` secara otomatis (atau dapat dijalankan terpisah dengan `zilog-fs nfs --listen 0.0.0.0:2049`).

### Mount dari Linux Client
Pastikan `nfs-common` (Debian/Ubuntu) atau `nfs-utils` (RHEL/Rocky) sudah terpasang, lalu mount ke VIP (atau IP Master) dengan opsi `vers=3,tcp,nolock,port=2049,mountport=2049`:
```bash
mkdir -p /mnt/zilog
mount -t nfs -o vers=3,tcp,nolock,port=2049,mountport=2049 192.168.100.20:/ /mnt/zilog
```
*(Tips failover: tambahkan `soft,timeo=30,retrans=2` di `-o` agar client cepat reconnect saat VIP berpindah antar Master. Jika client belum memasang `nfs-common` sehingga muncul error `NFS: mount program didn't pass remote address`, tambahkan `addr=192.168.100.20` secara eksplisit di `-o`.)*
*(Catatan Proxmox/LXC: jika client berjalan di dalam container LXC, aktifkan `features: mount=nfs` pada container di host Proxmox agar `mount(2)` tidak ditolak dengan `Permission denied`.)*

Contoh operasi via mount NFS (mendukung `cp`, `rsync`, `mkdir`, `mv`, `rm -rf`):
```bash
ls -la /mnt/zilog
mkdir -p /mnt/zilog/nfs_test
rsync -av /tmp/sample_dir/ /mnt/zilog/nfs_test/
cat /mnt/zilog/nfs_test/sample.txt
rm -rf /mnt/zilog/nfs_test
```

Unmount:
```bash
umount /mnt/zilog
```

---

## 9. Update Binary & Maintenance

### Update Worker dari Master
Master menyediakan endpoint binary di `/cluster/binary`. Di node worker (atau node peer), jalankan:
```bash
zilog-fs update --master http://192.168.100.21:9001
```
*(Perintah ini mengunduh binary terbaru dari Master, mengganti `/usr/local/bin/zilog-fs`, dan me-restart `zilog-fs-worker.service`.)*

### Cek Log Service
```bash
journalctl -u zilog-fs-master.service -n 50 --no-pager
journalctl -u zilog-fs-worker.service -n 50 --no-pager
```
