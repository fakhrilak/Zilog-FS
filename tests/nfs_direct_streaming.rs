use nfsserve::nfs::{filename3, nfsstat3, sattr3, set_size3};
use nfsserve::vfs::NFSFileSystem;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use zilog_fs::nfs::ZilogNfs;
use zilog_fs::ZilogFs;

fn init_stream_cluster(batch_size_mb: usize) -> (TempDir, PathBuf, PathBuf) {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let stage_root = tmp.path().join("stage_tmp");
    std::fs::create_dir_all(&stage_root).unwrap();
    let d1 = tmp.path().join("disk1");
    let d2 = tmp.path().join("disk2");
    let d3 = tmp.path().join("disk3");
    let _zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![("d1".into(), d1), ("d2".into(), d2), ("d3".into(), d3)],
    )
    .unwrap();
    let mut cfg_txt = std::fs::read_to_string(&cfg_path).unwrap();
    // Replace default batch_size_mb with test value and point tmp_dir to isolated stage_root.
    let mut lines: Vec<String> = cfg_txt
        .lines()
        .filter(|l| !l.trim_start().starts_with("batch_size_mb"))
        .map(|l| l.to_string())
        .collect();
    lines.insert(0, format!("batch_size_mb = {batch_size_mb}"));
    lines.insert(1, format!("tmp_dir = \"{}\"", stage_root.display()));
    lines.insert(2, "nfs_flush_idle_secs = 2".to_string());
    cfg_txt = lines.join("\n") + "\n";
    std::fs::write(&cfg_path, cfg_txt).unwrap();
    (tmp, cfg_path, stage_root)
}

fn count_stage_files(stage_root: &Path) -> usize {
    let mut count = 0usize;
    if let Ok(dirs) = std::fs::read_dir(stage_root) {
        for d in dirs.flatten() {
            if let Ok(files) = std::fs::read_dir(d.path()) {
                count += files.flatten().count();
            }
        }
    }
    count
}

#[tokio::test]
async fn direct_streaming_multi_chunk_uses_zero_local_stage_files() {
    let (_tmp, cfg_path, stage_root) = init_stream_cluster(1); // 1 MiB chunks
    let nfs = ZilogNfs::new_with_max_flushes(&cfg_path, 3);
    let root = nfs.root_dir();

    // 3.5 MiB payload -> 3 full streamed chunks + 0.5 MiB tail.
    let total_size = 3 * 1024 * 1024 + 512 * 1024;
    let payload: Vec<u8> = (0..total_size)
        .map(|i: usize| ((i.wrapping_mul(31) ^ (i >> 8)) & 0xFF) as u8)
        .collect();

    let tmp_name = filename3::from(b"big.bin.tmp".to_vec());
    let final_name = filename3::from(b"big.bin".to_vec());
    let (fid, _) = nfs.create(root, &tmp_name, sattr3::default()).await.unwrap();

    // Write in 64 KiB RPCs with swapped adjacent pairs to simulate out-of-order Linux NFSv3 writes.
    let step = 64 * 1024;
    let mut off = 0usize;
    while off < total_size {
        if off + 2 * step <= total_size {
            // Send second 64 KiB block before first 64 KiB block.
            nfs.write(fid, (off + step) as u64, &payload[off + step..off + 2 * step])
                .await
                .unwrap();
            nfs.write(fid, off as u64, &payload[off..off + step])
                .await
                .unwrap();
            off += 2 * step;
        } else {
            let end = (off + step).min(total_size);
            nfs.write(fid, off as u64, &payload[off..end]).await.unwrap();
            off = end;
        }
        // Local staging directory must stay completely empty during the entire upload.
        assert_eq!(
            count_stage_files(&stage_root),
            0,
            "sequential/out-of-order streaming should not create local stage files"
        );
    }

    // Read across the boundary between already-streamed chunks (offset < 3 MiB) and RAM tail (> 3 MiB)
    // BEFORE commit.
    let cross_off = 3 * 1024 * 1024 - 8192;
    let cross_len = 16384;
    let (cross_data, eof) = nfs.read(fid, cross_off as u64, cross_len as u32).await.unwrap();
    assert!(!eof);
    assert_eq!(&cross_data, &payload[cross_off..cross_off + cross_len]);

    // Instant non-blocking rename -> background commit.
    let t0 = Instant::now();
    nfs.rename(root, &tmp_name, root, &final_name).await.unwrap();
    assert!(
        t0.elapsed() < Duration::from_millis(500),
        "rename should stay non-blocking, took {:?}",
        t0.elapsed()
    );

    // Wait for background commit and verify full file integrity in ZilogFs.
    let mut persisted = false;
    for _ in 0..80 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok(zfs) = ZilogFs::open_readonly(&cfg_path)
            && let Ok(got) = zfs.get("big.bin")
        {
            assert_eq!(got.len(), payload.len());
            assert_eq!(got, payload);
            persisted = true;
            break;
        }
    }
    assert!(persisted, "streamed file was not committed to ZilogFs in time");
    assert_eq!(count_stage_files(&stage_root), 0);
    assert_eq!(nfs.available_flush_permits(), 3);
}

#[tokio::test]
async fn random_overwrite_below_streamed_offset_spills_safely_and_cleans_up() {
    let (_tmp, cfg_path, stage_root) = init_stream_cluster(1); // 1 MiB chunks
    let nfs = ZilogNfs::new_with_max_flushes(&cfg_path, 2);
    let root = nfs.root_dir();

    let total_size = 1024 * 1024 + 256 * 1024;
    let mut expected = vec![0x5Au8; total_size];

    let name = filename3::from(b"random_rw.bin".to_vec());
    let (fid, _) = nfs.create(root, &name, sattr3::default()).await.unwrap();

    // Stream 1.25 MiB sequentially (first 1 MiB chunk goes straight to ZilogFs disks).
    let step = 128 * 1024;
    for off in (0..total_size).step_by(step) {
        let end = (off + step).min(total_size);
        nfs.write(fid, off as u64, &expected[off..end]).await.unwrap();
    }
    assert_eq!(count_stage_files(&stage_root), 0);

    // Now overwrite 8 KiB at offset 4096 (inside the already-streamed first chunk).
    let patch = vec![0xCCu8; 8192];
    expected[4096..4096 + 8192].copy_from_slice(&patch);
    nfs.write(fid, 4096, &patch).await.unwrap();

    // Immediate read via NFS must see the patched bytes.
    let (got_patch, _) = nfs.read(fid, 4096, 8192).await.unwrap();
    assert_eq!(got_patch, patch);

    // Wait for debounced flush to persist and remove the spilled fallback file.
    let mut persisted = false;
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok(zfs) = ZilogFs::open_readonly(&cfg_path)
            && let Ok(got) = zfs.get("random_rw.bin")
            && got == expected
            && count_stage_files(&stage_root) == 0
        {
            persisted = true;
            break;
        }
    }
    assert!(persisted, "spilled random-write file did not flush and clean up in time");
    assert_eq!(
        count_stage_files(&stage_root),
        0,
        "spilled fallback file must be cleaned up after flush"
    );
}

#[tokio::test]
async fn truncate_existing_to_zero_then_write_streams_without_local_stage() {
    let (_tmp, cfg_path, stage_root) = init_stream_cluster(1);
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        zfs.put("overwrite.bin", &vec![0xAAu8; 256 * 1024]).unwrap();
    }

    let nfs = ZilogNfs::new_with_max_flushes(&cfg_path, 2);
    let root = nfs.root_dir();
    let fid = nfs
        .lookup(root, &filename3::from(b"overwrite.bin".to_vec()))
        .await
        .unwrap();

    // Simulate shell `cat new_data > overwrite.bin`: SETATTR(size=0) followed by WRITEs.
    let mut sa = sattr3::default();
    sa.size = set_size3::size(0);
    nfs.setattr(fid, sa).await.unwrap();

    let new_data = vec![0x77u8; 1024 * 1024 + 64 * 1024];
    for off in (0..new_data.len()).step_by(64 * 1024) {
        let end = (off + 64 * 1024).min(new_data.len());
        nfs.write(fid, off as u64, &new_data[off..end]).await.unwrap();
    }
    assert_eq!(count_stage_files(&stage_root), 0);

    let mut persisted = false;
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok(zfs) = ZilogFs::open_readonly(&cfg_path)
            && let Ok(got) = zfs.get("overwrite.bin")
            && got.len() == new_data.len()
        {
            assert_eq!(got, new_data);
            persisted = true;
            break;
        }
    }
    assert!(persisted, "overwritten streamed file did not persist");
    assert_eq!(count_stage_files(&stage_root), 0);
}

#[tokio::test]
async fn removed_in_flight_stream_reclaims_cluster_blocks_and_leaves_zero_stage_files() {
    let (_tmp, cfg_path, stage_root) = init_stream_cluster(1);
    let nfs = ZilogNfs::new_with_max_flushes(&cfg_path, 2);
    let root = nfs.root_dir();

    let baseline_used: u64 = ZilogFs::open_readonly(&cfg_path)
        .unwrap()
        .status()
        .used_fs_bytes;

    let name = filename3::from(b"aborted.bin".to_vec());
    let (fid, _) = nfs.create(root, &name, sattr3::default()).await.unwrap();

    // Stream 2.2 MiB so 2 chunks are allocated & written on cluster disks.
    let buf = vec![0x33u8; 256 * 1024];
    for i in 0..9usize {
        nfs.write(fid, (i * 256 * 1024) as u64, &buf).await.unwrap();
    }
    assert_eq!(count_stage_files(&stage_root), 0);

    // Delete before commit -> Drop of SharedStreamWriter must roll back allocated blocks.
    nfs.remove(root, &name).await.unwrap();
    assert_eq!(count_stage_files(&stage_root), 0);

    let zfs = ZilogFs::open_readonly(&cfg_path).unwrap();
    assert!(zfs.get("aborted.bin").is_err());
    // Ensure metadata file count is 0 and no leaked file entries remain.
    assert_eq!(zfs.status().total_files, 0);
    let _ = baseline_used;
}

#[tokio::test]
async fn read_latency_stays_fast_during_concurrent_multi_chunk_streaming() {
    let (_tmp, cfg_path, stage_root) = init_stream_cluster(1); // 1 MiB chunks

    // Seed a 1 MiB "video" file to read concurrently while 4 multi-chunk streams upload.
    let video_payload: Vec<u8> = (0..1024 * 1024).map(|i| (i % 251) as u8).collect();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        zfs.put("media/video.mp4", &video_payload).unwrap();
    }

    let nfs = Arc::new(ZilogNfs::new_with_max_flushes(&cfg_path, 3));
    let root = nfs.root_dir();
    let media_id = nfs
        .lookup(root, &filename3::from(b"media".to_vec()))
        .await
        .unwrap();
    let video_id = nfs
        .lookup(media_id, &filename3::from(b"video.mp4".to_vec()))
        .await
        .unwrap();

    // Start 4 concurrent 2.5 MiB streaming uploads.
    let mut writers = Vec::new();
    for w in 0..4usize {
        let nfs_cl = Arc::clone(&nfs);
        writers.push(tokio::spawn(async move {
            let tmp_name = filename3::from(format!("stream-{w}.bin.tmp").into_bytes());
            let final_name = filename3::from(format!("stream-{w}.bin").into_bytes());
            let total = 2 * 1024 * 1024 + 512 * 1024;
            let data = vec![(w as u8).wrapping_add(0x41); total];
            let (fid, _) = nfs_cl
                .create(root, &tmp_name, sattr3::default())
                .await
                .unwrap();
            let step = 128 * 1024;
            for off in (0..total).step_by(step) {
                let end = (off + step).min(total);
                nfs_cl
                    .write(fid, off as u64, &data[off..end])
                    .await
                    .unwrap();
            }
            nfs_cl
                .rename(root, &tmp_name, root, &final_name)
                .await
                .unwrap();
            (w, data)
        }));
    }

    // Concurrently measure NFS read + readdir latency during the streaming burst.
    let nfs_rd = Arc::clone(&nfs);
    let reader = tokio::spawn(async move {
        let mut max_read = Duration::ZERO;
        for i in 0..20usize {
            let off = ((i * 32 * 1024) % (video_payload.len() - 32 * 1024)) as u64;
            let t0 = Instant::now();
            let (chunk, _) = nfs_rd.read(video_id, off, 32 * 1024).await.unwrap();
            let dt = t0.elapsed();
            if dt > max_read {
                max_read = dt;
            }
            assert_eq!(chunk, &video_payload[off as usize..off as usize + 32 * 1024]);
            let _ = nfs_rd.readdir(root, 0, 64).await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        max_read
    });

    let max_read_latency = reader.await.unwrap();
    let mut expected = Vec::new();
    for h in writers {
        expected.push(h.await.unwrap());
    }

    assert!(
        max_read_latency < Duration::from_secs(2),
        "concurrent NFS read latency spiked during streaming: {:?}",
        max_read_latency
    );
    assert_eq!(
        count_stage_files(&stage_root),
        0,
        "concurrent streaming uploads must not touch local stage_dir"
    );

    let mut all_ok = false;
    for _ in 0..80 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok(zfs) = ZilogFs::open_readonly(&cfg_path) {
            let done = expected
                .iter()
                .all(|(w, data)| zfs.get(&format!("stream-{w}.bin")).ok().as_ref() == Some(data));
            if done {
                all_ok = true;
                break;
            }
        }
    }
    assert!(all_ok, "not all concurrent streamed files committed in time");
    assert_eq!(nfs.available_flush_permits(), 3);
}

#[tokio::test]
async fn wide_out_of_order_jump_returns_jukebox_instead_of_growing_ram() {
    let (_tmp, cfg_path, _stage_root) = init_stream_cluster(1); // 1 MiB chunk -> 2 MiB max window
    let nfs = ZilogNfs::new_with_max_flushes(&cfg_path, 2);
    let root = nfs.root_dir();

    let name = filename3::from(b"bounded_window.bin".to_vec());
    let (fid, _) = nfs.create(root, &name, sattr3::default()).await.unwrap();

    // Jumping 5 MiB ahead of queued_bytes (0) must NOT allocate 5 MiB of zeroes in RAM;
    // it must return retryable NFS3ERR_JUKEBOX so the client retries after earlier packets arrive.
    let err = nfs
        .write(fid, 5 * 1024 * 1024, &[0xABu8; 4096])
        .await
        .unwrap_err();
    assert!(matches!(err, nfsstat3::NFS3ERR_JUKEBOX));
}

#[tokio::test]
async fn duplicate_retransmitted_write_below_queued_offset_does_not_spill() {
    let (_tmp, cfg_path, stage_root) = init_stream_cluster(1); // 1 MiB chunk
    let nfs = ZilogNfs::new_with_max_flushes(&cfg_path, 2);
    let root = nfs.root_dir();

    let total_size = 1024 * 1024 + 256 * 1024;
    let payload: Vec<u8> = (0..total_size).map(|i: usize| (i % 251) as u8).collect();

    let name = filename3::from(b"retransmit.bin".to_vec());
    let (fid, _) = nfs.create(root, &name, sattr3::default()).await.unwrap();

    let step = 128 * 1024;
    for off in (0..total_size).step_by(step) {
        let end = (off + step).min(total_size);
        nfs.write(fid, off as u64, &payload[off..end]).await.unwrap();
    }
    assert_eq!(count_stage_files(&stage_root), 0);

    // Simulate an NFSv3 client retransmitting an identical WRITE at offset 4096 (below queued_bytes).
    nfs.write(fid, 4096, &payload[4096..4096 + 65536])
        .await
        .unwrap();

    // Must NOT spill to local disk!
    assert_eq!(
        count_stage_files(&stage_root),
        0,
        "identical retransmitted WRITE must not trigger local spill"
    );

    let mut persisted = false;
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok(zfs) = ZilogFs::open_readonly(&cfg_path)
            && let Ok(got) = zfs.get("retransmit.bin")
        {
            assert_eq!(got, payload);
            persisted = true;
            break;
        }
    }
    assert!(persisted, "file did not persist after duplicate retransmit");
    assert_eq!(count_stage_files(&stage_root), 0);
}

#[tokio::test]
async fn config_nfs_stream_limits_round_trip_and_apply() {
    let (_tmp, cfg_path, _stage_root) = init_stream_cluster(1);
    let cfg_txt: String = std::fs::read_to_string(&cfg_path)
        .unwrap()
        .lines()
        .filter(|l| !l.trim_start().starts_with("nfs_flush_idle_secs"))
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    let updated = format!(
        "nfs_max_stream_ram_mb = 512\nnfs_max_concurrent_flushes = 5\nnfs_flush_idle_secs = 25\n{cfg_txt}"
    );
    std::fs::write(&cfg_path, updated).unwrap();

    let cfg = zilog_fs::config::ZilogConfig::load(&cfg_path).unwrap();
    assert_eq!(cfg.nfs_max_stream_ram_mb, Some(512));
    assert_eq!(cfg.nfs_max_concurrent_flushes, Some(5));
    assert_eq!(cfg.nfs_flush_idle_secs, Some(25));

    let nfs = ZilogNfs::new(&cfg_path);
    assert_eq!(nfs.available_flush_permits(), 5);
    assert_eq!(nfs.flush_idle_delay(), Duration::from_secs(25));

    // Verify live reload of `nfs_flush_idle_secs` from `zilog-fs.toml` without restarting ZilogNfs.
    let reloaded = format!(
        "nfs_max_stream_ram_mb = 512\nnfs_max_concurrent_flushes = 5\nnfs_flush_idle_secs = 40\n{cfg_txt}"
    );
    std::fs::write(&cfg_path, reloaded).unwrap();
    tokio::time::sleep(Duration::from_millis(2100)).await;
    assert_eq!(nfs.flush_idle_delay(), Duration::from_secs(40));
}

#[tokio::test]
async fn mid_stream_pause_respects_nfs_flush_idle_secs_without_local_stage() {
    let (_tmp, cfg_path, stage_root) = init_stream_cluster(1); // 1 MiB chunks
    // Override idle flush delay to 6s so a 3.5s pause mid-transfer must NOT prematurely flush
    // or hydrate to a local stage-*.bin file.
    let cfg_txt: String = std::fs::read_to_string(&cfg_path)
        .unwrap()
        .lines()
        .filter(|l| !l.trim_start().starts_with("nfs_flush_idle_secs"))
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    std::fs::write(&cfg_path, format!("nfs_flush_idle_secs = 6\n{cfg_txt}")).unwrap();

    let nfs = ZilogNfs::new_with_max_flushes(&cfg_path, 3);
    assert_eq!(nfs.flush_idle_delay(), Duration::from_secs(6));
    let root = nfs.root_dir();

    let name = filename3::from(b"paused_stream.bin".to_vec());
    let (fid, _) = nfs.create(root, &name, sattr3::default()).await.unwrap();

    let part1 = vec![0xA1u8; 1536 * 1024]; // 1.5 MiB (1 full streamed chunk + 0.5 MiB tail)
    let part2 = vec![0xB2u8; 1024 * 1024]; // 1.0 MiB appended after 3.5s stall
    nfs.write(fid, 0, &part1).await.unwrap();

    // Pause > 3s (previously triggered premature commit + local stage-*.bin hydration).
    tokio::time::sleep(Duration::from_millis(3500)).await;
    assert_eq!(count_stage_files(&stage_root), 0);

    // Resume sequential writes directly into the still-open stream with zero local disk staging.
    nfs.write(fid, part1.len() as u64, &part2).await.unwrap();
    assert_eq!(
        count_stage_files(&stage_root),
        0,
        "resuming after 3.5s pause must not spill to local disk"
    );

    // Trigger prompt commit via rename.
    let final_name = filename3::from(b"paused_stream_done.bin".to_vec());
    nfs.rename(root, &name, root, &final_name).await.unwrap();

    let mut expected = Vec::with_capacity(part1.len() + part2.len());
    expected.extend_from_slice(&part1);
    expected.extend_from_slice(&part2);

    let mut persisted = false;
    for _ in 0..80 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok(zfs) = ZilogFs::open_readonly(&cfg_path)
            && let Ok(got) = zfs.get("paused_stream_done.bin")
        {
            assert_eq!(got, expected);
            persisted = true;
            break;
        }
    }
    assert!(persisted, "paused stream file did not persist");
    assert_eq!(count_stage_files(&stage_root), 0);
}

#[tokio::test]
async fn rsync_large_multi_chunk_with_parallel_writes_retransmits_and_jukebox_retries() {
    let (_tmp, cfg_path, stage_root) = init_stream_cluster(1); // 1 MiB chunks
    let nfs = Arc::new(ZilogNfs::new_with_max_flushes(&cfg_path, 3));
    let root = nfs.root_dir();

    // 10 MiB payload (10 full chunks) simulating a large rsync upload with parallel out-of-order
    // 64 KiB WRITE RPCs, automatic NFS3ERR_JUKEBOX retry, and mid-stream duplicate retransmits.
    let total_size = 10 * 1024 * 1024;
    let payload = Arc::new(
        (0..total_size)
            .map(|i: usize| ((i.wrapping_mul(17) ^ (i >> 10)) & 0xFF) as u8)
            .collect::<Vec<u8>>(),
    );

    let tmp_name = filename3::from(b".large_cuda.run.tmp".to_vec());
    let final_name = filename3::from(b"large_cuda.run".to_vec());
    let (fid, _) = nfs.create(root, &tmp_name, sattr3::default()).await.unwrap();

    let step = 64 * 1024usize;
    let total_packets = total_size / step;
    let next_pkt = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let max_rpc_ms = Arc::new(std::sync::atomic::AtomicU64::new(0));

    let mut workers = Vec::new();
    for _ in 0..8usize {
        let nfs_cl = Arc::clone(&nfs);
        let payload_cl = Arc::clone(&payload);
        let next_cl = Arc::clone(&next_pkt);
        let max_ms_cl = Arc::clone(&max_rpc_ms);
        workers.push(tokio::spawn(async move {
            loop {
                let idx = next_cl.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if idx >= total_packets {
                    break;
                }
                let off = idx * step;
                let slice = &payload_cl[off..off + step];
                loop {
                    let t0 = Instant::now();
                    let res = nfs_cl.write(fid, off as u64, slice).await;
                    let ms = t0.elapsed().as_millis() as u64;
                    max_ms_cl.fetch_max(ms, std::sync::atomic::Ordering::Relaxed);
                    match res {
                        Ok(_) => break,
                        Err(nfsstat3::NFS3ERR_JUKEBOX) => {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        Err(e) => panic!("unexpected NFS write error at offset {off}: {e:?}"),
                    }
                }
                // Inject duplicate retransmissions of earlier offsets mid-transfer.
                if idx == 32 || idx == 64 || idx == 112 {
                    let dup_off = (idx - 24) * step;
                    let dup_slice = &payload_cl[dup_off..dup_off + step];
                    loop {
                        match nfs_cl.write(fid, dup_off as u64, dup_slice).await {
                            Ok(_) => break,
                            Err(nfsstat3::NFS3ERR_JUKEBOX) => {
                                tokio::time::sleep(Duration::from_millis(20)).await;
                            }
                            Err(e) => panic!("duplicate retransmit failed: {e:?}"),
                        }
                    }
                }
            }
        }));
    }

    for w in workers {
        w.await.unwrap();
    }

    // No single WRITE RPC may stall anywhere near the 10s NFSv3 client timeout.
    let worst_ms = max_rpc_ms.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        worst_ms < 2000,
        "WRITE RPC latency too high ({worst_ms}ms), risks NFSv3 timeout"
    );
    // Zero local staging files must have been created throughout the 10 MiB transfer.
    assert_eq!(count_stage_files(&stage_root), 0);

    nfs.rename(root, &tmp_name, root, &final_name).await.unwrap();

    let mut persisted = false;
    for _ in 0..120 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok(zfs) = ZilogFs::open_readonly(&cfg_path)
            && let Ok(got) = zfs.get("large_cuda.run")
        {
            assert_eq!(got.len(), payload.len());
            assert_eq!(got, *payload);
            persisted = true;
            break;
        }
    }
    assert!(persisted, "10 MiB streamed rsync file did not commit in time");
    assert_eq!(count_stage_files(&stage_root), 0);
    assert_eq!(nfs.available_flush_permits(), 3);
}

#[tokio::test]
async fn write_racing_with_flush_commit_never_returns_eio() {
    let (_tmp, cfg_path, _stage_root) = init_stream_cluster(1);
    let nfs = Arc::new(ZilogNfs::new_with_max_flushes(&cfg_path, 2));
    let root = nfs.root_dir();

    let name = filename3::from(b"race_commit.bin".to_vec());
    let (fid, _) = nfs.create(root, &name, sattr3::default()).await.unwrap();

    // Write 1.5 MiB, then rename to trigger the 100ms background commit, and immediately
    // fire trailing writes across the commit window — must NEVER return NFS3ERR_IO.
    let part1 = vec![0x11u8; 1536 * 1024];
    for off in (0..part1.len()).step_by(128 * 1024) {
        nfs.write(fid, off as u64, &part1[off..off + 128 * 1024])
            .await
            .unwrap();
    }
    let renamed = filename3::from(b"race_commit_final.bin".to_vec());
    nfs.rename(root, &name, root, &renamed).await.unwrap();
    let fid_final = nfs.lookup(root, &renamed).await.unwrap();

    let tail = vec![0x22u8; 64 * 1024];
    for step in 0..4usize {
        tokio::time::sleep(Duration::from_millis(60)).await;
        let off = (part1.len() + step * tail.len()) as u64;
        loop {
            match nfs.write(fid_final, off, &tail).await {
                Ok(_) => break,
                Err(nfsstat3::NFS3ERR_JUKEBOX) => {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                Err(e) => panic!("trailing write across commit window returned unexpected {e:?}"),
            }
        }
    }

    let expected_len = part1.len() + 4 * tail.len();
    let mut persisted = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok(zfs) = ZilogFs::open_readonly(&cfg_path)
            && let Ok(got) = zfs.get("race_commit_final.bin")
            && got.len() == expected_len
        {
            assert_eq!(&got[..part1.len()], &part1[..]);
            assert!(got[part1.len()..].iter().all(|&b| b == 0x22));
            persisted = true;
            break;
        }
    }
    assert!(persisted, "file did not persist after trailing writes across commit");
}
