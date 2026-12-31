use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use tempfile::tempdir;
use zilog_fs::ZilogFs;

fn setup_cluster(
    disk_count: usize,
    rf: usize,
) -> (tempfile::TempDir, PathBuf, Vec<PathBuf>) {
    let dir = tempdir().unwrap();
    let cfg_path = dir.path().join("zilog-fs.toml");
    let mut disks = Vec::new();
    let mut tuples = Vec::new();
    for i in 0..disk_count {
        let d = dir.path().join(format!("disk{i}"));
        std::fs::create_dir_all(&d).unwrap();
        tuples.push((format!("disk{i}"), d.clone()));
        disks.push(d);
    }
    ZilogFs::init(&cfg_path, rf, 1, tuples).unwrap();
    (dir, cfg_path, disks)
}

#[test]
fn online_rebalance_parallel_writes_and_overwrites_no_stall_no_corruption() {
    let (dir, cfg_path, _disks) = setup_cluster(2, 1);

    // Seed 24 files (512 KiB each = 12 MiB) across disk0 & disk1.
    let mut expected_seed: Vec<(String, Vec<u8>)> = Vec::new();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        for i in 0..24u8 {
            let vp = format!("/seed/file_{i:02}.bin");
            let data: Vec<u8> = (0..(512 * 1024))
                .map(|j| ((j as u8).wrapping_mul(31)).wrapping_add(i))
                .collect();
            zfs.put(&vp, &data).unwrap();
            expected_seed.push((vp, data));
        }
    }

    // Add a fresh empty 3rd disk (disk2).
    let d2 = dir.path().join("disk2");
    std::fs::create_dir_all(&d2).unwrap();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        zfs.recom("disk2", Some(d2.clone())).unwrap();
    }

    // Spawn online rebalance in background while foreground performs parallel writes/overwrites.
    let cfg_bg = cfg_path.clone();
    let done = Arc::new(AtomicBool::new(false));
    let done_bg = Arc::clone(&done);
    let reb_handle = std::thread::spawn(move || {
        let rep = ZilogFs::rebalance_online_with_options(&cfg_bg, true, Some(20), false, None);
        done_bg.store(true, Ordering::Release);
        rep
    });

    let mut parallel_expected: Vec<(String, Vec<u8>)> = Vec::new();
    let mut max_write_latency = Duration::ZERO;
    for i in 0..12u8 {
        let t0 = Instant::now();
        let vp = format!("/parallel/new_{i:02}.bin");
        let data: Vec<u8> = (0..(128 * 1024))
            .map(|j| ((j as u8).wrapping_mul(17)).wrapping_add(i.wrapping_add(7)))
            .collect();
        let tmp = dir.path().join(format!("par_{i}.tmp"));
        std::fs::write(&tmp, &data).unwrap();
        ZilogFs::put_file_shared(&cfg_path, &vp, &tmp, 0, 0, 0o644).unwrap();
        let dt = t0.elapsed();
        if dt > max_write_latency {
            max_write_latency = dt;
        }
        parallel_expected.push((vp, data));

        // Overwrite one of the seed files concurrently while rebalance is active.
        if i < 4 {
            let ov_vp = format!("/seed/file_{i:02}.bin");
            let ov_data: Vec<u8> = vec![0xA0u8.wrapping_add(i); 256 * 1024];
            let ov_tmp = dir.path().join(format!("ov_{i}.tmp"));
            std::fs::write(&ov_tmp, &ov_data).unwrap();
            ZilogFs::put_file_shared(&cfg_path, &ov_vp, &ov_tmp, 0, 0, 0o644).unwrap();
            expected_seed[i as usize] = (ov_vp, ov_data);
        }
    }

    let report = reb_handle.join().unwrap().unwrap();
    assert!(
        report.replicas_moved > 0,
        "rebalance should move replicas onto newly added disk2"
    );
    assert!(
        max_write_latency < Duration::from_secs(5),
        "parallel writes should not stall behind rebalance (max={max_write_latency:?})"
    );

    // Verify full data integrity across ALL seed, overwritten, and parallel-written files.
    let ro = ZilogFs::open_readonly(&cfg_path).unwrap();
    for (vp, want) in expected_seed.iter().chain(parallel_expected.iter()) {
        let got = ro.get(vp).unwrap();
        assert_eq!(&got, want, "data mismatch on {vp} after parallel rebalance");
    }
}

#[test]
fn online_rebalance_preserves_hardlink_siblings_and_dedup() {
    let (dir, cfg_path, _disks) = setup_cluster(2, 1);

    let payload: Vec<u8> = (0..(1024 * 1024))
        .map(|i| ((i * 13) % 251) as u8)
        .collect();

    // Seed several files + a hardlinked file group on disk0/disk1.
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        zfs.put("/repo/a.bin", &payload).unwrap();
        zfs.hardlink("/repo/a.bin", "/repo/b.bin").unwrap();
        zfs.mkdir("/repo/sub").unwrap();
        zfs.hardlink("/repo/a.bin", "/repo/sub/c.bin").unwrap();
        for i in 0..6u8 {
            zfs.put(&format!("/repo/extra_{i}.bin"), &vec![i; 512 * 1024])
                .unwrap();
        }
    }

    // Add disk2 and run full online rebalance (including compaction).
    let d2 = dir.path().join("disk2");
    std::fs::create_dir_all(&d2).unwrap();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        zfs.recom("disk2", Some(d2)).unwrap();
    }

    let report =
        ZilogFs::rebalance_online_with_options(&cfg_path, false, None, false, None).unwrap();
    assert!(report.replicas_moved > 0);

    // Verify all 3 hardlinks share the exact same hardlink_id and replica_blocks.
    {
        let ro = ZilogFs::open_readonly(&cfg_path).unwrap();
        let ea = ro.metadata().files.get("repo/a.bin").unwrap();
        let eb = ro.metadata().files.get("repo/b.bin").unwrap();
        let ec = ro.metadata().files.get("repo/sub/c.bin").unwrap();
        assert!(ea.hardlink_id.is_some());
        assert_eq!(ea.hardlink_id, eb.hardlink_id);
        assert_eq!(ea.hardlink_id, ec.hardlink_id);
        assert_eq!(ea.replica_blocks, eb.replica_blocks);
        assert_eq!(ea.replica_blocks, ec.replica_blocks);
        assert_eq!(ro.get("/repo/a.bin").unwrap(), payload);
        assert_eq!(ro.get("/repo/b.bin").unwrap(), payload);
        assert_eq!(ro.get("/repo/sub/c.bin").unwrap(), payload);
    }

    // Unlink /repo/a.bin and ensure siblings /repo/b.bin & /repo/sub/c.bin remain 100% intact.
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        zfs.delete("/repo/a.bin").unwrap();
    }
    let ro2 = ZilogFs::open_readonly(&cfg_path).unwrap();
    assert!(!ro2.metadata().files.contains_key("repo/a.bin"));
    assert_eq!(ro2.get("/repo/b.bin").unwrap(), payload);
    assert_eq!(ro2.get("/repo/sub/c.bin").unwrap(), payload);
}

#[test]
fn online_rebalance_respects_config_bandwidth_throttle() {
    let (dir, cfg_path, _disks) = setup_cluster(2, 1);

    // Write 6 x 1 MiB files on disk0/disk1.
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        for i in 0..6u8 {
            zfs.put(
                &format!("/th/f_{i}.bin"),
                &vec![i.wrapping_add(1); 1024 * 1024],
            )
            .unwrap();
        }
    }

    // Add disk2 and configure `rebalance_max_mb_per_sec = 4` in zilog-fs.toml.
    let d2 = dir.path().join("disk2");
    std::fs::create_dir_all(&d2).unwrap();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        zfs.recom("disk2", Some(d2)).unwrap();
    }
    let cfg_txt = std::fs::read_to_string(&cfg_path).unwrap();
    std::fs::write(&cfg_path, format!("rebalance_max_mb_per_sec = 4\n{cfg_txt}")).unwrap();

    let t0 = Instant::now();
    let report =
        ZilogFs::rebalance_online_with_options(&cfg_path, true, None, false, None).unwrap();
    let elapsed = t0.elapsed();

    assert!(report.replicas_moved >= 2);
    assert!(report.bytes_moved >= 2 * 1024 * 1024);
    // At 4 MiB/s, moving >= 2 MiB must take at least ~400 ms (allowing timing jitter).
    assert!(
        elapsed >= Duration::from_millis(400),
        "expected throttle to pace >= 2 MiB at 4 MiB/s, elapsed={elapsed:?}"
    );

    let ro = ZilogFs::open_readonly(&cfg_path).unwrap();
    for i in 0..6u8 {
        let got = ro.get(&format!("/th/f_{i}.bin")).unwrap();
        assert_eq!(got, vec![i.wrapping_add(1); 1024 * 1024]);
    }
}

#[test]
fn symlinks_are_not_counted_as_missing_and_rebalance_startup_never_blocks_reads() {
    let (dir, cfg_path, _disks) = setup_cluster(2, 1);

    // Seed files + multiple symlinks (0 worker blocks, non-zero target length).
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        for i in 0..16u8 {
            zfs.put(
                &format!("/repo/blob_{i:02}.bin"),
                &vec![i.wrapping_add(3); 512 * 1024],
            )
            .unwrap();
        }
        for i in 0..10u8 {
            zfs.create_symlink(
                &format!("/repo/link_{i:02}"),
                &format!("/repo/blob_{i:02}.bin"),
                0,
                0,
                0o777,
            )
            .unwrap();
        }
    }

    // status() must report 0 missing/0-replica and 0 under-replicated even with symlinks present.
    let st = ZilogFs::open_readonly(&cfg_path).unwrap().status();
    assert_eq!(
        st.missing_files, 0,
        "symlinks must not be counted as missing/0-replica files"
    );
    assert_eq!(st.under_replicated_files, 0);

    // sync_cooperative(only_under_replicated=true) must skip symlinks cleanly (0 unrecoverable).
    let sync_rep = ZilogFs::sync_cooperative(&cfg_path, true).unwrap();
    assert_eq!(sync_rep.unrecoverable_files.len(), 0);
    assert_eq!(sync_rep.files_checked, 0);

    // Add disk2 and verify concurrent `with_cached_readonly` (NFS stat/ls path) stays fast
    // throughout the ENTIRE online rebalance lifecycle including startup!
    let d2 = dir.path().join("disk2");
    std::fs::create_dir_all(&d2).unwrap();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        zfs.recom("disk2", Some(d2)).unwrap();
    }

    let done = Arc::new(AtomicBool::new(false));
    let done_bg = Arc::clone(&done);
    let cfg_bg = cfg_path.clone();
    let reb = std::thread::spawn(move || {
        let rep = ZilogFs::rebalance_online_with_options(&cfg_bg, true, Some(20), false, None);
        done_bg.store(true, Ordering::Release);
        rep
    });

    let mut max_read_latency = Duration::ZERO;
    let mut read_probes = 0usize;
    while !done.load(Ordering::Acquire) {
        let t0 = Instant::now();
        let count = ZilogFs::with_cached_readonly(&cfg_path, |ro| Ok(ro.metadata().files.len()))
            .unwrap();
        let dt = t0.elapsed();
        assert_eq!(count, 26);
        if dt > max_read_latency {
            max_read_latency = dt;
        }
        read_probes += 1;
        std::thread::sleep(Duration::from_millis(15));
    }

    let rep = reb.join().unwrap().unwrap();
    assert!(rep.replicas_moved > 0);
    assert!(read_probes > 0);
    assert!(
        max_read_latency < Duration::from_secs(2),
        "readonly metadata probes (NFS stat/ls) must not stall during rebalance startup or moves (max={max_read_latency:?})"
    );
}

#[test]
fn online_rebalance_with_compaction_parallel_rw_no_stall_and_shrinks_blk() {
    let (dir, cfg_path, disks) = setup_cluster(2, 1);

    // Seed 24 x 512 KiB files (12 MiB) across disk0 & disk1 + hardlink pair.
    let mut expected: Vec<(String, Vec<u8>)> = Vec::new();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        for i in 0..24u8 {
            let vp = format!("/cmp/file_{i:02}.bin");
            let data: Vec<u8> = (0..(512 * 1024))
                .map(|j| ((j as u8).wrapping_mul(29)).wrapping_add(i))
                .collect();
            zfs.put(&vp, &data).unwrap();
            expected.push((vp, data));
        }
        zfs.hardlink("/cmp/file_00.bin", "/cmp/file_00_hl.bin")
            .unwrap();
        expected.push(("/cmp/file_00_hl.bin".into(), expected[0].1.clone()));
    }

    let blk0_before = std::fs::metadata(disks[0].join("zilog.blk")).unwrap().len();
    let blk1_before = std::fs::metadata(disks[1].join("zilog.blk")).unwrap().len();

    // Add disk2.
    let d2 = dir.path().join("disk2");
    std::fs::create_dir_all(&d2).unwrap();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        zfs.recom("disk2", Some(d2)).unwrap();
    }

    // Run FULL online rebalance + lock-free compaction (`skip_compact = false`) in background.
    let done = Arc::new(AtomicBool::new(false));
    let done_bg = Arc::clone(&done);
    let cfg_bg = cfg_path.clone();
    let reb = std::thread::spawn(move || {
        let rep = ZilogFs::rebalance_online_with_options(&cfg_bg, false, Some(25), false, None);
        done_bg.store(true, Ordering::Release);
        rep
    });

    // Concurrently write, overwrite, and read while both rebalance AND compaction run.
    let mut par_expected: Vec<(String, Vec<u8>)> = Vec::new();
    let mut max_op_latency = Duration::ZERO;
    for i in 0..10u8 {
        let t0 = Instant::now();
        let vp = format!("/cmp_par/new_{i:02}.bin");
        let data = vec![0x50u8.wrapping_add(i); 128 * 1024];
        let tmp = dir.path().join(format!("cmp_par_{i}.tmp"));
        std::fs::write(&tmp, &data).unwrap();
        ZilogFs::put_file_shared(&cfg_path, &vp, &tmp, 0, 0, 0o644).unwrap();
        // Concurrent read probe
        let read_back = ZilogFs::with_cached_readonly(&cfg_path, |ro| ro.get("/cmp/file_00_hl.bin"))
            .unwrap();
        assert_eq!(read_back, expected[0].1);
        let dt = t0.elapsed();
        if dt > max_op_latency {
            max_op_latency = dt;
        }
        par_expected.push((vp, data));
    }

    let rep = reb.join().unwrap().unwrap();
    assert!(rep.replicas_moved > 0, "expected replicas moved");
    assert!(
        rep.blocks_compacted > 0,
        "expected online compaction to compact holes"
    );
    assert!(
        max_op_latency < Duration::from_secs(3),
        "concurrent R/W should not stall during online rebalance + compaction (max={max_op_latency:?})"
    );

    let blk0_after = std::fs::metadata(disks[0].join("zilog.blk")).unwrap().len();
    let blk1_after = std::fs::metadata(disks[1].join("zilog.blk")).unwrap().len();
    assert!(
        blk0_after + blk1_after < blk0_before + blk1_before + 10 * 128 * 1024,
        "compaction should reclaim/shrink holes on disk0/disk1 (before={} after={})",
        blk0_before + blk1_before,
        blk0_after + blk1_after
    );

    // Cold reopen verification: 100% byte-for-byte integrity across all files + hardlinks.
    let ro = ZilogFs::open_readonly(&cfg_path).unwrap();
    let st = ro.status();
    assert_eq!(st.missing_files, 0);
    assert_eq!(st.under_replicated_files, 0);
    for (vp, want) in expected.iter().chain(par_expected.iter()) {
        let got = ro.get(vp).unwrap();
        assert_eq!(&got, want, "data mismatch on {vp} after online compaction");
    }
}

#[test]
fn online_compaction_mid_cancel_leaves_zero_missing_blocks() {
    let (dir, cfg_path, _disks) = setup_cluster(2, 2);

    // Seed 40 x 1 MiB files (rf=2 -> 40 MiB on BOTH disk0 and disk1), then delete alternating
    // files (0, 2, 4, ..., 38) to create 20 MiB of real internal holes (> 1 batch of 16 MiB)
    // on both disks so online compaction spans multiple batches.
    let mut surviving: Vec<(String, Vec<u8>)> = Vec::new();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        for i in 0..40u8 {
            let vp = format!("/cancel_cmp/f_{i:02}.bin");
            let data: Vec<u8> = (0..(1024 * 1024))
                .map(|j| ((j as u8).wrapping_mul(19)).wrapping_add(i))
                .collect();
            zfs.put(&vp, &data).unwrap();
            if i % 2 == 1 {
                surviving.push((vp, data));
            }
        }
        for i in (0..40u8).step_by(2) {
            zfs.delete_permanent(&format!("/cancel_cmp/f_{i:02}.bin"))
                .unwrap();
        }
    }

    // Run throttled online compaction (4 MiB/s) in background and cancel right in the middle.
    zilog_fs::jobs::clear_cancel();
    let cfg_bg = cfg_path.clone();
    let handle = std::thread::spawn(move || {
        ZilogFs::compact_all_active_disk_holes_online(&cfg_bg, Some(4), None)
    });

    std::thread::sleep(Duration::from_millis(300));
    zilog_fs::jobs::request_cancel();
    let res = handle.join().unwrap();
    zilog_fs::jobs::clear_cancel();

    assert!(
        matches!(res, Err(zilog_fs::ZilogError::Cancelled(_))),
        "expected graceful Cancelled mid-compaction, got {res:?}"
    );

    // Cold reopen: must have ZERO missing/under-replicated blocks and 100% intact data.
    let ro = ZilogFs::open_readonly(&cfg_path).unwrap();
    let st = ro.status();
    assert_eq!(st.missing_files, 0, "mid-cancel compaction must not cause missing blocks");
    assert_eq!(st.under_replicated_files, 0);
    for (vp, want) in &surviving {
        let got = ro.get(vp).unwrap();
        assert_eq!(&got, want, "data corruption on {vp} after mid-cancel compaction");
    }

    // Resuming compaction to completion after cancel must also succeed with 0 missing blocks.
    let _moved = ZilogFs::compact_all_active_disk_holes_online(&cfg_path, None, None).unwrap();
    let ro2 = ZilogFs::open_readonly(&cfg_path).unwrap();
    let st2 = ro2.status();
    assert_eq!(st2.missing_files, 0);
    assert_eq!(st2.under_replicated_files, 0);
    for (vp, want) in &surviving {
        let got = ro2.get(vp).unwrap();
        assert_eq!(&got, want, "data mismatch on {vp} after resumed compaction");
    }
    let _ = dir;
}

#[test]
fn online_compaction_clamps_to_actual_blk_eof_without_500_or_missing_blocks() {
    let (_dir, cfg_path, _disks) = setup_cluster(2, 2);

    let mut surviving: Vec<(String, Vec<u8>)> = Vec::new();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        for i in 0..12u8 {
            let vp = format!("/eof_cmp/f_{i:02}.bin");
            let data = vec![0x30u8.wrapping_add(i); 256 * 1024];
            zfs.put(&vp, &data).unwrap();
            if i % 2 == 1 {
                surviving.push((vp, data));
            }
        }
        for i in (0..12u8).step_by(2) {
            zfs.delete_permanent(&format!("/eof_cmp/f_{i:02}.bin"))
                .unwrap();
        }
    }

    // Simulate allocator `next_block` drifting 500 blocks past actual `zilog.blk` EOF
    // (as can happen after a sudden disk disconnect + ext4 journal recovery).
    {
        let mut meta = zilog_fs::ClusterMetadata::load_for_master(&cfg_path, &[]).unwrap();
        if let Some(alloc) = meta.allocators.get_mut("disk0") {
            alloc.next_block += 500;
        }
        meta.save_for_master_to_disk(&cfg_path).unwrap();
    }

    // Online compaction must clamp to actual `zilog.blk` EOF, succeed cleanly without UnexpectedEof,
    // and leave 0 missing blocks + 100% intact data.
    let moved = ZilogFs::compact_all_active_disk_holes_online(&cfg_path, None, None).unwrap();
    assert!(moved > 0, "expected compaction to move valid tail blocks");

    let ro = ZilogFs::open_readonly(&cfg_path).unwrap();
    let st = ro.status();
    assert_eq!(st.missing_files, 0);
    assert_eq!(st.under_replicated_files, 0);
    for (vp, want) in &surviving {
        let got = ro.get(vp).unwrap();
        assert_eq!(&got, want, "data mismatch on {vp} after EOF-clamped compaction");
    }
}

#[test]
fn online_rebalance_moves_ec_2_1_shards_and_preserves_integrity_and_hardlinks() {
    let (dir, cfg_path, _disks) = setup_cluster(3, 2);
    {
        let mut c = zilog_fs::ZilogConfig::load(&cfg_path).unwrap();
        c.ec_data_shards = 2;
        c.ec_parity_shards = 1;
        c.ec_min_size_mb = 0;
        c.save(&cfg_path).unwrap();
    }

    // Seed 6 EC 2+1 files (512 KiB each) + 1 hardlink on disk0..disk2.
    let mut expected: Vec<(String, Vec<u8>)> = Vec::new();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        for i in 0..6u8 {
            let vp = format!("/ec/file_{i:02}.bin");
            let data: Vec<u8> = (0..(512 * 1024))
                .map(|j| ((j as u8).wrapping_mul(37)).wrapping_add(i.wrapping_mul(11)))
                .collect();
            zfs.put(&vp, &data).unwrap();
            expected.push((vp, data));
        }
        zfs.hardlink("/ec/file_00.bin", "/ec/file_00_hl.bin")
            .unwrap();
        let hl_data = expected[0].1.clone();
        expected.push(("/ec/file_00_hl.bin".to_string(), hl_data));
    }

    // Confirm files are stored as EC 2+1 on disk0..disk2.
    {
        let meta = zilog_fs::ClusterMetadata::load_for_master(&cfg_path, &[]).unwrap();
        let e0 = meta.files.get("ec/file_00.bin").unwrap();
        assert!(
            !e0.chunks.is_empty() && e0.chunks[0].ec.is_some(),
            "expected EC 2+1 chunks before rebalance"
        );
    }

    // Add 2 fresh empty disks (disk3, disk4) simulating 3 -> 5 disk expansion.
    for name in ["disk3", "disk4"] {
        let d = dir.path().join(name);
        std::fs::create_dir_all(&d).unwrap();
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        zfs.recom(name, Some(d)).unwrap();
    }

    // Run online rebalance WITH online compaction.
    let rep =
        ZilogFs::rebalance_online_with_options(&cfg_path, false, Some(100), false, None).unwrap();
    assert!(
        rep.replicas_moved > 0,
        "expected EC shards to move onto disk3/disk4, got replicas_moved=0"
    );

    // Verify metadata invariants:
    // - disk3 and disk4 both hold EC shards
    // - Every EC chunk has 3 distinct disks and shard indices {0, 1, 2}
    // - Hardlink sibling has identical replica_blocks & ec_shard_index
    {
        let meta = zilog_fs::ClusterMetadata::load_for_master(&cfg_path, &[]).unwrap();
        let mut disk_shards: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();
        for (vp, entry) in &meta.files {
            for c in &entry.chunks {
                if let Some(ref stripe) = c.ec {
                    let expected_shards = stripe.data_shards + stripe.parity_shards;
                    assert_eq!(
                        c.replica_blocks.len(),
                        expected_shards,
                        "{vp} EC chunk replica_blocks count mismatch"
                    );
                    assert_eq!(
                        c.ec_shard_index.len(),
                        expected_shards,
                        "{vp} EC chunk ec_shard_index count mismatch"
                    );
                    let mut seen_idx: Vec<usize> = c.ec_shard_index.values().copied().collect();
                    seen_idx.sort_unstable();
                    assert_eq!(
                        seen_idx,
                        vec![0, 1, 2],
                        "{vp} EC chunk must preserve shard indices 0,1,2"
                    );
                    for disk_id in c.replica_blocks.keys() {
                        assert!(
                            c.ec_shard_index.contains_key(disk_id),
                            "{vp} replica_blocks key {disk_id} missing from ec_shard_index"
                        );
                        *disk_shards.entry(disk_id.clone()).or_default() += 1;
                    }
                }
            }
        }
        assert!(
            disk_shards.get("disk3").copied().unwrap_or(0) > 0,
            "expected EC shards rebalanced onto disk3: {disk_shards:?}"
        );
        assert!(
            disk_shards.get("disk4").copied().unwrap_or(0) > 0,
            "expected EC shards rebalanced onto disk4: {disk_shards:?}"
        );

        let p0 = meta.files.get("ec/file_00.bin").unwrap();
        let hl = meta.files.get("ec/file_00_hl.bin").unwrap();
        assert_eq!(p0.chunks[0].replica_blocks, hl.chunks[0].replica_blocks);
        assert_eq!(p0.chunks[0].ec_shard_index, hl.chunks[0].ec_shard_index);
    }

    // Verify 0 missing/under-replicated and bit-for-bit integrity on all files + hardlink.
    let ro = ZilogFs::open_readonly(&cfg_path).unwrap();
    let st = ro.status();
    assert_eq!(st.missing_files, 0);
    assert_eq!(st.under_replicated_files, 0);
    for (vp, want) in &expected {
        let got = ro.get(vp).unwrap();
        assert_eq!(&got, want, "EC data mismatch on {vp} after rebalance");
    }

    // Degraded read check: wipe disk0's zilog.blk and verify EC 2+1 still decodes every file!
    let _ = std::fs::remove_file(dir.path().join("disk0").join("zilog.blk"));
    let ro_deg = ZilogFs::open_readonly(&cfg_path).unwrap();
    for (vp, want) in &expected {
        let got = ro_deg.get(vp).unwrap();
        assert_eq!(
            &got, want,
            "EC degraded read mismatch on {vp} after disk0 failure post-rebalance"
        );
    }
}

#[test]
fn online_rebalance_ec_mid_cancel_zero_missing_blocks() {
    let (dir, cfg_path, _disks) = setup_cluster(3, 2);
    {
        let mut c = zilog_fs::ZilogConfig::load(&cfg_path).unwrap();
        c.ec_data_shards = 2;
        c.ec_parity_shards = 1;
        c.ec_min_size_mb = 0;
        c.save(&cfg_path).unwrap();
    }

    let mut expected: Vec<(String, Vec<u8>)> = Vec::new();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        for i in 0..8u8 {
            let vp = format!("/ec_cancel/f_{i:02}.bin");
            let data: Vec<u8> = (0..(512 * 1024))
                .map(|j| ((j as u8).wrapping_mul(19)).wrapping_add(i))
                .collect();
            zfs.put(&vp, &data).unwrap();
            expected.push((vp, data));
        }
    }

    let d3 = dir.path().join("disk3");
    std::fs::create_dir_all(&d3).unwrap();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        zfs.recom("disk3", Some(d3)).unwrap();
    }

    // Throttle to 2 MiB/s and cancel mid-flight.
    zilog_fs::jobs::clear_cancel();
    let cfg_bg = cfg_path.clone();
    let handle = std::thread::spawn(move || {
        ZilogFs::rebalance_online_with_options(&cfg_bg, true, Some(2), false, None)
    });
    std::thread::sleep(Duration::from_millis(250));
    zilog_fs::jobs::request_cancel();
    let res = handle.join().unwrap();
    zilog_fs::jobs::clear_cancel();

    assert!(
        matches!(res, Err(zilog_fs::ZilogError::Cancelled(_))),
        "expected graceful Cancelled mid EC rebalance, got {res:?}"
    );

    let ro = ZilogFs::open_readonly(&cfg_path).unwrap();
    let st = ro.status();
    assert_eq!(st.missing_files, 0, "mid-cancel EC rebalance must have 0 missing blocks");
    assert_eq!(st.under_replicated_files, 0);
    for (vp, want) in &expected {
        let got = ro.get(vp).unwrap();
        assert_eq!(&got, want, "data corruption on {vp} after mid-cancel EC rebalance");
    }

    // Resume EC rebalance to completion and verify again.
    let rep =
        ZilogFs::rebalance_online_with_options(&cfg_path, true, None, false, None).unwrap();
    assert!(rep.replicas_moved > 0);
    let ro2 = ZilogFs::open_readonly(&cfg_path).unwrap();
    let st2 = ro2.status();
    assert_eq!(st2.missing_files, 0);
    assert_eq!(st2.under_replicated_files, 0);
    for (vp, want) in &expected {
        let got = ro2.get(vp).unwrap();
        assert_eq!(&got, want, "data mismatch on {vp} after resumed EC rebalance");
    }
}

#[test]
fn parallel_subbatch_rebalance_and_two_pointer_compaction_zero_missing_zero_under_replicated() {
    let (tmp, cfg_path, _disks) = setup_cluster(2, 2);
    let d2 = tmp.path().join("disk2");
    let d3 = tmp.path().join("disk3");
    std::fs::create_dir_all(&d2).unwrap();
    std::fs::create_dir_all(&d3).unwrap();

    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        for i in 0..48usize {
            let payload: Vec<u8> = (0usize..(24 * 1024))
                .map(|b| ((b.wrapping_mul(17) + i * 29) & 0xff) as u8)
                .collect();
            zfs.put(&format!("batch/f_{i:02}.bin"), &payload).unwrap();
        }
        zfs.recom("disk2", Some(d2.clone())).unwrap();
        zfs.recom("disk3", Some(d3.clone())).unwrap();
    }

    let rep =
        ZilogFs::rebalance_online_with_options(&cfg_path, false, None, false, None).unwrap();
    assert!(rep.replicas_moved >= 20, "expected >= 20 moves, got {}", rep.replicas_moved);
    assert!(
        rep.blocks_compacted > 0,
        "expected two-pointer online compaction to reclaim holes"
    );

    let ro = ZilogFs::open_readonly(&cfg_path).unwrap();
    let st = ro.status();
    assert_eq!(st.missing_files, 0, "must have 0 missing files");
    assert_eq!(st.under_replicated_files, 0, "must have 0 under-replicated files");
    assert_eq!(st.total_files, 48);

    // Every single file must read back byte-for-byte identical.
    for i in 0..48usize {
        let want: Vec<u8> = (0usize..(24 * 1024))
            .map(|b| ((b.wrapping_mul(17) + i * 29) & 0xff) as u8)
            .collect();
        let got = ro.get(&format!("batch/f_{i:02}.bin")).unwrap();
        assert_eq!(got, want, "data mismatch on batch/f_{i:02}.bin");
    }
}

#[test]
fn master_control_api_sync_runs_in_ram_and_repairs_under_replicated_zero_missing() {
    let (_tmp, cfg_path, disks) = setup_cluster(3, 2);
    let d2 = &disks[2];

    let mut expected = Vec::new();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        for i in 0..12usize {
            let vp = format!("sync_api/f_{i:02}.bin");
            let data: Vec<u8> = (0usize..(16 * 1024))
                .map(|b| ((b + i * 43) & 0xff) as u8)
                .collect();
            zfs.put(&vp, &data).unwrap();
            expected.push((vp, data));
        }
    }

    // Corrupt/truncate disk2's zilog.blk to simulate a wiped disk needing sync repair.
    std::fs::write(d2.join("zilog.blk"), b"").unwrap();

    // Pick ephemeral ports for S3 + Control API.
    let s3_port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let ctrl_port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let s3_addr = format!("127.0.0.1:{s3_port}");
    let ctrl_addr = format!("127.0.0.1:{ctrl_port}");
    let cfg_bg = cfg_path.clone();
    std::thread::spawn(move || {
        let _ = zilog_fs::s3::serve_master(&s3_addr, Some(&ctrl_addr), &cfg_bg, 0);
    });

    // Wait for control server ping.
    let ping_url = format!("http://127.0.0.1:{ctrl_port}/cluster/ping");
    let mut up = false;
    for _ in 0..50 {
        if ureq::get(&ping_url).call().is_ok() {
            up = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(up, "master control server did not come up");

    // Trigger `/cluster/sync` (fast=true) and poll `/cluster/sync/status`.
    let token = zilog_fs::ZilogConfig::load(&cfg_path)
        .unwrap()
        .cluster_token;
    let start_url = format!("http://127.0.0.1:{ctrl_port}/cluster/sync");
    let status_url = format!("http://127.0.0.1:{ctrl_port}/cluster/sync/status");
    // Unauthenticated request must be rejected with 401 when cluster_token is set.
    if !token.is_empty() {
        let unauth = ureq::post(&start_url)
            .set("Content-Type", "application/json")
            .send_string(r#"{"fast":true}"#);
        assert!(matches!(unauth, Err(ureq::Error::Status(401, _))));
    }
    let resp = ureq::post(&start_url)
        .set("Content-Type", "application/json")
        .set("X-Zilog-Token", &token)
        .send_string(r#"{"fast":true}"#)
        .unwrap();
    assert_eq!(resp.status(), 202);

    let mut final_json: Option<serde_json::Value> = None;
    for _ in 0..100 {
        let body = ureq::get(&status_url)
            .set("X-Zilog-Token", &token)
            .call()
            .unwrap()
            .into_string()
            .unwrap();
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        if v["done"].as_bool() == Some(true) && v["running"].as_bool() == Some(false) {
            final_json = Some(v);
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let st_json = final_json.expect("master /cluster/sync did not finish in time");
    assert_eq!(st_json["cancelled"].as_bool(), Some(false));
    assert!(st_json["error"].is_null(), "sync error: {:?}", st_json["error"]);
    assert!(
        st_json["replicas_created"].as_u64().unwrap_or(0) > 0,
        "expected sync to repair replicas on wiped disk2, got {st_json}"
    );
    assert_eq!(st_json["under_replicated_remaining"].as_u64(), Some(0));

    let ro = ZilogFs::open_readonly(&cfg_path).unwrap();
    let st = ro.status();
    assert_eq!(st.missing_files, 0);
    assert_eq!(st.under_replicated_files, 0);
    for (vp, want) in &expected {
        assert_eq!(&ro.get(vp).unwrap(), want, "data mismatch on {vp} after /cluster/sync");
    }
}


