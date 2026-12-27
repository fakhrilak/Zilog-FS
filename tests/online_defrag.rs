use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use tempfile::tempdir;
use zilog_fs::ZilogFs;

fn setup_cluster(disk_count: usize, rf: usize) -> (tempfile::TempDir, PathBuf) {
    let dir = tempdir().unwrap();
    let cfg_path = dir.path().join("zilog-fs.toml");
    let mut tuples = Vec::new();
    for i in 0..disk_count {
        let d = dir.path().join(format!("disk{i}"));
        std::fs::create_dir_all(&d).unwrap();
        tuples.push((format!("disk{i}"), d));
    }
    ZilogFs::init(&cfg_path, rf, 1, tuples).unwrap();
    (dir, cfg_path)
}

/// Deliberately creates checkerboard 1-block holes so subsequent multi-block files are
/// allocated across hundreds of non-contiguous `[blk, 1]` runs.
fn create_checkerboard_holes(cfg_path: &PathBuf, hole_pairs: usize) {
    let mut zfs = ZilogFs::open(cfg_path).unwrap();
    let one_block = vec![0x42u8; 4096];
    for i in 0..(hole_pairs * 2) {
        zfs.put(&format!("/cb/b_{i:04}.bin"), &one_block).unwrap();
    }
    for i in (0..(hole_pairs * 2)).step_by(2) {
        zfs.delete_permanent(&format!("/cb/b_{i:04}.bin")).unwrap();
    }
}

#[test]
fn online_defrag_collapses_fragmented_extents_with_hardlinks_and_parallel_rw() {
    let (dir, cfg_path) = setup_cluster(2, 2);

    // Create 300 alternating 1-block holes so new 512 KiB files (128 blocks) get 128 separate runs.
    create_checkerboard_holes(&cfg_path, 300);

    let mut expected: Vec<(String, Vec<u8>)> = Vec::new();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        for i in 0..4u8 {
            let vp = format!("/frag/f_{i:02}.bin");
            let data: Vec<u8> = (0..(512 * 1024))
                .map(|j| ((j as u8).wrapping_mul(37)).wrapping_add(i))
                .collect();
            zfs.put(&vp, &data).unwrap();
            expected.push((vp, data));
        }
        // Create hardlink to fragmented file f_00.bin.
        zfs.hardlink("/frag/f_00.bin", "/frag/f_00_hl.bin").unwrap();
        expected.push(("/frag/f_00_hl.bin".into(), expected[0].1.clone()));
    }

    // Confirm files are genuinely fragmented before defrag.
    {
        let ro = ZilogFs::open_readonly(&cfg_path).unwrap();
        let e0 = ro.metadata().files.get("frag/f_00.bin").unwrap();
        let max_runs = e0
            .replica_blocks
            .values()
            .map(|b| b.runs.len())
            .max()
            .unwrap_or(0);
        assert!(
            max_runs >= 50,
            "expected fragmented test file with >= 50 runs, got {max_runs}"
        );
    }

    // Run online defrag in background while foreground performs parallel writes and reads.
    let done = Arc::new(AtomicBool::new(false));
    let done_bg = Arc::clone(&done);
    let cfg_bg = cfg_path.clone();
    let handle = std::thread::spawn(move || {
        let rep = ZilogFs::defrag_online_with_options(&cfg_bg, 8, Some(25), false, None);
        done_bg.store(true, Ordering::Release);
        rep
    });

    let mut par_expected: Vec<(String, Vec<u8>)> = Vec::new();
    let mut max_op_latency = Duration::ZERO;
    for i in 0..8u8 {
        let t0 = Instant::now();
        let vp = format!("/par_dfg/p_{i:02}.bin");
        let data = vec![0x70u8.wrapping_add(i); 64 * 1024];
        let tmp = dir.path().join(format!("p_{i}.tmp"));
        std::fs::write(&tmp, &data).unwrap();
        ZilogFs::put_file_shared(&cfg_path, &vp, &tmp, 0, 0, 0o644).unwrap();
        let got =
            ZilogFs::with_cached_readonly(&cfg_path, |ro| ro.get("/frag/f_00_hl.bin")).unwrap();
        assert_eq!(got, expected[0].1);
        let dt = t0.elapsed();
        if dt > max_op_latency {
            max_op_latency = dt;
        }
        par_expected.push((vp, data));
    }

    let rep = handle.join().unwrap().unwrap();
    assert!(rep.replicas_defragged >= 4, "expected >= 4 defragged replicas");
    assert!(rep.extents_before >= 100);
    assert!(
        rep.extents_after < rep.extents_before,
        "extents should shrink: {} -> {}",
        rep.extents_before,
        rep.extents_after
    );
    assert!(
        max_op_latency < Duration::from_secs(3),
        "parallel R/W should not stall during online defrag (max={max_op_latency:?})"
    );

    // Cold reopen: 0 missing blocks, 1 extent per defragged file, hardlink siblings identical,
    // and 100% byte-for-byte integrity across every file.
    let ro = ZilogFs::open_readonly(&cfg_path).unwrap();
    let st = ro.status();
    assert_eq!(st.missing_files, 0, "defrag must leave 0 missing blocks");
    assert_eq!(st.under_replicated_files, 0);

    let e0 = ro.metadata().files.get("frag/f_00.bin").unwrap();
    let e0_hl = ro.metadata().files.get("frag/f_00_hl.bin").unwrap();
    assert_eq!(e0.replica_blocks, e0_hl.replica_blocks);
    for blocks in e0.replica_blocks.values() {
        assert_eq!(
            blocks.runs.len(),
            1,
            "defragged replica should collapse to 1 contiguous extent"
        );
    }

    for (vp, want) in expected.iter().chain(par_expected.iter()) {
        let got = ro.get(vp).unwrap();
        assert_eq!(&got, want, "data mismatch on {vp} after online defrag");
    }
}

#[test]
fn online_defrag_mid_cancel_leaves_zero_missing_blocks_and_resumes_cleanly() {
    let (_dir, cfg_path) = setup_cluster(2, 2);

    // Create 400 alternating 1-block holes, then write 8 x 512 KiB fragmented files.
    create_checkerboard_holes(&cfg_path, 400);

    let mut expected: Vec<(String, Vec<u8>)> = Vec::new();
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        for i in 0..8u8 {
            let vp = format!("/cfrag/f_{i:02}.bin");
            let data: Vec<u8> = (0..(512 * 1024))
                .map(|j| ((j as u8).wrapping_mul(23)).wrapping_add(i))
                .collect();
            zfs.put(&vp, &data).unwrap();
            expected.push((vp, data));
        }
    }

    // Run throttled online defrag (2 MiB/s) and cancel mid-way.
    zilog_fs::jobs::clear_cancel();
    let cfg_bg = cfg_path.clone();
    let handle = std::thread::spawn(move || {
        ZilogFs::defrag_online_with_options(&cfg_bg, 8, Some(2), false, None)
    });

    std::thread::sleep(Duration::from_millis(300));
    zilog_fs::jobs::request_cancel();
    let res = handle.join().unwrap();
    zilog_fs::jobs::clear_cancel();

    assert!(
        matches!(res, Err(zilog_fs::ZilogError::Cancelled(_))),
        "expected graceful Cancelled mid-defrag, got {res:?}"
    );

    // Cold reopen after mid-cancel: MUST have 0 missing blocks and 100% intact data.
    let ro = ZilogFs::open_readonly(&cfg_path).unwrap();
    let st = ro.status();
    assert_eq!(st.missing_files, 0, "mid-cancel defrag must not cause missing blocks");
    assert_eq!(st.under_replicated_files, 0);
    for (vp, want) in &expected {
        let got = ro.get(vp).unwrap();
        assert_eq!(&got, want, "data corruption on {vp} after mid-cancel defrag");
    }

    // Resume defrag to completion and verify all fragmented replicas collapse cleanly.
    let _rep = ZilogFs::defrag_online_with_options(&cfg_path, 8, None, false, None).unwrap();
    let ro2 = ZilogFs::open_readonly(&cfg_path).unwrap();
    let st2 = ro2.status();
    assert_eq!(st2.missing_files, 0);
    assert_eq!(st2.under_replicated_files, 0);
    for (vp, want) in &expected {
        let got = ro2.get(vp).unwrap();
        assert_eq!(&got, want, "data mismatch on {vp} after resumed defrag");
    }
}
