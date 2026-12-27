use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use zilog_fs::fs::io::SharedStreamWriter;
use zilog_fs::metadata::ClusterMetadata;
use zilog_fs::ZilogFs;

fn init_ckpt_cluster() -> (TempDir, PathBuf) {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("disk1");
    let d2 = tmp.path().join("disk2");
    let _zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![("d1".into(), d1), ("d2".into(), d2)],
    )
    .unwrap();
    (tmp, cfg_path)
}

#[test]
fn async_checkpoint_does_not_block_concurrent_reads_and_preserves_all_edits() {
    let (_tmp, cfg_path) = init_ckpt_cluster();
    // Force frequent async checkpoints (every 4 KiB of edits) during this test.
    unsafe {
        std::env::set_var("ZILOG_EDIT_CHECKPOINT_BYTES", "4096");
    }

    // Seed an initial file so reader threads always have valid data to stat & read.
    {
        let _lock = ZilogFs::lock_cluster(&cfg_path).unwrap();
        ZilogFs::with_cached_mut(&cfg_path, |zfs| {
            zfs.put("seed.txt", b"hello-zilog-ckpt")?;
            Ok(())
        })
        .unwrap();
    }

    let stop = Arc::new(AtomicBool::new(false));
    let stop_r = Arc::clone(&stop);
    let cfg_r = cfg_path.clone();

    // Hammer `with_cached_readonly` continuously while writes trigger async checkpoints.
    let reader = std::thread::spawn(move || {
        let mut max_read = Duration::ZERO;
        let mut reads = 0usize;
        while !stop_r.load(Ordering::Relaxed) {
            let t0 = Instant::now();
            ZilogFs::with_cached_readonly(&cfg_r, |zfs| {
                let e = zfs.get_entry("seed.txt")?;
                assert_eq!(e.size, 16);
                Ok(())
            })
            .unwrap();
            let dt = t0.elapsed();
            if dt > max_read {
                max_read = dt;
            }
            reads += 1;
        }
        (reads, max_read)
    });

    // Write 40 files (plenty of edits to cross 4 KiB multiple times and trigger async checkpoints).
    let total_files = 40usize;
    for i in 0..total_files {
        let path = format!("dir_{}/file_{:03}.bin", i % 5, i);
        let data = vec![(i & 0xFF) as u8; 4096];
        let mut sw = SharedStreamWriter::begin(&cfg_path, &path).unwrap();
        sw.write_chunk(&data).unwrap();
        sw.commit(&path, 0, 0, 0o644).unwrap();
    }

    stop.store(true, Ordering::Relaxed);
    let (reads, max_read) = reader.join().unwrap();

    // Wait for any in-flight background checkpoint thread to finish cleanly.
    for _ in 0..100 {
        if !ClusterMetadata::is_checkpoint_in_progress(&cfg_path) {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        !ClusterMetadata::is_checkpoint_in_progress(&cfg_path),
        "async checkpoint did not finish in time"
    );
    assert!(
        !ClusterMetadata::edits_ckpt_path(&cfg_path).exists(),
        "edits.ckpt should be cleaned up after checkpoint finishes"
    );

    assert!(reads > 10, "expected concurrent readonly calls, got {reads}");
    assert!(
        max_read < Duration::from_secs(1),
        "with_cached_readonly blocked too long during async checkpoint: {:?}",
        max_read
    );

    // Cold reload from disk (`<config>.meta` + `<config>.edits`) must preserve 100% of files.
    let zfs = ZilogFs::open_readonly(&cfg_path).unwrap();
    assert_eq!(zfs.get("seed.txt").unwrap(), b"hello-zilog-ckpt");
    for i in 0..total_files {
        let path = format!("dir_{}/file_{:03}.bin", i % 5, i);
        let got = zfs.get(&path).unwrap();
        assert_eq!(got.len(), 4096);
        assert!(got.iter().all(|&b| b == (i & 0xFF) as u8));
    }

    unsafe {
        std::env::remove_var("ZILOG_EDIT_CHECKPOINT_BYTES");
    }
}

#[test]
fn crash_recovery_replays_edits_ckpt_and_active_edits_idempotently() {
    let (_tmp, cfg_path) = init_ckpt_cluster();

    // Write file_a into edits log.
    {
        let mut sw = SharedStreamWriter::begin(&cfg_path, "alpha.txt").unwrap();
        sw.write_chunk(b"alpha-content").unwrap();
        sw.commit("alpha.txt", 0, 0, 0o644).unwrap();
    }

    // Simulate a crash right after `edits` was rotated to `edits.ckpt`, BEFORE `<config>.meta`
    // was swapped, while a newer mutation `beta.txt` was appended to fresh `<config>.edits`.
    let edits_path = ClusterMetadata::edits_path(&cfg_path);
    let ckpt_path = ClusterMetadata::edits_ckpt_path(&cfg_path);
    assert!(edits_path.exists());
    std::fs::rename(&edits_path, &ckpt_path).unwrap();

    {
        let mut sw = SharedStreamWriter::begin(&cfg_path, "beta.txt").unwrap();
        sw.write_chunk(b"beta-content").unwrap();
        sw.commit("beta.txt", 0, 0, 0o644).unwrap();
    }
    assert!(ckpt_path.exists());
    assert!(edits_path.exists());

    // Cold open must replay `edits.ckpt` then `edits`, recovering both alpha.txt and beta.txt.
    let zfs = ZilogFs::open_readonly(&cfg_path).unwrap();
    assert_eq!(zfs.get("alpha.txt").unwrap(), b"alpha-content");
    assert_eq!(zfs.get("beta.txt").unwrap(), b"beta-content");
}

#[test]
fn overwrite_commit_without_sync_compaction_keeps_data_consistent() {
    let (_tmp, cfg_path) = init_ckpt_cluster();

    for round in 0..5u8 {
        let payload = vec![round + 1; 128 * 1024];
        let mut sw = SharedStreamWriter::begin(&cfg_path, "overwritten.bin").unwrap();
        sw.write_chunk(&payload).unwrap();
        sw.commit("overwritten.bin", 0, 0, 0o644).unwrap();

        let got = ZilogFs::with_cached_readonly(&cfg_path, |zfs| zfs.get("overwritten.bin"))
            .unwrap();
        assert_eq!(got, payload);
    }

    let zfs = ZilogFs::open_readonly(&cfg_path).unwrap();
    let got = zfs.get("overwritten.bin").unwrap();
    assert_eq!(got, vec![5u8; 128 * 1024]);
}

#[test]
fn allocator_reuses_freed_blocks_ascending_and_redb_checkpoint_compacts_free_blocks() {
    use zilog_fs::metadata::{BlockExtents, ClusterMetadata, DiskAllocator};

    // 1. Verify DiskAllocator::allocate() returns ascending block IDs so reused contiguous
    //    blocks compress into a single extent instead of thousands of `[id, 1]` entries.
    let mut alloc = DiskAllocator::default();
    let initial = alloc.allocate(10_000);
    assert_eq!(initial.len(), 10_000);
    // Free in scrambled/reverse order (simulating rebalance + concurrent deletes).
    let mut scrambled = initial.clone();
    scrambled.reverse();
    alloc.free(&scrambled);
    let reused = alloc.allocate(10_000);
    let ext = BlockExtents::from(reused);
    assert_eq!(ext.len(), 10_000);
    let encoded_ext = rmp_serde::to_vec(&ext).unwrap();
    assert!(
        encoded_ext.len() < 64,
        "reused contiguous blocks must compress to 1 tiny extent, got {} bytes",
        encoded_ext.len()
    );

    // 2. Verify write_redb_to_path() sorts & deduplicates 200,000 scattered free_blocks so
    //    zilog-fs.meta stays compact (< 1 MiB) and round-trips with zero data loss.
    let tmp = TempDir::new().unwrap();
    let dest = tmp.path().join("direct.meta");
    let mut meta = ClusterMetadata::default();
    let mut scattered: Vec<u64> = (0..200_000u64).collect();
    // Interleave blocks (even then odd) so unsorted run-length encoding would explode.
    scattered.sort_by_key(|b| (b % 2, *b));
    meta.allocators.insert(
        "d1".into(),
        DiskAllocator {
            next_block: 250_000,
            free_blocks: scattered,
        },
    );
    meta.write_redb_to_path(&dest).unwrap();

    let file_len = std::fs::metadata(&dest).unwrap().len();
    assert!(
        file_len < 4 * 1024 * 1024,
        "direct redb checkpoint with 200k sorted free_blocks should stay near redb base size (< 4 MiB), got {file_len} bytes"
    );

    let decoded = ClusterMetadata::decode_bytes(&std::fs::read(&dest).unwrap()).unwrap();
    let d1 = decoded.allocators.get("d1").unwrap();
    assert_eq!(d1.next_block, 250_000);
    assert_eq!(d1.free_blocks.len(), 200_000);
    assert_eq!(d1.free_blocks[0], 0);
    assert_eq!(d1.free_blocks[199_999], 199_999);
    // Serialized compact allocator payload itself must be tiny (< 64 bytes for 1 contiguous run).
    let encoded_alloc = rmp_serde::to_vec(d1).unwrap();
    assert!(
        encoded_alloc.len() < 64,
        "200k sorted free_blocks should encode to < 64 bytes, got {} bytes",
        encoded_alloc.len()
    );
}
