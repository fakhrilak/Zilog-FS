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

#[test]
fn incremental_edits_replay_with_large_free_blocks_stays_fast_and_exact() {
    use std::collections::BTreeMap;
    use zilog_fs::metadata::{BlockExtents, ClusterMetadata, DiskAllocator, FileEntry, MetadataEdit};

    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");

    // Seed metadata with 200,000 scattered free blocks + 500 trailing free blocks.
    let mut scattered: Vec<u64> = (0u64..200_000).collect();
    scattered.extend(250_000u64..250_500);
    // Reverse so compact_tail must sort + dedup + pop trailing blocks without HashSet.
    scattered.reverse();
    scattered.push(42); // duplicate

    let mut alloc = DiskAllocator {
        next_block: 250_500,
        free_blocks: scattered,
    };
    let t0 = Instant::now();
    let new_next = alloc.compact_tail();
    assert_eq!(new_next, 250_000);
    assert_eq!(alloc.free_blocks.len(), 200_000);
    assert_eq!(alloc.free_blocks[0], 0);
    assert_eq!(alloc.free_blocks[199_999], 199_999);
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "compact_tail took too long: {:?}",
        t0.elapsed()
    );

    let mut meta = ClusterMetadata::default();
    meta.version = 1;
    meta.allocators.insert("d1".into(), alloc);
    meta.save_for_master(&cfg_path).unwrap();

    // Append 20 incremental edits one by one directly to `<config>.edits` (simulating active
    // NFS writes during sync, isolated from parallel tests' `ZILOG_EDIT_CHECKPOINT_BYTES`) and
    // replay each single edit incrementally via `replay_edits_from_offset`.
    let edits_path = ClusterMetadata::edits_path(&cfg_path);
    let append_raw_edit = |edit: &MetadataEdit| {
        use std::io::Write;
        let mut line = serde_json::to_string(edit).unwrap();
        line.push('\n');
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&edits_path)
            .unwrap();
        f.write_all(line.as_bytes()).unwrap();
    };
    let t_replay = Instant::now();
    let mut offset = 0u64;
    for i in 0u64..20 {
        let mut rep = BTreeMap::new();
        // Allocate 10 blocks from the front of `free_blocks` (i*10 .. i*10+10).
        rep.insert("d1".into(), BlockExtents::from((i * 10..i * 10 + 10).collect::<Vec<_>>()));
        let entry = FileEntry {
            virtual_path: format!("stream/f_{i}.bin"),
            size: 40960,
            sha256: format!("sha_{i}"),
            version: 1,
            replica_blocks: rep,
            chunks: Vec::new(),
            uid: 0,
            gid: 0,
            mode: 0o644,
            hardlink_id: None,
            symlink_target: None,
        };
        append_raw_edit(&MetadataEdit::UpsertFile {
            version: 2 + i * 2,
            entry,
            touched_dirs: Vec::new(),
            allocators: None,
        });
        offset = meta.replay_edits_from_offset(&cfg_path, offset).unwrap();

        // Delete every even file to also exercise `free_into_deltas` + `compact_tail`.
        if i % 2 == 0 {
            append_raw_edit(&MetadataEdit::DeleteFile {
                version: 3 + i * 2,
                virtual_path: format!("stream/f_{i}.bin"),
                allocators: None,
            });
            offset = meta.replay_edits_from_offset(&cfg_path, offset).unwrap();
        }
    }
    let max_replay = if cfg!(debug_assertions) {
        Duration::from_secs(20)
    } else {
        Duration::from_secs(2)
    };
    assert!(
        t_replay.elapsed() < max_replay,
        "20 incremental edit replays with 200k free_blocks took too long: {:?} (limit {:?})",
        t_replay.elapsed(),
        max_replay
    );

    // 10 odd files remain allocated (10 blocks each = 100 blocks removed from 200,000 free_blocks).
    let d1 = meta.allocators.get("d1").unwrap();
    assert_eq!(d1.free_blocks.len(), 200_000 - 100);
    assert_eq!(meta.files.len(), 10);
    // Even file blocks (0..10) were freed back; odd file blocks (10..20) remain allocated.
    assert!(d1.free_blocks.binary_search(&0).is_ok());
    assert!(d1.free_blocks.binary_search(&10).is_err());
    assert!(d1.free_blocks.binary_search(&19).is_err());
    assert!(d1.free_blocks.binary_search(&20).is_ok());
}
