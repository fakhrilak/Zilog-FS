use nfsserve::nfs::{filename3, sattr3};
use nfsserve::vfs::NFSFileSystem;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use zilog_fs::nfs::{ZilogNfs, DEFAULT_MAX_CONCURRENT_FLUSHES};
use zilog_fs::ZilogFs;

fn init_test_cluster() -> (TempDir, std::path::PathBuf) {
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
    let cfg_txt = std::fs::read_to_string(&cfg_path).unwrap();
    std::fs::write(&cfg_path, format!("nfs_flush_idle_secs = 2\n{cfg_txt}")).unwrap();
    (tmp, cfg_path)
}

#[test]
fn default_and_clamped_flush_permits() {
    let (_tmp, cfg_path) = init_test_cluster();

    let nfs_default = ZilogNfs::new(&cfg_path);
    assert_eq!(
        nfs_default.available_flush_permits(),
        DEFAULT_MAX_CONCURRENT_FLUSHES
    );

    // Zero must clamp to at least 1 so flushes can never deadlock.
    let nfs_zero = ZilogNfs::new_with_max_flushes(&cfg_path, 0);
    assert_eq!(nfs_zero.available_flush_permits(), 1);
}

#[tokio::test]
async fn concurrent_rename_flushes_and_reads_stay_consistent() {
    let (_tmp, cfg_path) = init_test_cluster();

    // Seed a "video" file to confirm concurrent reads remain unaffected during write bursts.
    let seed_payload = vec![0xABu8; 64 * 1024];
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        zfs.put("immich/video.mp4", &seed_payload).unwrap();
    }

    let max_flushes = 2;
    let nfs = Arc::new(ZilogNfs::new_with_max_flushes(&cfg_path, max_flushes));
    let root = nfs.root_dir();

    let immich_id = nfs
        .lookup(root, &filename3::from(b"immich".to_vec()))
        .await
        .unwrap();
    let video_id = nfs
        .lookup(immich_id, &filename3::from(b"video.mp4".to_vec()))
        .await
        .unwrap();

    // Simulate an rsync burst: create tmp -> write -> rename concurrently for 12 files,
    // while reading the existing video file concurrently.
    let mut handles = Vec::new();
    for i in 0..12usize {
        let nfs_cl = Arc::clone(&nfs);
        handles.push(tokio::spawn(async move {
            let tmp_name = filename3::from(format!("file-{i}.bin.tmp").into_bytes());
            let final_name = filename3::from(format!("file-{i}.bin").into_bytes());
            let payload = vec![(i as u8).wrapping_add(1); 32 * 1024];

            let (fid, _) = nfs_cl
                .create(root, &tmp_name, sattr3::default())
                .await
                .unwrap();
            nfs_cl.write(fid, 0, &payload).await.unwrap();
            nfs_cl
                .rename(root, &tmp_name, root, &final_name)
                .await
                .unwrap();
            (i, payload)
        }));
    }

    // Concurrent reads should succeed immediately without waiting on flush permits.
    let nfs_read = Arc::clone(&nfs);
    let read_handle = tokio::spawn(async move {
        for _ in 0..6 {
            let (chunk, eof) = nfs_read.read(video_id, 0, 16 * 1024).await.unwrap();
            assert_eq!(chunk.len(), 16 * 1024);
            assert!(!eof);
            assert!(chunk.iter().all(|&b| b == 0xAB));
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });

    read_handle.await.unwrap();

    let mut expected = Vec::new();
    for h in handles {
        expected.push(h.await.unwrap());
    }

    // Renamed files must be immediately readable via NFS even before background flush finishes.
    for (i, payload) in &expected {
        let final_name = filename3::from(format!("file-{i}.bin").into_bytes());
        let fid = nfs.lookup(root, &final_name).await.unwrap();
        let (data, eof) = nfs.read(fid, 0, payload.len() as u32).await.unwrap();
        assert!(eof);
        assert_eq!(&data, payload);
    }

    // Wait for background debounced flushes (gated by `flush_sem`) to persist all 12 files.
    let mut all_flushed = false;
    for _ in 0..80 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok(zfs) = ZilogFs::open_readonly(&cfg_path) {
            let done = expected
                .iter()
                .all(|(i, payload)| zfs.get(&format!("file-{i}.bin")).ok().as_ref() == Some(payload));
            if done {
                all_flushed = true;
                break;
            }
        }
    }
    assert!(all_flushed, "not all renamed files were flushed to ZilogFs in time");

    // All semaphore permits must be returned after the burst finishes (no permit leak).
    assert_eq!(nfs.available_flush_permits(), max_flushes);
}

#[tokio::test]
async fn debounced_write_flushes_cleanly_and_returns_permit() {
    let (_tmp, cfg_path) = init_test_cluster();
    let max_flushes = 1;
    let nfs = ZilogNfs::new_with_max_flushes(&cfg_path, max_flushes);
    let root = nfs.root_dir();

    let name = filename3::from(b"debounced.txt".to_vec());
    let payload = b"hello debounced flush".to_vec();
    let (fid, _) = nfs.create(root, &name, sattr3::default()).await.unwrap();
    nfs.write(fid, 0, &payload).await.unwrap();

    // Wait past the 3s debounce window for the background flush to complete.
    let mut flushed = false;
    for _ in 0..80 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok(zfs) = ZilogFs::open_readonly(&cfg_path)
            && let Ok(data) = zfs.get("debounced.txt")
        {
            assert_eq!(data, payload);
            flushed = true;
            break;
        }
    }
    assert!(flushed, "debounced file was not flushed in time");
    assert_eq!(nfs.available_flush_permits(), max_flushes);
}

#[tokio::test]
async fn concurrent_writes_and_recreate_leave_no_orphan_stage_files() {
    let (tmp, cfg_path) = init_test_cluster();
    let stage_root = tmp.path().join("stage_tmp");
    std::fs::create_dir_all(&stage_root).unwrap();
    {
        let mut cfg_txt = std::fs::read_to_string(&cfg_path).unwrap();
        cfg_txt.push_str(&format!("\ntmp_dir = \"{}\"\n", stage_root.display()));
        std::fs::write(&cfg_path, cfg_txt).unwrap();
    }

    // Seed an existing 128 KiB file so concurrent WRITE RPCs race to hydrate it.
    let initial = vec![0x11u8; 128 * 1024];
    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        zfs.put("shared.bin", &initial).unwrap();
    }

    let nfs = Arc::new(ZilogNfs::new_with_max_flushes(&cfg_path, 2));
    let root = nfs.root_dir();
    let fid = nfs
        .lookup(root, &filename3::from(b"shared.bin".to_vec()))
        .await
        .unwrap();

    // Fire 8 concurrent writes at non-overlapping 16 KiB offsets on the unstaged file.
    let mut handles = Vec::new();
    for i in 0..8usize {
        let nfs_cl = Arc::clone(&nfs);
        handles.push(tokio::spawn(async move {
            let chunk = vec![(0x20 + i) as u8; 16 * 1024];
            let _ = nfs_cl.write(fid, (i * 16 * 1024) as u64, &chunk).await;
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    // Also overwrite a staged file via repeated create() calls.
    let name = filename3::from(b"recreated.bin".to_vec());
    for i in 0..5u8 {
        let (cfid, _) = nfs.create(root, &name, sattr3::default()).await.unwrap();
        nfs.write(cfid, 0, &[i; 4096]).await.unwrap();
    }

    // Wait for debounced flushes to finish, then confirm zero stage-*.bin files remain.
    let count_stage_files = || {
        let mut count = 0usize;
        if let Ok(dirs) = std::fs::read_dir(&stage_root) {
            for d in dirs.flatten() {
                if let Ok(files) = std::fs::read_dir(d.path()) {
                    count += files.flatten().count();
                }
            }
        }
        count
    };

    let mut clean = false;
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if count_stage_files() == 0 {
            clean = true;
            break;
        }
    }
    assert!(
        clean,
        "expected 0 orphan stage files after flush, found {}",
        count_stage_files()
    );
    assert_eq!(nfs.available_flush_permits(), 2);
}
