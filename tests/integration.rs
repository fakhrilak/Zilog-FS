use std::fs;
use tempfile::TempDir;
use zilog_fs::{DiskState, ZilogConfig, ZilogError, ZilogFs};

#[test]
fn test_two_replicas_decom_one_stays_alive_and_recom_auto_syncs() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("custom/path/zilog-fs.toml");
    let d1 = tmp.path().join("mnt/disk_a");
    let d2 = tmp.path().join("mnt/disk_b");
    let d3 = tmp.path().join("mnt/disk_c_new");

    // 1. Init with replication = 2, min_replication = 1 on configurable disk paths
    let mut zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![("disk1".into(), d1.clone()), ("disk2".into(), d2.clone())],
    )
    .unwrap();

    // 2. Write files (replicated to both disk1 and disk2)
    let e1 = zfs.put("docs/hello.txt", b"hello zilog-fs").unwrap();
    assert_eq!(e1.replicas().len(), 2);

    // Verify metadata is stored on Master and disk directory only contains zilog.blk
    assert!(cfg_path.with_extension("meta").exists());
    assert!(d1.join("zilog.blk").exists());
    assert!(!d1.join("zilog.meta").exists());
    assert!(!d1.join("docs").exists());

    // 3. Decom disk1 -> cluster stays alive with disk2!
    let decom_report = zfs.decom("disk1").unwrap();
    assert_eq!(decom_report.disk_id, "disk1");
    assert_eq!(decom_report.active_disks_remaining, 1);

    // Reopen from config to verify persistence across restarts
    drop(zfs);
    let mut zfs = ZilogFs::open(&cfg_path).unwrap();
    assert_eq!(zfs.get("docs/hello.txt").unwrap(), b"hello zilog-fs");

    // New writes still succeed while running on 1 active disk (min_replication = 1)
    let e2 = zfs.put("logs/degraded.log", b"written while degraded").unwrap();
    assert_eq!(e2.replicas(), vec!["disk2".to_string()]);
    assert_eq!(zfs.status().under_replicated_files, 2);

    // 4. Attempting to decom the last remaining disk (disk2) must fail
    let err = zfs.decom("disk2").unwrap_err();
    assert!(matches!(
        err,
        ZilogError::CannotDecommissionBelowMin {
            min_replication: 1,
            active_after: 0,
            ..
        }
    ));

    // 5. Recommission a brand-new disk (disk3) -> auto-syncs all files to disk3!
    let sync_report = zfs.recom("disk3", Some(d3.clone())).unwrap();
    assert_eq!(sync_report.files_checked, 2);
    assert_eq!(sync_report.replicas_created, 2);
    assert_eq!(sync_report.under_replicated_remaining, 0);
    assert_eq!(zfs.status().under_replicated_files, 0);

    // 6. Prove disk3 truly has all data by decommissioning disk2 and reading from disk3!
    zfs.decom("disk2").unwrap();
    assert_eq!(zfs.get("docs/hello.txt").unwrap(), b"hello zilog-fs");
    assert_eq!(zfs.get("logs/degraded.log").unwrap(), b"written while degraded");
}

#[test]
fn test_decom_migrates_replica_when_spare_disk_exists() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");
    let d3 = tmp.path().join("d3");

    let mut zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![
            ("d1".into(), d1),
            ("d2".into(), d2),
            ("d3".into(), d3),
        ],
    )
    .unwrap();

    zfs.put("a.bin", b"alpha").unwrap();
    zfs.put("b.bin", b"beta").unwrap();
    zfs.put("c.bin", b"gamma").unwrap();

    // Decom d1: any file that was on d1 must be migrated so all files still have 2 replicas
    zfs.decom("d1").unwrap();
    let st = zfs.status();
    assert_eq!(st.active_disks.len(), 2);
    assert_eq!(st.under_replicated_files, 0);

    for entry in zfs.list() {
        assert_eq!(entry.replicas().len(), 2);
        assert!(!entry.replicas().contains(&"d1".to_string()));
    }
}

#[test]
fn test_corrupt_replica_fallback_and_sync_repair() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");

    let mut zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![("d1".into(), d1.clone()), ("d2".into(), d2.clone())],
    )
    .unwrap();

    let payload = vec![0xABu8; 10_000]; // spans multiple 4KiB blocks
    zfs.put("important.dat", &payload).unwrap();

    // Corrupt block 0 in d1's zilog.blk directly on disk
    let blk_path = d1.join("zilog.blk");
    let mut raw = fs::read(&blk_path).unwrap();
    raw[0] ^= 0xFF;
    fs::write(&blk_path, &raw).unwrap();

    // Reading still succeeds by falling back to healthy replica on d2
    assert_eq!(zfs.get("important.dat").unwrap(), payload);

    // Sync detects corruption on d1 and repairs it from d2
    let report = zfs.sync().unwrap();
    assert_eq!(report.replicas_created, 1);
    assert_eq!(zfs.get("important.dat").unwrap(), payload);
}

#[test]
fn test_config_rejects_min_replication_zero() {
    let err = ZilogConfig::new(1, 0, vec![]).unwrap_err();
    assert!(matches!(err, ZilogError::InvalidReplication { min: 1, .. }));
}

#[test]
fn test_recommission_previously_decommissioned_disk() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");

    let mut zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![("d1".into(), d1), ("d2".into(), d2)],
    )
    .unwrap();

    zfs.put("file1.txt", b"v1").unwrap();
    zfs.decom("d1").unwrap();
    zfs.put("file2.txt", b"v2").unwrap();

    // Recommission the same disk d1 back into service -> auto-syncs both file1.txt and file2.txt to d1
    let report = zfs.recom("d1", None).unwrap();
    assert_eq!(report.replicas_created, 2);
    assert_eq!(zfs.status().under_replicated_files, 0);
    assert!(zfs
        .config()
        .disks
        .iter()
        .all(|d| d.state == DiskState::Active));
}

#[test]
fn test_duplicate_disk_path_rejected() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");

    let mut zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![("d1".into(), d1.clone()), ("d2".into(), d2.clone())],
    )
    .unwrap();

    // Trying to point d1 to d2's path must fail and name d2 as the owner
    let err = zfs.recom("d1", Some(d2.clone())).unwrap_err();
    assert!(matches!(
        err,
        ZilogError::DiskPathAlreadyInUse { ref disk_id, .. } if disk_id == "d2"
    ));

    // Trying to add d3 with d2's path must also fail
    let err = zfs.recom("d3", Some(d2)).unwrap_err();
    assert!(matches!(err, ZilogError::DiskPathAlreadyInUse { .. }));
}

#[test]
fn test_streaming_put_file_get_to_writer_and_tail_truncate() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");
    let src_file = tmp.path().join("source.bin");

    let payload = vec![0x5Au8; 32_768]; // 8 blocks of 4KiB
    fs::write(&src_file, &payload).unwrap();

    let mut zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![("d1".into(), d1.clone()), ("d2".into(), d2.clone())],
    )
    .unwrap();

    zfs.put_file("big/source.bin", &src_file).unwrap();
    assert_eq!(fs::metadata(d1.join("zilog.blk")).unwrap().len(), 32_768);

    let mut out = Vec::new();
    let n = zfs.get_to_writer("big/source.bin", &mut out).unwrap();
    assert_eq!(n, 32_768);
    assert_eq!(out, payload);

    // Moving to .Trash keeps blocks; permanent delete / empty_trash reclaims them
    zfs.delete("big/source.bin").unwrap();
    assert_eq!(fs::metadata(d1.join("zilog.blk")).unwrap().len(), 32_768);
    assert_eq!(zfs.get(".Trash/big/source.bin").unwrap(), payload);

    // Restore back from .Trash
    zfs.restore("big/source.bin").unwrap();
    assert_eq!(zfs.get("big/source.bin").unwrap(), payload);

    // Delete permanently -> reclaims trailing blocks and shrinks zilog.blk to 0
    zfs.delete_permanent("big/source.bin").unwrap();
    assert_eq!(fs::metadata(d1.join("zilog.blk")).unwrap().len(), 0);
    assert_eq!(fs::metadata(d2.join("zilog.blk")).unwrap().len(), 0);
}

#[test]
fn test_chown_and_chmod_metadata() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");

    let mut zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![("d1".into(), d1), ("d2".into(), d2)],
    )
    .unwrap();

    let e = zfs.put("app/run.sh", b"#!/bin/sh\necho ok\n").unwrap();
    assert_eq!(e.uid, 0);
    assert_eq!(e.gid, 0);
    assert_eq!(e.mode, 0o644);

    let e = zfs.chown("app/run.sh", Some(1000), Some(1000)).unwrap();
    assert_eq!(e.uid, 1000);
    assert_eq!(e.gid, 1000);

    let e = zfs.chmod("app/run.sh", 0o755).unwrap();
    assert_eq!(e.mode, 0o755);

    // Chown & chmod on directory and root '/'
    let d = zfs.chown("/app", Some(1001), Some(0)).unwrap();
    assert_eq!(d.uid, 1001);
    assert_eq!(d.gid, 0);
    let r = zfs.chown("/", Some(1001), Some(0)).unwrap();
    assert_eq!(r.uid, 1001);
    let r = zfs.chmod("/", 0o750).unwrap();
    assert_eq!(r.mode, 0o750);

    drop(zfs);
    let zfs = ZilogFs::open(&cfg_path).unwrap();
    let fetched = zfs.get_entry("app/run.sh").unwrap();
    assert_eq!(fetched.uid, 1000);
    assert_eq!(fetched.gid, 1000);
    assert_eq!(fetched.mode, 0o755);
    assert_eq!(zfs.get_dir_entry("/app").uid, 1001);
    assert_eq!(zfs.get_dir_entry("/").mode, 0o750);
}

#[test]
fn test_wiped_disk_detected_as_under_replicated_and_repaired_by_sync() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");
    let d3 = tmp.path().join("d3");

    let mut zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![
            ("d1".into(), d1.clone()),
            ("d2".into(), d2.clone()),
            ("d3".into(), d3.clone()),
        ],
    )
    .unwrap();

    zfs.put("data.txt", b"important").unwrap();
    assert_eq!(zfs.status().under_replicated_files, 0);

    // Simulate someone wiping d1 externally
    fs::remove_dir_all(&d1).unwrap();
    drop(zfs);

    // Read-only open does not recreate d1 and status detects under-replication
    let zfs_ro = ZilogFs::open_readonly(&cfg_path).unwrap();
    assert!(!d1.exists());
    assert_eq!(zfs_ro.status().under_replicated_files, 1);
    drop(zfs_ro);

    // Sync repairs the missing replica
    let mut zfs = ZilogFs::open(&cfg_path).unwrap();
    let report = zfs.sync().unwrap();
    assert_eq!(report.replicas_created, 1);
    assert_eq!(zfs.status().under_replicated_files, 0);
}

#[test]
fn test_sync_recovers_surviving_files_when_one_file_lost_all_replicas() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");
    let d3 = tmp.path().join("d3");

    let mut zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![
            ("d1".into(), d1.clone()),
            ("d2".into(), d2.clone()),
            ("d3".into(), d3.clone()),
        ],
    )
    .unwrap();

    // Put multiple files so some land on d1 and some only on d2/d3
    zfs.put("f1.txt", b"one").unwrap();
    zfs.put("f2.txt", b"two").unwrap();
    zfs.put("f3.txt", b"three").unwrap();

    // Wipe both d2 and d3: any file that only had [d2, d3] loses all replicas,
    // while files on d1 still have 1 healthy replica and MUST be recovered by sync().
    fs::remove_dir_all(&d2).unwrap();
    fs::remove_dir_all(&d3).unwrap();
    drop(zfs);

    let mut zfs = ZilogFs::open(&cfg_path).unwrap();
    let report = zfs.sync().unwrap();
    assert!(report.replicas_created >= 1);
    assert_eq!(report.unrecoverable_files, vec!["f3.txt".to_string()]);

    // The surviving files on d1 now have 2 healthy replicas again!
    assert_eq!(zfs.get("f1.txt").unwrap(), b"one");
    assert_eq!(zfs.get("f2.txt").unwrap(), b"two");
}

#[test]
fn test_rebalance_evens_disk_load_and_compacts_holes() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");
    let d3 = tmp.path().join("d3");

    // Start with 2 disks and put 3 files (plus delete one in the middle to create a hole)
    let mut zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![("d1".into(), d1.clone()), ("d2".into(), d2.clone())],
    )
    .unwrap();

    let payload = vec![0x42u8; 8192]; // 2 blocks each
    zfs.put("a.bin", &payload).unwrap();
    zfs.put("hole.bin", &payload).unwrap();
    zfs.put("b.bin", &payload).unwrap();
    zfs.put("c.bin", &payload).unwrap();
    zfs.delete_permanent("hole.bin").unwrap(); // leaves a 2-block hole in d1 & d2

    // Add d3 (d3 starts with 0 blocks while d1 & d2 have 6 blocks each)
    zfs.recom("d3", Some(d3.clone())).unwrap();
    let report = zfs.rebalance().unwrap();
    assert!(report.replicas_moved >= 1);
    assert!(report.blocks_compacted >= 1);

    // Every active disk now has balanced usage (~4 blocks = 16384B) and no holes
    let usages = zfs.disk_usage();
    assert_eq!(usages.iter().map(|u| u.blk_bytes).sum::<u64>(), 3 * 2 * 8192);
    assert!(usages.iter().all(|u| u.blk_bytes == 16384));

    assert_eq!(zfs.get("a.bin").unwrap(), payload);
    assert_eq!(zfs.get("b.bin").unwrap(), payload);
    assert_eq!(zfs.get("c.bin").unwrap(), payload);
}

#[test]
fn test_trash_and_empty_trash() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");

    let mut zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![("d1".into(), d1.clone()), ("d2".into(), d2)],
    )
    .unwrap();

    zfs.put("notes.txt", b"hello trash").unwrap();
    assert!(!zfs.delete("notes.txt").unwrap());
    assert!(zfs.get("notes.txt").is_err());
    assert_eq!(zfs.get(".Trash/notes.txt").unwrap(), b"hello trash");

    let removed = zfs.empty_trash().unwrap();
    assert_eq!(removed, 1);
    assert!(zfs.get(".Trash/notes.txt").is_err());
    assert_eq!(fs::metadata(d1.join("zilog.blk")).unwrap().len(), 0);
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[test]
fn test_master_worker_http_replication_decom_and_recom() {
    let tmp = TempDir::new().unwrap();
    let p1 = free_port();
    let p2 = free_port();
    let p3 = free_port();

    let w1_dir = tmp.path().join("w1");
    let w2_dir = tmp.path().join("w2");
    let w3_dir = tmp.path().join("w3");

    std::thread::spawn(move || {
        let _ = zilog_fs::worker::serve_worker(&format!("127.0.0.1:{p1}"), &w1_dir);
    });
    std::thread::spawn(move || {
        let _ = zilog_fs::worker::serve_worker(&format!("127.0.0.1:{p2}"), &w2_dir);
    });
    std::thread::spawn(move || {
        let _ = zilog_fs::worker::serve_worker(&format!("127.0.0.1:{p3}"), &w3_dir);
    });
    std::thread::sleep(std::time::Duration::from_millis(150));

    let cfg_path = tmp.path().join("master.toml");
    let mut zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![
            ("w1".into(), format!("http://127.0.0.1:{p1}").into()),
            ("w2".into(), format!("http://127.0.0.1:{p2}").into()),
        ],
    )
    .unwrap();

    zfs.put("vm/hello.txt", b"distributed-block").unwrap();
    zfs.decom("w1").unwrap();
    assert_eq!(zfs.get("vm/hello.txt").unwrap(), b"distributed-block");

    let sync_rep = zfs
        .recom("w3", Some(format!("http://127.0.0.1:{p3}").into()))
        .unwrap();
    assert_eq!(sync_rep.replicas_created, 1);

    zfs.decom("w2").unwrap();
    assert_eq!(zfs.get("vm/hello.txt").unwrap(), b"distributed-block");
}

#[test]
fn test_s3_gateway_put_get_list_delete() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("s3.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");

    let zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![("d1".into(), d1), ("d2".into(), d2)],
    )
    .unwrap();
    drop(zfs);

    let port = free_port();
    let cfg_clone = cfg_path.clone();
    std::thread::spawn(move || {
        let _ = zilog_fs::s3::serve_s3(&format!("127.0.0.1:{port}"), &cfg_clone, 0);
    });
    std::thread::sleep(std::time::Duration::from_millis(150));

    let base = format!("http://127.0.0.1:{port}");
    ureq::put(&format!("{base}/mybucket/doc.txt"))
        .send_bytes(b"s3-payload")
        .unwrap();

    let list_xml = ureq::get(&format!("{base}/mybucket?list-type=2"))
        .call()
        .unwrap()
        .into_string()
        .unwrap();
    assert!(list_xml.contains("<Key>doc.txt</Key>"));

    let head = ureq::head(&format!("{base}/mybucket/doc.txt")).call().unwrap();
    assert_eq!(head.header("Content-Length"), Some("10"));

    let body = ureq::get(&format!("{base}/mybucket/doc.txt"))
        .call()
        .unwrap()
        .into_string()
        .unwrap();
    assert_eq!(body, "s3-payload");

    let del = ureq::delete(&format!("{base}/mybucket/doc.txt"))
        .call()
        .unwrap();
    assert_eq!(del.status(), 204);
}

#[test]
fn test_multi_disk_worker_auto_join_and_clean() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("master.toml");
    let d_local = tmp.path().join("local_d1");

    // Initialize master with 1 local disk
    let mut zfs = ZilogFs::init(&cfg_path, 2, 1, vec![("d1".into(), d_local)]).unwrap();
    let token = zfs.config().cluster_token.clone();
    assert_eq!(token.len(), 32);
    zfs.put("bucket/item.txt", b"auto-joined-payload").unwrap();
    drop(zfs);

    let s3_port = free_port();
    let ctrl_port = free_port();
    let cfg_clone = cfg_path.clone();
    std::thread::spawn(move || {
        let _ = zilog_fs::s3::serve_master(
            &format!("127.0.0.1:{s3_port}"),
            Some(&format!("127.0.0.1:{ctrl_port}")),
            &cfg_clone,
            0,
        );
    });
    std::thread::sleep(std::time::Duration::from_millis(150));

    // Wrong token must be rejected with 401
    let bad_join = ureq::post(&format!("http://127.0.0.1:{ctrl_port}/cluster/join"))
        .set("Content-Type", "application/json")
        .send_string(r#"{"id":"rogue","endpoint":"http://127.0.0.1:9999","token":"wrong"}"#);
    assert!(matches!(bad_join, Err(ureq::Error::Status(401, _))));

    // Create stale junk in w1 & w2 to verify clean_on_join wipes it before joining
    let w1_dir = tmp.path().join("w1_disk");
    let w2_dir = tmp.path().join("w2_disk");
    fs::create_dir_all(&w1_dir).unwrap();
    fs::write(w1_dir.join("zilog.blk"), b"stale-junk").unwrap();

    let w_port = free_port();
    let w_token = token.clone();
    std::thread::spawn(move || {
        let _ = zilog_fs::worker::serve_worker_config(zilog_fs::worker::WorkerConfig {
            listen: format!("127.0.0.1:{w_port}"),
            advertise: Some(format!("http://127.0.0.1:{w_port}")),
            master: Some(format!("http://127.0.0.1:{ctrl_port}")),
            token: Some(w_token),
            clean_on_join: true,
            stop_on_unmount: false,
            tls_cert: None,
            tls_key: None,
            disks: vec![
                zilog_fs::worker::WorkerDiskConfig {
                    id: "w1".into(),
                    path: w1_dir,
                    require_mount: None,
                },
                zilog_fs::worker::WorkerDiskConfig {
                    id: "w2".into(),
                    path: w2_dir,
                    require_mount: None,
                },
            ],
        });
    });

    // Wait for worker auto-join + master auto-sync
    std::thread::sleep(std::time::Duration::from_millis(600));

    // Put a new file via S3 and verify its 2 replicas are placed on DIFFERENT hosts (d1 + w1/w2)
    ureq::put(&format!("http://127.0.0.1:{s3_port}/bucket/cross.txt"))
        .send_bytes(b"cross-host")
        .unwrap();

    let body = ureq::get(&format!("http://127.0.0.1:{s3_port}/bucket/item.txt"))
        .call()
        .unwrap()
        .into_string()
        .unwrap();
    assert_eq!(body, "auto-joined-payload");

    let mut st = String::new();
    for _ in 0..30 {
        st = ureq::get(&format!("http://127.0.0.1:{ctrl_port}/cluster/status"))
            .call()
            .unwrap()
            .into_string()
            .unwrap();
        if st.contains("active_disks=3") {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(st.contains("active_disks=3"), "unexpected status: {st}");
    assert!(st.contains("under_replicated=0"));

    let zfs_check = ZilogFs::open_readonly(&cfg_path).unwrap();
    let cross = zfs_check.get_entry("bucket/cross.txt").unwrap();
    let reps = cross.replicas();
    assert_eq!(reps.len(), 2);
    assert!(reps.contains(&"d1".to_string()));
    assert!(reps.contains(&"w1".to_string()) || reps.contains(&"w2".to_string()));
}

#[test]
fn test_active_active_master_sync_and_join() {
    let tmp = TempDir::new().unwrap();
    let w1_dir = tmp.path().join("w1");
    let w2_dir = tmp.path().join("w2");
    let wp1 = free_port();
    let wp2 = free_port();

    std::thread::spawn(move || {
        let _ = zilog_fs::worker::serve_worker(&format!("127.0.0.1:{wp1}"), &w1_dir);
    });
    std::thread::spawn(move || {
        let _ = zilog_fs::worker::serve_worker(&format!("127.0.0.1:{wp2}"), &w2_dir);
    });
    std::thread::sleep(std::time::Duration::from_millis(150));

    // Master 1 setup
    let m1_cfg = tmp.path().join("m1.toml");
    let mut m1 = ZilogFs::init(
        &m1_cfg,
        2,
        1,
        vec![
            ("w1".into(), format!("http://127.0.0.1:{wp1}").into()),
            ("w2".into(), format!("http://127.0.0.1:{wp2}").into()),
        ],
    )
    .unwrap();
    let token = m1.config().cluster_token.clone();
    m1.put("ha/initial.txt", b"from-m1").unwrap();
    drop(m1);

    let m1_s3 = free_port();
    let mut m1_ctrl = free_port();
    while m1_ctrl == m1_s3 {
        m1_ctrl = free_port();
    }
    let m1_cfg_clone = m1_cfg.clone();
    std::thread::spawn(move || {
        let _ = zilog_fs::s3::serve_master(
            &format!("127.0.0.1:{m1_s3}"),
            Some(&format!("127.0.0.1:{m1_ctrl}")),
            &m1_cfg_clone,
            0,
        );
    });
    std::thread::sleep(std::time::Duration::from_millis(150));

    // Master 2 joins from Master 1
    let (cfg_toml, db_bytes) =
        zilog_fs::fs::pull_snapshot_from_peer(&format!("http://127.0.0.1:{m1_ctrl}"), &token)
            .unwrap();
    let m2_cfg = tmp.path().join("m2.toml");
    let mut parsed_cfg: zilog_fs::ZilogConfig = toml::from_str(&cfg_toml).unwrap();
    parsed_cfg.peers.push(format!("http://127.0.0.1:{m1_ctrl}"));
    parsed_cfg.save(&m2_cfg).unwrap();
    fs::write(zilog_fs::ClusterMetadata::master_meta_path(&m2_cfg), &db_bytes).unwrap();

    let m2_s3 = free_port();
    let mut m2_ctrl = free_port();
    while m2_ctrl == m2_s3 || m2_ctrl == m1_ctrl || m2_ctrl == m1_s3 {
        m2_ctrl = free_port();
    }
    let m2_cfg_clone = m2_cfg.clone();
    std::thread::spawn(move || {
        let _ = zilog_fs::s3::serve_master(
            &format!("127.0.0.1:{m2_s3}"),
            Some(&format!("127.0.0.1:{m2_ctrl}")),
            &m2_cfg_clone,
            0,
        );
    });
    std::thread::sleep(std::time::Duration::from_millis(150));

    // Register Master 2 on Master 1
    let mut m1 = ZilogFs::open(&m1_cfg).unwrap();
    m1.add_peer(&format!("http://127.0.0.1:{m2_ctrl}")).unwrap();
    drop(m1);

    // Master 2 reads initial file, writes a new file via S3, Master 1 reads it!
    let got1 = ureq::get(&format!("http://127.0.0.1:{m2_s3}/ha/initial.txt"))
        .call()
        .unwrap()
        .into_string()
        .unwrap();
    assert_eq!(got1, "from-m1");

    ureq::put(&format!("http://127.0.0.1:{m2_s3}/ha/from_m2.txt"))
        .send_bytes(b"written-on-m2")
        .unwrap();

    let got2 = ureq::get(&format!("http://127.0.0.1:{m1_s3}/ha/from_m2.txt"))
        .call()
        .unwrap()
        .into_string()
        .unwrap();
    assert_eq!(got2, "written-on-m2");
}

#[test]
fn test_chunk_striping_across_all_disks() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("stripe.toml");
    let disks: Vec<(String, std::path::PathBuf)> = (1..=4)
        .map(|i| (format!("d{i}"), tmp.path().join(format!("d{i}"))))
        .collect();

    let mut cfg = ZilogConfig::new(
        2,
        1,
        disks
            .iter()
            .map(|(id, p)| zilog_fs::DiskConfig {
                id: id.clone(),
                path: p.clone(),
                state: DiskState::Active,
                description: None,
            })
            .collect(),
    )
    .unwrap();
    cfg.batch_size_mb = 1; // 1 MiB chunk size for testing striping
    cfg.save(&cfg_path).unwrap();

    let src = tmp.path().join("4mb.bin");
    let payload = vec![0x3Cu8; 4 * 1024 * 1024]; // 4 MiB -> 4 chunks x 2 replicas = 8 chunk-replicas across 4 disks
    fs::write(&src, &payload).unwrap();

    let mut zfs = ZilogFs::open(&cfg_path).unwrap();
    let entry = zfs.put_file("striped/4mb.bin", &src).unwrap();
    assert_eq!(entry.chunks.len(), 4);
    assert_eq!(entry.replicas().len(), 4);

    // Every disk holds 2 MiB (2 chunks each)
    let usages = zfs.disk_usage();
    assert!(usages.iter().all(|u| u.blk_bytes == 2 * 1024 * 1024));

    let mut out = Vec::new();
    zfs.get_to_writer("striped/4mb.bin", &mut out).unwrap();
    assert_eq!(out, payload);
}

#[test]
fn test_s3a_multipart_range_delimiter_copy_and_bulk_delete() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("s3a.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");
    let zfs = ZilogFs::init(&cfg_path, 2, 1, vec![("d1".into(), d1), ("d2".into(), d2)]).unwrap();
    drop(zfs);

    let port = free_port();
    let cfg_clone = cfg_path.clone();
    std::thread::spawn(move || {
        let _ = zilog_fs::s3::serve_s3(&format!("127.0.0.1:{port}"), &cfg_clone, 0);
    });
    std::thread::sleep(std::time::Duration::from_millis(150));

    let base = format!("http://127.0.0.1:{port}");

    // 1. Initiate multipart upload
    let init_xml = ureq::post(&format!("{base}/spark/big/partfile.bin?uploads"))
        .call()
        .unwrap()
        .into_string()
        .unwrap();
    let uid_start = init_xml.find("<UploadId>").unwrap() + 10;
    let uid_end = init_xml.find("</UploadId>").unwrap();
    let upload_id = &init_xml[uid_start..uid_end];

    // 2. Upload 2 parts
    ureq::put(&format!("{base}/spark/big/partfile.bin?partNumber=1&uploadId={upload_id}"))
        .send_bytes(b"hello-")
        .unwrap();
    ureq::put(&format!("{base}/spark/big/partfile.bin?partNumber=2&uploadId={upload_id}"))
        .send_bytes(b"s3a-world")
        .unwrap();

    // 3. Complete multipart upload
    let comp_xml = ureq::post(&format!("{base}/spark/big/partfile.bin?uploadId={upload_id}"))
        .send_string("<CompleteMultipartUpload></CompleteMultipartUpload>")
        .unwrap()
        .into_string()
        .unwrap();
    assert!(comp_xml.contains("<Key>big/partfile.bin</Key>"));

    // 4. Range read (bytes=6-14 -> "s3a-world")
    let range_resp = ureq::get(&format!("{base}/spark/big/partfile.bin"))
        .set("Range", "bytes=6-14")
        .call()
        .unwrap();
    assert_eq!(range_resp.status(), 206);
    assert_eq!(range_resp.into_string().unwrap(), "s3a-world");

    // 5. ListObjectsV2 with delimiter=/ returns CommonPrefixes
    let list_xml = ureq::get(&format!("{base}/spark?list-type=2&delimiter=/"))
        .call()
        .unwrap()
        .into_string()
        .unwrap();
    assert!(list_xml.contains("<CommonPrefixes><Prefix>big/</Prefix></CommonPrefixes>"));

    // 6. CopyObject (x-amz-copy-source)
    ureq::put(&format!("{base}/spark/big/copied.bin"))
        .set("x-amz-copy-source", "/spark/big/partfile.bin")
        .call()
        .unwrap();
    let copied = ureq::get(&format!("{base}/spark/big/copied.bin"))
        .call()
        .unwrap()
        .into_string()
        .unwrap();
    assert_eq!(copied, "hello-s3a-world");

    // 7. Bulk Delete (POST ?delete)
    let del_xml = ureq::post(&format!("{base}/spark?delete"))
        .send_string("<Delete><Object><Key>big/partfile.bin</Key></Object><Object><Key>big/copied.bin</Key></Object></Delete>")
        .unwrap()
        .into_string()
        .unwrap();
    assert!(del_xml.contains("<Key>big/partfile.bin</Key>"));
    assert!(del_xml.contains("<Key>big/copied.bin</Key>"));
}

#[test]
fn test_nfsv3_vfs_operations() {
    use nfsserve::nfs::sattr3;
    use nfsserve::vfs::NFSFileSystem;

    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("nfs.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");
    let zfs = ZilogFs::init(&cfg_path, 2, 1, vec![("d1".into(), d1), ("d2".into(), d2)]).unwrap();
    drop(zfs);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let nfs = zilog_fs::nfs::ZilogNfs::new(&cfg_path);
        let root = nfs.root_dir();

        let (dir_id, _) = nfs.mkdir(root, &b"nfsdir".to_vec().into()).await.unwrap();
        let (file_id, _) = nfs
            .create(dir_id, &b"hello.txt".to_vec().into(), sattr3::default())
            .await
            .unwrap();
        nfs.write(file_id, 0, b"hello-nfs-v3").await.unwrap();

        let (bytes, eof) = nfs.read(file_id, 0, 100).await.unwrap();
        assert!(eof);
        assert_eq!(bytes, b"hello-nfs-v3");

        let rd = nfs.readdir(dir_id, 0, 100).await.unwrap();
        assert_eq!(rd.entries.len(), 1);
        assert_eq!(rd.entries[0].name.as_ref(), b"hello.txt");

        nfs.rename(dir_id, &b"hello.txt".to_vec().into(), dir_id, &b"moved.txt".to_vec().into())
            .await
            .unwrap();
        let moved_id = nfs.lookup(dir_id, &b"moved.txt".to_vec().into()).await.unwrap();
        let (bytes2, _) = nfs.read(moved_id, 6, 6).await.unwrap();
        assert_eq!(bytes2, b"nfs-v3");

        nfs.remove(dir_id, &b"moved.txt".to_vec().into()).await.unwrap();
        assert!(nfs.lookup(dir_id, &b"moved.txt".to_vec().into()).await.is_err());
    });
}

#[test]
fn test_incremental_upsert_and_prefix_queries() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("inc.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");
    let mut zfs =
        ZilogFs::init(&cfg_path, 2, 1, vec![("d1".into(), d1), ("d2".into(), d2)]).unwrap();

    let src = tmp.path().join("sample.bin");
    fs::write(&src, b"payload-with-attrs").unwrap();
    zfs.put_file_with_attrs("photos/2026/a.jpg", &src, 1000, 1000, 0o640)
        .unwrap();
    zfs.put("photos/2026/b.jpg", b"second").unwrap();
    zfs.put("docs/readme.txt", b"doc").unwrap();
    drop(zfs);

    let ro = ZilogFs::open_readonly(&cfg_path).unwrap();
    let entry = ro.get_entry("photos/2026/a.jpg").unwrap();
    assert_eq!(entry.uid, 1000);
    assert_eq!(entry.gid, 1000);
    assert_eq!(entry.mode, 0o640);
    assert_eq!(ro.get("photos/2026/a.jpg").unwrap(), b"payload-with-attrs");

    assert!(ro.has_dir("photos"));
    assert!(ro.has_dir("photos/2026"));
    assert!(!ro.has_dir("photos/2025"));

    let photo_files = ro.list_files_with_prefix("photos/2026/");
    assert_eq!(photo_files.len(), 2);
    let doc_files = ro.list_files_with_prefix("docs/");
    assert_eq!(doc_files.len(), 1);
}

#[test]
fn test_s3_sigv4_auth_and_presigned_url() {
    use sha2::{Digest, Sha256};

    fn hex_encode(bytes: &[u8]) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(bytes.len() * 2);
        for &b in bytes {
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
        out
    }
    fn sha256_hex(data: &[u8]) -> String {
        hex_encode(&Sha256::digest(data))
    }
    fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
        let mut k = [0u8; 64];
        if key.len() > 64 {
            k[..32].copy_from_slice(&Sha256::digest(key));
        } else {
            k[..key.len()].copy_from_slice(key);
        }
        let mut ipad = [0x36u8; 64];
        let mut opad = [0x5cu8; 64];
        for i in 0..64 {
            ipad[i] ^= k[i];
            opad[i] ^= k[i];
        }
        let mut inner = Sha256::new();
        inner.update(ipad);
        inner.update(data);
        let ih = inner.finalize();
        let mut outer = Sha256::new();
        outer.update(opad);
        outer.update(ih);
        let mut out = [0u8; 32];
        out.copy_from_slice(&outer.finalize());
        out
    }
    fn sigv4_auth_header(
        method: &str,
        raw_path: &str,
        host: &str,
        ak: &str,
        sk: &str,
        amz_date: &str,
        payload_hash: &str,
    ) -> String {
        let date = &amz_date[..8];
        let scope = format!("{date}/us-east-1/s3/aws4_request");
        let canonical_headers =
            format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n");
        let signed_headers = "host;x-amz-content-sha256;x-amz-date";
        let cr = format!(
            "{method}\n{raw_path}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
        );
        let sts = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            sha256_hex(cr.as_bytes())
        );
        let k_date = hmac_sha256(format!("AWS4{sk}").as_bytes(), date.as_bytes());
        let k_region = hmac_sha256(&k_date, b"us-east-1");
        let k_service = hmac_sha256(&k_region, b"s3");
        let k_signing = hmac_sha256(&k_service, b"aws4_request");
        let sig = hex_encode(&hmac_sha256(&k_signing, sts.as_bytes()));
        format!(
            "AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={signed_headers}, Signature={sig}"
        )
    }
    fn presigned_query(
        method: &str,
        raw_path: &str,
        host: &str,
        ak: &str,
        sk: &str,
        amz_date: &str,
        expires: u64,
    ) -> String {
        let date = &amz_date[..8];
        let scope_enc = format!("{date}%2Fus-east-1%2Fs3%2Faws4_request");
        let scope = format!("{date}/us-east-1/s3/aws4_request");
        let canonical_qs = format!(
            "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={ak}%2F{scope_enc}&X-Amz-Date={amz_date}&X-Amz-Expires={expires}&X-Amz-SignedHeaders=host"
        );
        let cr = format!(
            "{method}\n{raw_path}\n{canonical_qs}\nhost:{host}\n\nhost\nUNSIGNED-PAYLOAD"
        );
        let sts = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            sha256_hex(cr.as_bytes())
        );
        let k_date = hmac_sha256(format!("AWS4{sk}").as_bytes(), date.as_bytes());
        let k_region = hmac_sha256(&k_date, b"us-east-1");
        let k_service = hmac_sha256(&k_region, b"s3");
        let k_signing = hmac_sha256(&k_service, b"aws4_request");
        let sig = hex_encode(&hmac_sha256(&k_signing, sts.as_bytes()));
        format!("{canonical_qs}&X-Amz-Signature={sig}")
    }

    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("s3_auth.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");
    let zfs = ZilogFs::init(&cfg_path, 2, 1, vec![("d1".into(), d1), ("d2".into(), d2)]).unwrap();
    drop(zfs);

    let (ak, sk) = zilog_fs::ZilogConfig::generate_s3_credentials();
    let mut cfg = zilog_fs::ZilogConfig::load(&cfg_path).unwrap();
    cfg.s3_access_key = Some(ak.clone());
    cfg.s3_secret_key = Some(sk.clone());
    let cluster_token = cfg.cluster_token.clone();
    cfg.save(&cfg_path).unwrap();

    let port = free_port();
    let host = format!("127.0.0.1:{port}");
    let base = format!("http://{host}");
    let cfg_clone = cfg_path.clone();
    std::thread::spawn(move || {
        let _ = zilog_fs::s3::serve_s3(&format!("127.0.0.1:{port}"), &cfg_clone, 0);
    });
    std::thread::sleep(std::time::Duration::from_millis(150));

    let amz_date = "20990101T000000Z";

    // 1. Unauthenticated PUT -> 403 AccessDenied
    let err = ureq::put(&format!("{base}/authb/obj.txt"))
        .send_bytes(b"secret")
        .unwrap_err();
    let resp = err.into_response().unwrap();
    assert_eq!(resp.status(), 403);
    assert!(resp.into_string().unwrap().contains("AccessDenied"));

    // 2. Valid SigV4 PUT -> 200
    let body = b"sigv4-e2e-payload";
    let ph = sha256_hex(body);
    let auth = sigv4_auth_header("PUT", "/authb/obj.txt", &host, &ak, &sk, amz_date, &ph);
    let put_resp = ureq::put(&format!("{base}/authb/obj.txt"))
        .set("Host", &host)
        .set("x-amz-date", amz_date)
        .set("x-amz-content-sha256", &ph)
        .set("Authorization", &auth)
        .send_bytes(body)
        .unwrap();
    assert_eq!(put_resp.status(), 200);

    // 3. Valid SigV4 GET -> 200
    let empty_ph = sha256_hex(b"");
    let auth_get = sigv4_auth_header("GET", "/authb/obj.txt", &host, &ak, &sk, amz_date, &empty_ph);
    let got = ureq::get(&format!("{base}/authb/obj.txt"))
        .set("Host", &host)
        .set("x-amz-date", amz_date)
        .set("x-amz-content-sha256", &empty_ph)
        .set("Authorization", &auth_get)
        .call()
        .unwrap()
        .into_string()
        .unwrap();
    assert_eq!(got, "sigv4-e2e-payload");

    // 4. Wrong secret key -> 403 SignatureDoesNotMatch
    let bad_sk = sigv4_auth_header("GET", "/authb/obj.txt", &host, &ak, "wrong-sk", amz_date, &empty_ph);
    let resp = ureq::get(&format!("{base}/authb/obj.txt"))
        .set("Host", &host)
        .set("x-amz-date", amz_date)
        .set("x-amz-content-sha256", &empty_ph)
        .set("Authorization", &bad_sk)
        .call()
        .unwrap_err()
        .into_response()
        .unwrap();
    assert_eq!(resp.status(), 403);
    assert!(resp.into_string().unwrap().contains("SignatureDoesNotMatch"));

    // 5. Wrong access key -> 403 InvalidAccessKeyId
    let bad_ak = sigv4_auth_header(
        "GET",
        "/authb/obj.txt",
        &host,
        "ZLOGINVALID000000000",
        &sk,
        amz_date,
        &empty_ph,
    );
    let resp = ureq::get(&format!("{base}/authb/obj.txt"))
        .set("Host", &host)
        .set("x-amz-date", amz_date)
        .set("x-amz-content-sha256", &empty_ph)
        .set("Authorization", &bad_ak)
        .call()
        .unwrap_err()
        .into_response()
        .unwrap();
    assert_eq!(resp.status(), 403);
    assert!(resp.into_string().unwrap().contains("InvalidAccessKeyId"));

    // 6. Valid Presigned URL GET -> 200
    let qs = presigned_query("GET", "/authb/obj.txt", &host, &ak, &sk, amz_date, 3600);
    let got_pre = ureq::get(&format!("{base}/authb/obj.txt?{qs}"))
        .set("Host", &host)
        .call()
        .unwrap()
        .into_string()
        .unwrap();
    assert_eq!(got_pre, "sigv4-e2e-payload");

    // 7. Expired Presigned URL GET -> 403 Request has expired
    let expired_qs =
        presigned_query("GET", "/authb/obj.txt", &host, &ak, &sk, "20200101T000000Z", 60);
    let resp = ureq::get(&format!("{base}/authb/obj.txt?{expired_qs}"))
        .set("Host", &host)
        .call()
        .unwrap_err()
        .into_response()
        .unwrap();
    assert_eq!(resp.status(), 403);
    assert!(resp.into_string().unwrap().contains("expired"));

    // 8. Internal cluster token bypass -> 200
    let link_resp = ureq::put(&format!("{base}/authb/from-link.txt"))
        .set("X-Zilog-Token", &cluster_token)
        .send_bytes(b"internal-link")
        .unwrap();
    assert_eq!(link_resp.status(), 200);
}

#[test]
fn incremental_compaction_preserves_data_and_reclaims_holes() {
    let tmp = TempDir::new().unwrap();
    let cfg = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("disk1");
    let d2 = tmp.path().join("disk2");
    fs::create_dir_all(&d1).unwrap();
    fs::create_dir_all(&d2).unwrap();

    // Multiple 4 KiB blocks per file so deleting the middle file leaves internal holes.
    let block_size = 4096usize;
    let payload_a: Vec<u8> = (0..(block_size * 12)).map(|i| (i % 251) as u8).collect();
    let payload_b: Vec<u8> = (0..(block_size * 10)).map(|i| ((i * 7) % 241) as u8).collect();
    let payload_c: Vec<u8> = (0..(block_size * 14)).map(|i| ((i * 13) % 239) as u8).collect();

    {
        let mut zfs = ZilogFs::init(
            &cfg,
            2,
            1,
            vec![("disk1".into(), d1.clone()), ("disk2".into(), d2.clone())],
        )
        .unwrap();
        zfs.put("/a.bin", &payload_a).unwrap();
        zfs.put("/b.bin", &payload_b).unwrap();
        zfs.put("/c.bin", &payload_c).unwrap();
        // Delete middle file permanently to create internal holes in zilog.blk.
        zfs.delete_permanent("/b.bin").unwrap();
    }

    let size_before = fs::metadata(d1.join("zilog.blk")).unwrap().len();
    assert!(
        size_before >= ((payload_a.len() + payload_b.len() + payload_c.len()) as u64),
        "expected holes to keep zilog.blk expanded before compaction"
    );

    // First verify --no-compact skips hole compaction.
    let rep_no_compact = ZilogFs::rebalance_cooperative_with_options(&cfg, true).unwrap();
    assert_eq!(rep_no_compact.blocks_compacted, 0);

    // Now run cooperative incremental hole compaction.
    let moved = ZilogFs::compact_all_active_disk_holes_cooperative(&cfg).unwrap();
    assert!(moved > 0, "expected compaction to relocate tail blocks into holes");

    let size_after_d1 = fs::metadata(d1.join("zilog.blk")).unwrap().len();
    let size_after_d2 = fs::metadata(d2.join("zilog.blk")).unwrap().len();
    let expected_len = (payload_a.len() + payload_c.len()) as u64;
    assert_eq!(size_after_d1, expected_len);
    assert_eq!(size_after_d2, expected_len);

    // Surviving files must read back byte-for-byte identically.
    let zfs = ZilogFs::open_readonly(&cfg).unwrap();
    assert_eq!(zfs.get("/a.bin").unwrap(), payload_a);
    assert_eq!(zfs.get("/c.bin").unwrap(), payload_c);
    assert!(zfs.get("/b.bin").is_err());
}

#[test]
fn find_lost_files_detects_corrupt_ec_chunks() {
    let tmp = TempDir::new().unwrap();
    let cfg = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");
    let d3 = tmp.path().join("d3");
    fs::create_dir_all(&d1).unwrap();
    fs::create_dir_all(&d2).unwrap();
    fs::create_dir_all(&d3).unwrap();

    // Init 3-disk cluster, then enable EC 2+1 with 0 MiB threshold.
    {
        let _zfs = ZilogFs::init(
            &cfg,
            2,
            1,
            vec![
                ("d1".into(), d1.clone()),
                ("d2".into(), d2.clone()),
                ("d3".into(), d3.clone()),
            ],
        )
        .unwrap();
    }
    let mut c = ZilogConfig::load(&cfg).unwrap();
    c.ec_data_shards = 2;
    c.ec_parity_shards = 1;
    c.ec_min_size_mb = 0;
    c.save(&cfg).unwrap();

    let payload: Vec<u8> = (0..(64 * 1024)).map(|i| ((i * 31 + 7) % 251) as u8).collect();
    {
        let mut zfs = ZilogFs::open(&cfg).unwrap();
        let entry = zfs.put("/ec_video.bin", &payload).unwrap();
        assert!(
            !entry.chunks.is_empty() && entry.chunks[0].ec.is_some(),
            "expected file to be stored with EC 2+1"
        );
        // Healthy EC file must not be flagged.
        assert!(zfs.find_lost_files(true).is_empty());
    }

    // Corrupt 2 of the 3 shard files so Reed-Solomon cannot reconstruct (needs >= 2 healthy).
    for d in [&d1, &d2] {
        let p = d.join("zilog.blk");
        let mut bytes = fs::read(&p).unwrap();
        for b in bytes.iter_mut().take(4096) {
            *b ^= 0xFF;
        }
        fs::write(&p, &bytes).unwrap();
    }

    let zfs = ZilogFs::open_readonly(&cfg).unwrap();
    // Without --include-corrupt, all 3 shard extents still appear in-bounds.
    assert!(zfs.find_lost_files(false).is_empty());
    // With --include-corrupt, EC chunk verification must detect it as "corrupt".
    let lost = zfs.find_lost_files(true);
    assert_eq!(lost.len(), 1);
    assert_eq!(lost[0].0, "ec_video.bin");
    assert_eq!(lost[0].2, "corrupt");
}

#[test]
fn test_ec_range_read_across_shards() {
    let tmp = TempDir::new().unwrap();
    let cfg = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");
    let d3 = tmp.path().join("d3");
    fs::create_dir_all(&d1).unwrap();
    fs::create_dir_all(&d2).unwrap();
    fs::create_dir_all(&d3).unwrap();

    {
        let _zfs = ZilogFs::init(
            &cfg,
            2,
            1,
            vec![
                ("d1".into(), d1.clone()),
                ("d2".into(), d2.clone()),
                ("d3".into(), d3.clone()),
            ],
        )
        .unwrap();
    }
    let mut c = ZilogConfig::load(&cfg).unwrap();
    c.ec_data_shards = 2;
    c.ec_parity_shards = 1;
    c.ec_min_size_mb = 0;
    c.save(&cfg).unwrap();

    let payload: Vec<u8> = (0..(128 * 1024)).map(|i| ((i * 17 + 3) % 253) as u8).collect();
    let shard_sz = {
        let mut zfs = ZilogFs::open(&cfg).unwrap();
        let entry = zfs.put("/ec_range.bin", &payload).unwrap();
        entry.chunks[0].ec.as_ref().unwrap().shard_size
    };

    let zfs = ZilogFs::open_readonly(&cfg).unwrap();
    // Inside shard 0
    assert_eq!(zfs.read_range("/ec_range.bin", 123, 5000).unwrap(), &payload[123..5123]);
    // Inside shard 1
    let s1_off = (shard_sz + 777) as u64;
    assert_eq!(
        zfs.read_range("/ec_range.bin", s1_off, 4096).unwrap(),
        &payload[s1_off as usize..(s1_off as usize + 4096)]
    );
    // Crossing shard 0 -> shard 1 boundary
    let cross_off = (shard_sz - 2048) as u64;
    assert_eq!(
        zfs.read_range("/ec_range.bin", cross_off, 4096).unwrap(),
        &payload[cross_off as usize..(cross_off as usize + 4096)]
    );
}
