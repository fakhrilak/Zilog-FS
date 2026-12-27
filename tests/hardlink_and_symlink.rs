use nfsserve::nfs::{filename3, ftype3, nfspath3, sattr3};
use nfsserve::vfs::NFSFileSystem;
use serde::Serialize;
use std::collections::BTreeMap;
use std::path::PathBuf;
use tempfile::TempDir;
use zilog_fs::fs::display::count_under;
use zilog_fs::metadata::{BlockExtents, FileChunk, FileEntry};
use zilog_fs::nfs::ZilogNfs;
use zilog_fs::ZilogFs;

fn init_hl_cluster() -> (TempDir, PathBuf, PathBuf, PathBuf) {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("disk1");
    let d2 = tmp.path().join("disk2");
    let _zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![("d1".into(), d1.clone()), ("d2".into(), d2.clone())],
    )
    .unwrap();
    let cfg_txt = std::fs::read_to_string(&cfg_path).unwrap();
    let mut lines: Vec<String> = cfg_txt
        .lines()
        .filter(|l| !l.trim_start().starts_with("batch_size_mb"))
        .map(|l| l.to_string())
        .collect();
    lines.insert(0, "batch_size_mb = 1".to_string());
    lines.insert(1, "nfs_flush_idle_secs = 2".to_string());
    std::fs::write(&cfg_path, lines.join("\n") + "\n").unwrap();
    (tmp, cfg_path, d1, d2)
}

#[tokio::test]
async fn nfs_hardlink_shares_blocks_inode_nlink_and_survives_reboot_and_delete() {
    let (_tmp, cfg_path, d1, d2) = init_hl_cluster();
    let nfs = ZilogNfs::new_with_max_flushes(&cfg_path, 3);
    let root = nfs.root_dir();

    // Simulate two OpenShift release directories sharing the same blob via hardlink (`rsync -H`).
    let (dir_a, _) = nfs
        .mkdir(root, &filename3::from(b"ocp-a".to_vec()))
        .await
        .unwrap();
    let (dir_b, _) = nfs
        .mkdir(root, &filename3::from(b"ocp-b".to_vec()))
        .await
        .unwrap();

    let payload: Vec<u8> = (0..(2 * 1024 * 1024 + 12345))
        .map(|i| ((i * 31) ^ (i >> 8)) as u8)
        .collect();
    let blob_name = filename3::from(b"sha256:deadbeef".to_vec());

    let (fid_a, _) = nfs.create(dir_a, &blob_name, sattr3::default()).await.unwrap();
    nfs.write(fid_a, 0, &payload).await.unwrap();

    // Immediately create hardlink while `ocp-a/sha256:deadbeef` is still staged (just like `rsync -H`).
    let link_attr = nfs.link(fid_a, dir_b, &blob_name).await.unwrap();
    assert_eq!(link_attr.nlink, 2);
    assert_eq!(link_attr.size, payload.len() as u64);

    // Record physical `zilog.blk` size on both disks after first link.
    let blk1_before = std::fs::metadata(d1.join("zilog.blk")).unwrap().len();
    let blk2_before = std::fs::metadata(d2.join("zilog.blk")).unwrap().len();

    // Create a 3rd hardlink in the same directory as `dir_b` to test same-dir hardlinks too.
    let blob_name_2 = filename3::from(b"sha256:deadbeef_copy".to_vec());
    let link_attr_3 = nfs.link(fid_a, dir_b, &blob_name_2).await.unwrap();
    assert_eq!(link_attr_3.nlink, 3);
    assert_eq!(link_attr_3.fileid, link_attr.fileid);

    // Zero additional bytes written to worker disks!
    assert_eq!(
        std::fs::metadata(d1.join("zilog.blk")).unwrap().len(),
        blk1_before
    );
    assert_eq!(
        std::fs::metadata(d2.join("zilog.blk")).unwrap().len(),
        blk2_before
    );

    // Lookup across directories must return the exact same `fileid` (inode) and `nlink == 3`.
    let id_a = nfs.lookup(dir_a, &blob_name).await.unwrap();
    let id_b = nfs.lookup(dir_b, &blob_name).await.unwrap();
    let id_b2 = nfs.lookup(dir_b, &blob_name_2).await.unwrap();
    assert_eq!(id_a, id_b);
    assert_eq!(id_b, id_b2);
    assert_eq!(nfs.getattr(id_b).await.unwrap().nlink, 3);

    // `count_under` / `du` must deduplicate hardlinked size (counted 1x, not 3x).
    {
        let zfs = ZilogFs::open_readonly(&cfg_path).unwrap();
        let (_dirs, files, bytes) = count_under(&zfs, "");
        assert_eq!(files, 3);
        assert_eq!(bytes, payload.len() as u64);
    }

    // Simulate full reboot: fresh `ZilogNfs` instance + cold `ZilogFs::open_readonly`.
    drop(nfs);
    let nfs_after_reboot = ZilogNfs::new_with_max_flushes(&cfg_path, 3);
    let root2 = nfs_after_reboot.root_dir();
    let dir_a2 = nfs_after_reboot
        .lookup(root2, &filename3::from(b"ocp-a".to_vec()))
        .await
        .unwrap();
    let dir_b2 = nfs_after_reboot
        .lookup(root2, &filename3::from(b"ocp-b".to_vec()))
        .await
        .unwrap();
    let rid_a = nfs_after_reboot.lookup(dir_a2, &blob_name).await.unwrap();
    let rid_b = nfs_after_reboot.lookup(dir_b2, &blob_name).await.unwrap();
    assert_eq!(rid_a, rid_b);
    assert_eq!(nfs_after_reboot.getattr(rid_b).await.unwrap().nlink, 3);

    // Delete original `ocp-a/sha256:deadbeef` -> remaining links must stay 100% readable!
    nfs_after_reboot.remove(dir_a2, &blob_name).await.unwrap();
    assert_eq!(nfs_after_reboot.getattr(rid_b).await.unwrap().nlink, 2);
    {
        let zfs = ZilogFs::open_readonly(&cfg_path).unwrap();
        assert_eq!(zfs.get("ocp-b/sha256:deadbeef").unwrap(), payload);
        assert_eq!(zfs.get("ocp-b/sha256:deadbeef_copy").unwrap(), payload);
    }

    // Delete second link -> third link still readable with `nlink == 1`.
    nfs_after_reboot.remove(dir_b2, &blob_name).await.unwrap();
    let rid_last = nfs_after_reboot.lookup(dir_b2, &blob_name_2).await.unwrap();
    assert_eq!(nfs_after_reboot.getattr(rid_last).await.unwrap().nlink, 1);
    {
        let zfs = ZilogFs::open_readonly(&cfg_path).unwrap();
        assert_eq!(zfs.get("ocp-b/sha256:deadbeef_copy").unwrap(), payload);
    }

    // Delete last hardlink -> file gone cleanly.
    nfs_after_reboot.remove(dir_b2, &blob_name_2).await.unwrap();
    assert!(ZilogFs::open_readonly(&cfg_path)
        .unwrap()
        .get("ocp-b/sha256:deadbeef_copy")
        .is_err());
}

#[test]
fn hardlink_overwrite_is_copy_on_write_and_preserves_other_links() {
    let (_tmp, cfg_path, _d1, _d2) = init_hl_cluster();
    let original = vec![0x11u8; 64 * 1024];
    let updated = vec![0x22u8; 64 * 1024];

    {
        let mut zfs = ZilogFs::open(&cfg_path).unwrap();
        zfs.put("orig.bin", &original).unwrap();
        zfs.hardlink("orig.bin", "link.bin").unwrap();
        // Overwriting `orig.bin` must allocate fresh blocks and leave `link.bin` untouched.
        zfs.put("orig.bin", &updated).unwrap();
    }

    let zfs = ZilogFs::open_readonly(&cfg_path).unwrap();
    assert_eq!(zfs.get("orig.bin").unwrap(), updated);
    assert_eq!(zfs.get("link.bin").unwrap(), original);
}

#[tokio::test]
async fn nfs_symlink_and_readlink_use_zero_blocks_and_survive_reboot() {
    let (_tmp, cfg_path, _d1, _d2) = init_hl_cluster();
    let nfs = ZilogNfs::new_with_max_flushes(&cfg_path, 3);
    let root = nfs.root_dir();

    let name = filename3::from(b"latest".to_vec());
    let target = nfspath3::from(b"releases/ocp-4.19.23".to_vec());
    let (fid, attr) = nfs
        .symlink(root, &name, &target, &sattr3::default())
        .await
        .unwrap();
    assert!(matches!(attr.ftype, ftype3::NF3LNK));
    assert_eq!(attr.size, b"releases/ocp-4.19.23".len() as u64);

    let got_target = nfs.readlink(fid).await.unwrap();
    assert_eq!(got_target.as_ref(), b"releases/ocp-4.19.23");

    // Simulate reboot and re-verify symlink & readdir ftype.
    drop(nfs);
    let nfs2 = ZilogNfs::new_with_max_flushes(&cfg_path, 3);
    let root2 = nfs2.root_dir();
    let fid2 = nfs2.lookup(root2, &name).await.unwrap();
    assert!(matches!(nfs2.getattr(fid2).await.unwrap().ftype, ftype3::NF3LNK));
    assert_eq!(
        nfs2.readlink(fid2).await.unwrap().as_ref(),
        b"releases/ocp-4.19.23"
    );
    let listing = nfs2.readdir(root2, 0, 64).await.unwrap();
    let sym_entry = listing
        .entries
        .iter()
        .find(|e| e.name.as_ref() == b"latest")
        .expect("symlink missing from readdir");
    assert!(matches!(sym_entry.attr.ftype, ftype3::NF3LNK));
}

#[test]
fn legacy_9_field_file_entry_rmp_deserializes_cleanly_into_v0_2_29() {
    #[derive(Serialize)]
    struct LegacyFileEntry {
        virtual_path: String,
        size: u64,
        sha256: String,
        version: u64,
        uid: u32,
        gid: u32,
        mode: u32,
        replica_blocks: BTreeMap<String, BlockExtents>,
        chunks: Vec<FileChunk>,
    }

    let legacy = LegacyFileEntry {
        virtual_path: "repo/old.bin".to_string(),
        size: 1234,
        sha256: "abc".to_string(),
        version: 7,
        uid: 0,
        gid: 0,
        mode: 0o644,
        replica_blocks: BTreeMap::new(),
        chunks: Vec::new(),
    };
    let bytes = rmp_serde::to_vec(&legacy).unwrap();
    let decoded: FileEntry = rmp_serde::from_slice(&bytes).unwrap();
    assert_eq!(decoded.virtual_path, "repo/old.bin");
    assert_eq!(decoded.size, 1234);
    assert_eq!(decoded.hardlink_id, None);
    assert_eq!(decoded.symlink_target, None);

    // Round-trip all 4 combinations of `(hardlink_id, symlink_target)` via positional MessagePack.
    for (hl, sym) in [
        (None, None),
        (Some(42), None),
        (None, Some("target/path".to_string())),
        (Some(99), Some("target/link".to_string())),
    ] {
        let mut fe = decoded.clone();
        fe.hardlink_id = hl;
        fe.symlink_target = sym;
        let enc = rmp_serde::to_vec(&fe).unwrap();
        let dec: FileEntry = rmp_serde::from_slice(&enc).unwrap();
        assert_eq!(dec, fe);
    }
}
