use std::collections::HashMap;
use tempfile::TempDir;
use zilog_fs::{ZilogConfig, ZilogFs};

const GIB: u64 = 1024 * 1024 * 1024;

#[test]
fn config_defaults_false_and_round_trips_true() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let d1 = tmp.path().join("d1");
    let d2 = tmp.path().join("d2");

    let _zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![("d-500a".into(), d1), ("d-3tb".into(), d2)],
    )
    .unwrap();

    // Default must be false for backwards compatibility.
    let loaded = ZilogConfig::load(&cfg_path).unwrap();
    assert!(!loaded.balance_by_free_space);

    // Enabling in TOML persists across reloads.
    let mut enabled = loaded;
    enabled.balance_by_free_space = true;
    enabled.save(&cfg_path).unwrap();

    let reloaded = ZilogConfig::load(&cfg_path).unwrap();
    assert!(reloaded.balance_by_free_space);
}

#[test]
fn free_space_mode_prefers_larger_free_disks_for_mixed_sizes() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let disks = vec![
        ("d-500a".to_string(), tmp.path().join("d500a")),
        ("d-500b".to_string(), tmp.path().join("d500b")),
        ("d-500c".to_string(), tmp.path().join("d500c")),
        ("d-2tb".to_string(), tmp.path().join("d2tb")),
        ("d-3tb".to_string(), tmp.path().join("d3tb")),
    ];
    let zfs = ZilogFs::init(&cfg_path, 2, 1, disks).unwrap();
    let pool: Vec<String> = vec![
        "d-500a".into(),
        "d-500b".into(),
        "d-500c".into(),
        "d-2tb".into(),
        "d-3tb".into(),
    ];

    // Give 2TB and 3TB disks higher existing block load than the 500GB disks.
    let mut extra_load = HashMap::new();
    extra_load.insert("d-2tb".to_string(), 1000);
    extra_load.insert("d-3tb".to_string(), 2000);

    // Feature OFF (`free_bytes = None`): classic lowest-block-load picks 500GB disks first.
    let classic = zfs.select_target_disks_with_free_override(&pool, &[], 2, &extra_load, None);
    assert_eq!(classic, vec!["d-500a", "d-500b"]);

    // Feature ON (`free_bytes = Some`): 3TB and 2TB still have far more free space, so they
    // must be chosen first even with higher block counts.
    let mut free_bytes = HashMap::new();
    free_bytes.insert("d-500a".to_string(), 400 * GIB);
    free_bytes.insert("d-500b".to_string(), 400 * GIB);
    free_bytes.insert("d-500c".to_string(), 400 * GIB);
    free_bytes.insert("d-2tb".to_string(), 1800 * GIB);
    free_bytes.insert("d-3tb".to_string(), 2700 * GIB);

    let weighted_2 =
        zfs.select_target_disks_with_free_override(&pool, &[], 2, &extra_load, Some(&free_bytes));
    assert_eq!(weighted_2, vec!["d-3tb", "d-2tb"]);

    let weighted_3 =
        zfs.select_target_disks_with_free_override(&pool, &[], 3, &extra_load, Some(&free_bytes));
    assert_eq!(weighted_3, vec!["d-3tb", "d-2tb", "d-500a"]);
}

#[test]
fn free_space_mode_falls_back_when_some_disks_are_unknown() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let disks = vec![
        ("d-known-small".to_string(), tmp.path().join("d1")),
        ("d-known-big".to_string(), tmp.path().join("d2")),
        ("d-unknown".to_string(), tmp.path().join("d3")),
    ];
    let zfs = ZilogFs::init(&cfg_path, 2, 1, disks).unwrap();
    let pool: Vec<String> = vec![
        "d-known-small".into(),
        "d-known-big".into(),
        "d-unknown".into(),
    ];
    let extra = HashMap::new();
    let mut free_bytes = HashMap::new();
    free_bytes.insert("d-known-small".to_string(), 100 * GIB);
    free_bytes.insert("d-known-big".to_string(), 900 * GIB);

    let picked =
        zfs.select_target_disks_with_free_override(&pool, &[], 3, &extra, Some(&free_bytes));
    assert_eq!(picked, vec!["d-known-big", "d-known-small", "d-unknown"]);
}

#[test]
fn free_space_mode_converges_mixed_disks_together() {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let disks = vec![
        ("d-500".to_string(), tmp.path().join("d500")),
        ("d-2tb".to_string(), tmp.path().join("d2tb")),
        ("d-3tb".to_string(), tmp.path().join("d3tb")),
    ];
    let zfs = ZilogFs::init(&cfg_path, 2, 1, disks).unwrap();
    let pool: Vec<String> = vec!["d-500".into(), "d-2tb".into(), "d-3tb".into()];
    let extra = HashMap::new();

    let mut free_bytes = HashMap::new();
    free_bytes.insert("d-500".to_string(), 500 * GIB);
    free_bytes.insert("d-2tb".to_string(), 2000 * GIB);
    free_bytes.insert("d-3tb".to_string(), 3000 * GIB);

    // Simulate writing 400 x 10 GiB single-disk chunks.
    for _ in 0..400 {
        let pick =
            zfs.select_target_disks_with_free_override(&pool, &[], 1, &extra, Some(&free_bytes));
        let chosen = &pick[0];
        *free_bytes.get_mut(chosen).unwrap() -= 10 * GIB;
    }

    // All three disks should have converged to nearly identical remaining free space.
    let vals: Vec<u64> = pool.iter().map(|id| free_bytes[id]).collect();
    let max_free = *vals.iter().max().unwrap();
    let min_free = *vals.iter().min().unwrap();
    assert!(
        max_free - min_free <= 10 * GIB,
        "expected converged free space, got d-500={}G d-2tb={}G d-3tb={}G",
        free_bytes["d-500"] / GIB,
        free_bytes["d-2tb"] / GIB,
        free_bytes["d-3tb"] / GIB
    );
}
