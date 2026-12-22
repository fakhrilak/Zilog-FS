pub mod cluster;
pub mod direct;
pub mod display;
pub mod io;
pub mod namespace;
pub mod peer;

pub(crate) use cluster::stat_fs_bytes;
pub use display::{
    count_under, find_entries, format_bytes, format_count_output, format_disk_list_table,
    format_disk_usage_table, format_du_output, format_ls_output, format_ls_output_opts,
    format_node_list_table, format_stat_output,
};
pub use peer::{
    decode_snapshot_frame, encode_snapshot_frame, log_file_path, prune_old_logs,
    pull_snapshot_from_peer, push_snapshot_to_peer, read_sync_log, bump_epoch, read_epoch, write_epoch, pull_snapshot_from_peer_epoch, sync_log_path,
};

use crate::config::{DiskConfig, DiskState, ZilogConfig};
use crate::error::Result;
use crate::metadata::{ClusterMetadata, MetadataEdit};
use io::ensure_disk_for_config;
use peer::{acquire_cluster_lock, enqueue_peer_sync, is_peer_in_backoff};
use std::fs::{self, File};
use std::path::{Path, PathBuf};

pub(crate) const BLOCK_FILE: &str = "zilog.blk";

/// Summary returned after decommissioning a disk.
#[derive(Debug, Clone)]
pub struct DecomReport {
    pub disk_id: String,
    pub files_migrated: usize,
    pub active_disks_remaining: usize,
}

/// Summary returned after syncing replicas across active disks.
#[derive(Debug, Clone)]
pub struct SyncReport {
    pub files_checked: usize,
    pub replicas_created: usize,
    pub bytes_synced: u64,
    pub under_replicated_remaining: usize,
    pub unrecoverable_files: Vec<String>,
}

/// Summary returned after rebalancing replicas and compacting `zilog.blk` across active disks.
#[derive(Debug, Clone)]
pub struct RebalanceReport {
    pub replicas_moved: usize,
    pub bytes_moved: u64,
    pub blocks_compacted: usize,
}

/// Snapshot of cluster health and configuration.
#[derive(Debug, Clone)]
pub struct ClusterStatus {
    pub replication_factor: usize,
    pub min_replication: usize,
    pub block_size: usize,
    pub total_disks: usize,
    pub active_disks: Vec<DiskConfig>,
    pub decommissioned_disks: Vec<DiskConfig>,
    pub total_files: usize,
    pub under_replicated_files: usize,
    pub missing_files: usize,
    pub total_fs_bytes: u64,
    pub used_fs_bytes: u64,
    pub avail_fs_bytes: u64,
    pub logical_data_bytes: u64,
}

/// Actual on-disk and underlying filesystem size metrics for a single backing disk.
#[derive(Debug, Clone)]
pub struct DiskUsage {
    pub id: String,
    pub state: DiskState,
    pub path: PathBuf,
    pub description: Option<String>,
    pub exists: bool,
    pub blk_bytes: u64,
    pub meta_bytes: u64,
    pub fs_total_bytes: Option<u64>,
    pub fs_avail_bytes: Option<u64>,
}

/// Main zilog-FS block storage engine managing replicated blocks across configurable disks.
pub struct ZilogFs {
    config_path: PathBuf,
    config: ZilogConfig,
    metadata: ClusterMetadata,
    _lock_file: Option<File>,
}

impl ZilogFs {
    /// Initializes a new zilog-FS cluster with the given config path and disks.
    pub fn init(
        config_path: impl AsRef<Path>,
        replication_factor: usize,
        min_replication: usize,
        disks: Vec<(String, PathBuf)>,
    ) -> Result<Self> {
        let disk_configs: Vec<DiskConfig> = disks
            .into_iter()
            .map(|(id, path)| DiskConfig {
                id,
                path,
                state: DiskState::Active,
                description: None,
            })
            .collect();

        let config = ZilogConfig::new(replication_factor, min_replication, disk_configs)?;
        for disk in config.active_disks() {
            ensure_disk_for_config(disk)?;
        }

        let config_path = config_path.as_ref().to_path_buf();
        let lock_file = acquire_cluster_lock(&config_path, false)?;
        config.save(&config_path)?;

        let mut metadata = ClusterMetadata::default();
        metadata.save_for_master(&config_path)?;

        Ok(Self {
            config_path,
            config,
            metadata,
            _lock_file: Some(lock_file),
        })
    }

    /// Opens an existing zilog-FS cluster for mutating operations (creates disk layout if missing).
    pub fn open(config_path: impl AsRef<Path>) -> Result<Self> {
        Self::open_internal(config_path, false)
    }

    /// Opens an existing zilog-FS cluster in read-only mode (never creates or modifies disk directories).
    pub fn open_readonly(config_path: impl AsRef<Path>) -> Result<Self> {
        Self::open_internal(config_path, true)
    }

    fn open_internal(config_path: impl AsRef<Path>, readonly: bool) -> Result<Self> {
        let config_path = config_path.as_ref().to_path_buf();
        let lock_file = if readonly {
            None
        } else {
            Some(acquire_cluster_lock(&config_path, false)?)
        };
        let config = ZilogConfig::load(&config_path)?;
        let active = config.active_disks();
        if !readonly {
            for disk in &active {
                if disk.is_remote() {
                    let _ = ensure_disk_for_config(disk);
                } else {
                    ensure_disk_for_config(disk)?;
                }
            }
        }
        let metadata = ClusterMetadata::load_for_master(&config_path, &active)?;
        Ok(Self {
            config_path,
            config,
            metadata,
            _lock_file: lock_file,
        })
    }

    /// Acquires the exclusive cluster lock for `config_path`.
    pub fn lock_cluster(config_path: impl AsRef<Path>) -> Result<File> {
        acquire_cluster_lock(config_path.as_ref(), false)
    }

    pub fn config(&self) -> &ZilogConfig {
        &self.config
    }

    pub fn metadata(&self) -> &ClusterMetadata {
        &self.metadata
    }

    /// Runs `f` against a single process-wide cached readonly `ZilogFs` instance for `config_path`.
    /// Uses incremental `catch_up_edits()` when only `<config>.edits` grew, avoiding repeated
    /// full SQLite reloads and duplicate metadata copies across S3, NFS, Control API, scrub, and link.
    pub fn with_cached_readonly<T>(
        config_path: impl AsRef<Path>,
        f: impl FnOnce(&ZilogFs) -> Result<T>,
    ) -> Result<T> {
        let cache = shared_state_cache();
        let cfg = config_path.as_ref();
        let cur_stamp = shared_cluster_stamp(cfg);

        // Fast path: already loaded and completely unchanged -> shared read lock, zero allocation.
        {
            let guard = cache.read().unwrap_or_else(|e| e.into_inner());
            if let Some(state) = guard.get(cfg)
                && state.stamp == cur_stamp
            {
                return f(&state.zfs);
            }
        }

        // Slow path: catch up edits incrementally or reload base SQLite once into the shared slot.
        {
            let mut guard = cache.write().unwrap_or_else(|e| e.into_inner());
            ensure_shared_state(&mut guard, cfg, cur_stamp)?;
        }

        let guard = cache.read().unwrap_or_else(|e| e.into_inner());
        let state = guard.get(cfg).expect("cached readonly state initialized");
        f(&state.zfs)
    }

    /// Runs a mutating closure against the same single process-wide cached `ZilogFs` instance
    /// (caller MUST hold the cluster lock). Eliminates duplicate metadata copies in NFS write paths.
    pub fn with_cached_mut<T>(
        config_path: impl AsRef<Path>,
        f: impl FnOnce(&mut ZilogFs) -> Result<T>,
    ) -> Result<T> {
        let cache = shared_state_cache();
        let cfg = config_path.as_ref();
        let cur_stamp = shared_cluster_stamp(cfg);

        let mut guard = cache.write().unwrap_or_else(|e| e.into_inner());
        ensure_shared_state(&mut guard, cfg, cur_stamp)?;
        let state = guard.get_mut(cfg).expect("cached state initialized");
        let res = f(&mut state.zfs);
        if res.is_ok() {
            let new_stamp = shared_cluster_stamp(cfg);
            state.edits_offset = new_stamp.2.1;
            state.stamp = new_stamp;
        } else {
            // Invalidate on error so next op reloads clean state.
            if let Err(e) = &res {
                eprintln!("zilog: with_cached_mut error -> cache invalidated: {e}");
            }
            guard.remove(cfg);
        }
        res
    }

    /// Incrementally reloads `<config>.edits` from `edits_offset` (and reloads config if needed)
    /// without re-reading the full SQLite snapshot, keeping NFS/S3 caches sub-millisecond.
    pub fn catch_up_edits(&mut self, edits_offset: u64, reload_config: bool) -> Result<u64> {
        if reload_config {
            self.config = ZilogConfig::load(&self.config_path)?;
        }
        self.metadata
            .replay_edits_from_offset(&self.config_path, edits_offset)
    }

    pub(crate) fn save_and_sync_peers(&mut self) -> Result<()> {
        let db_bytes = self.metadata.save_for_master(&self.config_path)?;
        self.sync_peers_with_bytes(&db_bytes);
        Ok(())
    }

    pub(crate) fn save_file_and_sync_peers(&mut self, vpath: &str, async_peer_sync: bool) -> Result<()> {
        let Some(entry) = self.metadata.files.get(vpath).cloned() else {
            return self.save_and_sync_peers();
        };
        let mut touched_dirs = Vec::new();
        let mut cur = Path::new(vpath).parent();
        while let Some(p) = cur {
            let s = p.to_string_lossy();
            if s.is_empty() {
                break;
            }
            if let Some(d) = self.metadata.dirs.get(s.as_ref()) {
                touched_dirs.push(d.clone());
            }
            cur = p.parent();
        }
        self.metadata
            .save_file_upsert_for_master(&self.config_path, &entry, &touched_dirs)?;
        if async_peer_sync {
            enqueue_peer_sync(
                &self.config_path,
                &self.config.peers,
                &self.config.cluster_token,
            );
        } else if self.config.peers.iter().any(|p| !is_peer_in_backoff(p)) {
            if let Ok(db_bytes) = self.metadata.encode_sqlite_bytes() {
                self.sync_peers_with_bytes(&db_bytes);
            }
        }
        Ok(())
    }

    pub(crate) fn save_delete_file_and_sync_peers(&mut self, vpath: &str) -> Result<()> {
        self.metadata.version += 1;
        let edit = MetadataEdit::DeleteFile {
            version: self.metadata.version,
            virtual_path: vpath.to_string(),
            allocators: None,
        };
        self.metadata.append_edit_for_master(&self.config_path, &edit)?;
        enqueue_peer_sync(
            &self.config_path,
            &self.config.peers,
            &self.config.cluster_token,
        );
        Ok(())
    }

    pub(crate) fn save_delete_dir_and_sync_peers(&mut self, vpath: &str) -> Result<()> {
        self.metadata.version += 1;
        let edit = MetadataEdit::DeleteDir {
            version: self.metadata.version,
            virtual_path: vpath.to_string(),
        };
        self.metadata.append_edit_for_master(&self.config_path, &edit)?;
        enqueue_peer_sync(
            &self.config_path,
            &self.config.peers,
            &self.config.cluster_token,
        );
        Ok(())
    }

    pub(crate) fn save_dir_and_sync_peers(&mut self, dir_vpath: &str) -> Result<()> {
        let Some(dir) = self.metadata.dirs.get(dir_vpath).cloned() else {
            return self.save_and_sync_peers();
        };
        self.metadata.version += 1;
        let edit = MetadataEdit::UpsertDir {
            version: self.metadata.version,
            dir,
        };
        self.metadata.append_edit_for_master(&self.config_path, &edit)?;
        enqueue_peer_sync(
            &self.config_path,
            &self.config.peers,
            &self.config.cluster_token,
        );
        Ok(())
    }

    pub(crate) fn save_rename_and_sync_peers(&mut self, src: &str, dst: &str) -> Result<()> {
        let mut touched_dirs = Vec::new();
        let mut cur = Path::new(dst).parent();
        while let Some(p) = cur {
            let s = p.to_string_lossy();
            if s.is_empty() {
                break;
            }
            if let Some(d) = self.metadata.dirs.get(s.as_ref()) {
                touched_dirs.push(d.clone());
            }
            cur = p.parent();
        }
        self.metadata.version += 1;
        let edit = MetadataEdit::RenameFile {
            version: self.metadata.version,
            src: src.to_string(),
            dst: dst.to_string(),
            touched_dirs,
            allocators: None,
        };
        self.metadata.append_edit_for_master(&self.config_path, &edit)?;
        enqueue_peer_sync(
            &self.config_path,
            &self.config.peers,
            &self.config.cluster_token,
        );
        Ok(())
    }

    fn sync_peers_with_bytes(&self, db_bytes: &[u8]) {
        let active_peers: Vec<&String> = self
            .config
            .peers
            .iter()
            .filter(|p| !is_peer_in_backoff(p))
            .collect();
        if active_peers.is_empty() {
            return;
        }
        let cfg_toml = fs::read_to_string(&self.config_path).unwrap_or_default();
        let token = self.config.cluster_token.clone();
        for peer in active_peers {
            let _ = push_snapshot_to_peer(peer, &token, &cfg_toml, db_bytes, read_epoch(&self.config_path));
        }
    }

}

type SharedFileStamp = (Option<std::time::SystemTime>, u64);
type SharedClusterStamp = (SharedFileStamp, SharedFileStamp, SharedFileStamp);

struct SharedCachedState {
    stamp: SharedClusterStamp,
    edits_offset: u64,
    zfs: ZilogFs,
}

fn shared_stamp_of(p: &Path) -> SharedFileStamp {
    match fs::metadata(p) {
        Ok(m) => (m.modified().ok(), m.len()),
        Err(_) => (None, 0),
    }
}

fn shared_cluster_stamp(cfg: &Path) -> SharedClusterStamp {
    (
        shared_stamp_of(cfg),
        shared_stamp_of(&ClusterMetadata::master_meta_path(cfg)),
        shared_stamp_of(&ClusterMetadata::edits_path(cfg)),
    )
}

fn shared_state_cache(
) -> &'static std::sync::RwLock<std::collections::HashMap<PathBuf, SharedCachedState>> {
    static CACHE: std::sync::OnceLock<
        std::sync::RwLock<std::collections::HashMap<PathBuf, SharedCachedState>>,
    > = std::sync::OnceLock::new();
    CACHE.get_or_init(|| std::sync::RwLock::new(std::collections::HashMap::new()))
}

fn ensure_shared_state(
    guard: &mut std::collections::HashMap<PathBuf, SharedCachedState>,
    cfg: &Path,
    cur_stamp: SharedClusterStamp,
) -> Result<()> {
    let need_reload = match guard.get_mut(cfg) {
        Some(state) if state.stamp == cur_stamp => false,
        // `cur_stamp` was sampled BEFORE we got the write lock; another writer may have already
        // advanced the cached state past it. The cache is newer than the sample: keep it
        // (previously this fell through to a FULL SQLite reload on every concurrent write).
        Some(state) if state.stamp.0 == cur_stamp.0
            && state.stamp.1 == cur_stamp.1
            && cur_stamp.2.1 < state.edits_offset => false,
        Some(state) if state.stamp.1 == cur_stamp.1 && cur_stamp.2.1 >= state.edits_offset => {
            let reload_cfg = state.stamp.0 != cur_stamp.0;
            match state.zfs.catch_up_edits(state.edits_offset, reload_cfg) {
                Ok(new_off) => {
                    state.edits_offset = new_off;
                    state.stamp = cur_stamp;
                    false
                }
                Err(_) => true,
            }
        }
        _ => true,
    };
    if need_reload {
        let zfs = ZilogFs::open_readonly(cfg)?;
        let edits_offset = cur_stamp.2.1;
        guard.insert(
            cfg.to_path_buf(),
            SharedCachedState {
                stamp: cur_stamp,
                edits_offset,
                zfs,
            },
        );
    }
    Ok(())
}
