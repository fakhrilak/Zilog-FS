pub mod cluster;
pub mod display;
pub mod io;
pub mod namespace;
pub mod peer;

pub(crate) use cluster::stat_fs_bytes;
pub use display::{
    count_under, find_entries, format_bytes, format_count_output, format_disk_usage_table,
    format_du_output, format_ls_output, format_ls_output_opts, format_stat_output,
};
pub use peer::{
    decode_snapshot_frame, encode_snapshot_frame, pull_snapshot_from_peer, push_snapshot_to_peer,
    read_sync_log, sync_log_path,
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
            allocators: self.metadata.allocators.clone(),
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
            let _ = push_snapshot_to_peer(peer, &token, &cfg_toml, db_bytes);
        }
    }

}
