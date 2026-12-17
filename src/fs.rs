use crate::config::{DiskConfig, DiskState, ZilogConfig};
use crate::error::{Result, ZilogError};
use crate::metadata::{ClusterMetadata, DirEntry, FileChunk, FileEntry};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

const BLOCK_FILE: &str = "zilog.blk";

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
        let config = ZilogConfig::load(&config_path)?;
        let lock_file = if readonly {
            None
        } else {
            Some(acquire_cluster_lock(&config_path, false)?)
        };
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

    pub fn config(&self) -> &ZilogConfig {
        &self.config
    }

    /// Writes or overwrites a file as fixed-size blocks in `zilog.blk`,
    /// replicating across up to `replication_factor` active disks.
    pub fn put(&mut self, virtual_path: &str, data: &[u8]) -> Result<FileEntry> {
        let vpath = normalize_virtual_path(virtual_path)?;
        let active_len = self.config.active_disks().len();
        if active_len < self.config.min_replication {
            return Err(ZilogError::InvalidReplication {
                requested: active_len,
                min: self.config.min_replication,
            });
        }

        // Enforce write permission if overwriting an existing file.
        if let Some(old_entry) = self.metadata.files.get(&vpath) {
            check_posix_perm(old_entry.uid, old_entry.gid, old_entry.mode, true, &vpath)?;
        }

        // Free old blocks if overwriting an existing file.
        if let Some(old_entry) = self.metadata.files.get(&vpath).cloned() {
            self.free_entry_blocks(&old_entry);
        }

        let target_count = self.config.replication_factor.min(active_len);
        let sha256 = compute_sha256(data);
        let size = data.len() as u64;
        let block_size = self.config.block_size;

        let chosen_ids = self.select_target_disks(&[], target_count);
        let mut replica_blocks = BTreeMap::new();

        for disk_id in &chosen_ids {
            let disk = self
                .config
                .disk_by_id(disk_id)
                .ok_or_else(|| ZilogError::DiskNotFound(disk_id.clone()))?
                .clone();

            let block_ids = self.allocate_and_write_blocks(disk_id, &disk, data, block_size)?;
            replica_blocks.insert(disk_id.clone(), block_ids);
        }

        let next_version = self
            .metadata
            .files
            .get(&vpath)
            .map(|e| e.version + 1)
            .unwrap_or(1);

        let entry = FileEntry {
            virtual_path: vpath.clone(),
            size,
            sha256,
            version: next_version,
            uid: 0,
            gid: 0,
            mode: 0o644,
            replica_blocks,
            chunks: Vec::new(),
        };
        self.metadata.files.insert(vpath.clone(), entry.clone());
        self.ensure_parent_dirs(&vpath);
        self.reclaim_orphan_blocks();
        self.compact_all_active_disks();
        self.save_and_sync_peers()?;

        Ok(entry)
    }

    /// Streams a local file into `zilog.blk` in `block_size` chunks (O(block_size) RAM),
    /// replicating across up to `replication_factor` active disks.
    pub fn put_file(&mut self, virtual_path: &str, local_path: &Path) -> Result<FileEntry> {
        let vpath = normalize_virtual_path(virtual_path)?;
        let active_len = self.config.active_disks().len();
        if active_len < self.config.min_replication {
            return Err(ZilogError::InvalidReplication {
                requested: active_len,
                min: self.config.min_replication,
            });
        }

        let mut src = File::open(local_path)?;
        if let Some(old_entry) = self.metadata.files.get(&vpath) {
            check_posix_perm(old_entry.uid, old_entry.gid, old_entry.mode, true, &vpath)?;
        }
        let src_meta = src.metadata()?;
        let file_size = src_meta.len();
        #[cfg(unix)]
        let (uid, gid, mode) = {
            use std::os::unix::fs::MetadataExt;
            (src_meta.uid(), src_meta.gid(), src_meta.mode() & 0o7777)
        };
        #[cfg(not(unix))]
        let (uid, gid, mode) = (0u32, 0u32, 0o644u32);

        if let Some(old_entry) = self.metadata.files.get(&vpath).cloned() {
            self.free_entry_blocks(&old_entry);
        }

        let target_count = self.config.replication_factor.min(active_len);
        let block_size = self.config.block_size;
        let num_blocks = if file_size == 0 {
            0
        } else {
            (file_size as usize).div_ceil(block_size)
        };

        // Gather reachable active disks and their free filesystem space once.
        let mut disk_avail: HashMap<String, Option<u64>> = HashMap::new();
        for d in self.config.active_disks() {
            if let Some(ep) = d.endpoint() {
                if let Ok(st) = crate::worker::remote_health(ep) {
                    disk_avail.insert(d.id.clone(), st.fs_avail);
                }
            } else if ensure_disk_layout(&d.path).is_ok() {
                let (_, avail) = stat_fs_bytes(&d.path);
                disk_avail.insert(d.id.clone(), avail);
            }
        }
        if disk_avail.len() < self.config.min_replication {
            return Err(ZilogError::InvalidReplication {
                requested: disk_avail.len(),
                min: self.config.min_replication,
            });
        }

        let batch_bytes = self.config.batch_size_mb * 1024 * 1024;
        let batch_blocks = (batch_bytes / block_size).max(1).min(num_blocks.max(1));
        let mut whole_hasher = Sha256::new();
        let mut batch_buf = vec![0u8; batch_blocks * block_size];
        let mut chunks: Vec<FileChunk> = Vec::new();
        let mut extra_load: HashMap<String, usize> = HashMap::new();
        let mut chunk_idx = 0usize;
        let mut blocks_written = 0usize;

        while blocks_written < num_blocks {
            let cur_blocks = (num_blocks - blocks_written).min(batch_blocks);
            let target_bytes = cur_blocks * block_size;
            let mut filled = 0usize;
            while filled < target_bytes {
                let n = src.read(&mut batch_buf[filled..target_bytes])?;
                if n == 0 {
                    break;
                }
                filled += n;
            }
            if filled == 0 {
                break;
            }
            whole_hasher.update(&batch_buf[..filled]);
            let chunk_sha = compute_sha256(&batch_buf[..filled]);
            if filled < target_bytes {
                batch_buf[filled..target_bytes].fill(0);
            }

            let actual_blocks = filled.div_ceil(block_size);
            let padded_bytes = (actual_blocks * block_size) as u64;

            // Filter disks that have enough free space for this chunk.
            let mut eligible: Vec<String> = disk_avail
                .iter()
                .filter(|(_, avail)| avail.map(|a| a >= padded_bytes + 65536).unwrap_or(true))
                .map(|(id, _)| id.clone())
                .collect();
            if eligible.is_empty() {
                eligible = disk_avail.keys().cloned().collect();
            }

            let chosen =
                self.select_target_disks_with_load(&eligible, &[], target_count, &extra_load);
            let mut chunk_reps = BTreeMap::new();

            for disk_id in chosen {
                let disk = self.config.disk_by_id(&disk_id).unwrap().clone();
                let block_ids = self
                    .metadata
                    .allocators
                    .entry(disk_id.clone())
                    .or_default()
                    .allocate(actual_blocks);

                let write_res = if let Some(ep) = disk.endpoint() {
                    crate::worker::remote_write_blocks(
                        ep,
                        &block_ids,
                        &batch_buf[..filled],
                        block_size,
                    )
                } else {
                    write_blocks_to_disk(&disk.path, &block_ids, &batch_buf[..filled], block_size)
                };

                if write_res.is_ok() {
                    chunk_reps.insert(disk_id.clone(), block_ids);
                    *extra_load.entry(disk_id.clone()).or_insert(0) += actual_blocks;
                    if let Some(Some(avail)) = disk_avail.get_mut(&disk_id) {
                        *avail = avail.saturating_sub(padded_bytes);
                    }
                } else {
                    self.metadata
                        .allocators
                        .entry(disk_id.clone())
                        .or_default()
                        .free(&block_ids);
                    disk_avail.remove(&disk_id);
                }
            }

            // If a disk failed mid-chunk and we're below target_count, try replacement disk(s).
            while chunk_reps.len() < target_count {
                let already: Vec<String> = chunk_reps.keys().cloned().collect();
                let pool: Vec<String> = disk_avail
                    .iter()
                    .filter(|(id, avail)| {
                        !already.contains(id)
                            && avail.map(|a| a >= padded_bytes + 65536).unwrap_or(true)
                    })
                    .map(|(id, _)| id.clone())
                    .collect();
                if pool.is_empty() {
                    break;
                }
                let next_picks = self.select_target_disks_with_load(&pool, &already, 1, &extra_load);
                let Some(rep_id) = next_picks.into_iter().next() else {
                    break;
                };
                let disk = self.config.disk_by_id(&rep_id).unwrap().clone();
                let block_ids = self
                    .metadata
                    .allocators
                    .entry(rep_id.clone())
                    .or_default()
                    .allocate(actual_blocks);
                let write_res = if let Some(ep) = disk.endpoint() {
                    crate::worker::remote_write_blocks(
                        ep,
                        &block_ids,
                        &batch_buf[..filled],
                        block_size,
                    )
                } else {
                    write_blocks_to_disk(&disk.path, &block_ids, &batch_buf[..filled], block_size)
                };
                if write_res.is_ok() {
                    chunk_reps.insert(rep_id.clone(), block_ids);
                    *extra_load.entry(rep_id.clone()).or_insert(0) += actual_blocks;
                    if let Some(Some(avail)) = disk_avail.get_mut(&rep_id) {
                        *avail = avail.saturating_sub(padded_bytes);
                    }
                } else {
                    self.metadata
                        .allocators
                        .entry(rep_id.clone())
                        .or_default()
                        .free(&block_ids);
                    disk_avail.remove(&rep_id);
                }
            }

            if chunk_reps.len() < self.config.min_replication {
                // Free any blocks allocated in previous chunks before aborting.
                for c in &chunks {
                    for (did, blks) in &c.replica_blocks {
                        self.metadata
                            .allocators
                            .entry(did.clone())
                            .or_default()
                            .free(blks);
                    }
                }
                for (did, blks) in &chunk_reps {
                    self.metadata
                        .allocators
                        .entry(did.clone())
                        .or_default()
                        .free(blks);
                }
                return Err(ZilogError::InvalidReplication {
                    requested: chunk_reps.len(),
                    min: self.config.min_replication,
                });
            }

            chunks.push(FileChunk {
                index: chunk_idx,
                size: filled as u64,
                sha256: chunk_sha,
                replica_blocks: chunk_reps,
            });
            chunk_idx += 1;
            blocks_written += actual_blocks;
        }

        let digest = whole_hasher.finalize();
        let mut sha256 = String::with_capacity(digest.len() * 2);
        for byte in digest {
            use std::fmt::Write as _;
            let _ = write!(&mut sha256, "{:02x}", byte);
        }

        let next_version = self
            .metadata
            .files
            .get(&vpath)
            .map(|e| e.version + 1)
            .unwrap_or(1);

        let entry = FileEntry {
            virtual_path: vpath.clone(),
            size: file_size,
            sha256,
            version: next_version,
            uid,
            gid,
            mode,
            replica_blocks: BTreeMap::new(),
            chunks,
        };
        self.metadata.files.insert(vpath.clone(), entry.clone());
        self.ensure_parent_dirs(&vpath);
        self.reclaim_orphan_blocks();
        self.compact_all_active_disks();
        self.save_and_sync_peers()?;

        Ok(entry)
    }

    /// Reads and checksum-verifies a file by reassembling its blocks from any healthy active replica.
    pub fn get(&self, virtual_path: &str) -> Result<Vec<u8>> {
        let vpath = normalize_virtual_path(virtual_path)?;
        let entry = self
            .metadata
            .files
            .get(&vpath)
            .ok_or_else(|| ZilogError::FileNotFound(vpath.clone()))?;
        check_posix_perm(entry.uid, entry.gid, entry.mode, false, &vpath)?;

        self.read_verified_from_replicas(entry, None)
    }

    /// Streams a checksum-verified file to `writer` in `block_size` chunks (O(block_size) RAM).
    pub fn get_to_writer(&self, virtual_path: &str, writer: &mut dyn Write) -> Result<u64> {
        let vpath = normalize_virtual_path(virtual_path)?;
        let entry = self
            .metadata
            .files
            .get(&vpath)
            .ok_or_else(|| ZilogError::FileNotFound(vpath.clone()))?;
        check_posix_perm(entry.uid, entry.gid, entry.mode, false, &vpath)?;

        if entry.chunks.is_empty() {
            return self.stream_replica_map_to_writer(
                &entry.virtual_path,
                &entry.replica_blocks,
                entry.size,
                &entry.sha256,
                writer,
            );
        }

        for chunk in &entry.chunks {
            self.stream_replica_map_to_writer(
                &entry.virtual_path,
                &chunk.replica_blocks,
                chunk.size,
                &chunk.sha256,
                writer,
            )?;
        }
        Ok(entry.size)
    }

    /// Reads a byte range `[offset, offset + len)` from a virtual file without loading unneeded chunks.
    pub fn read_range(&self, virtual_path: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        let vpath = normalize_virtual_path(virtual_path)?;
        let entry = self
            .metadata
            .files
            .get(&vpath)
            .ok_or_else(|| ZilogError::FileNotFound(vpath.clone()))?;
        check_posix_perm(entry.uid, entry.gid, entry.mode, false, &vpath)?;

        if offset >= entry.size || len == 0 {
            return Ok(Vec::new());
        }
        let target_end = offset.saturating_add(len as u64).min(entry.size);

        if entry.chunks.is_empty() {
            let data = self.read_verified_from_map(
                &vpath,
                &entry.replica_blocks,
                entry.size,
                &entry.sha256,
                None,
            )?;
            let start = offset as usize;
            let end = (target_end as usize).min(data.len());
            return Ok(data[start..end].to_vec());
        }

        let mut out = Vec::with_capacity((target_end - offset) as usize);
        let mut cursor = 0u64;
        for chunk in &entry.chunks {
            let chunk_end = cursor + chunk.size;
            if chunk_end > offset && cursor < target_end {
                let data = self.read_verified_from_map(
                    &vpath,
                    &chunk.replica_blocks,
                    chunk.size,
                    &chunk.sha256,
                    None,
                )?;
                let rel_start = offset.saturating_sub(cursor) as usize;
                let rel_end = (target_end.min(chunk_end) - cursor) as usize;
                if rel_start < data.len() {
                    out.extend_from_slice(&data[rel_start..rel_end.min(data.len())]);
                }
            }
            cursor = chunk_end;
            if cursor >= target_end {
                break;
            }
        }
        Ok(out)
    }

    fn stream_replica_map_to_writer(
        &self,
        vpath: &str,
        replica_blocks: &BTreeMap<String, Vec<u64>>,
        expected_size: u64,
        expected_sha256: &str,
        writer: &mut dyn Write,
    ) -> Result<u64> {
        let block_size = self.config.block_size;
        let mut last_err = None;

        for (disk_id, block_ids) in replica_blocks {
            let Some(disk) = self.config.disk_by_id(disk_id) else {
                continue;
            };
            if disk.state != DiskState::Active {
                continue;
            }
            if let Some(ep) = disk.endpoint() {
                match crate::worker::remote_read_blocks(ep, block_ids, expected_size, block_size) {
                    Ok(bytes) if compute_sha256(&bytes) == expected_sha256 => {
                        writer.write_all(&bytes)?;
                        writer.flush()?;
                        return Ok(expected_size);
                    }
                    Ok(_) => {
                        last_err = Some(ZilogError::ChecksumMismatch {
                            path: vpath.to_string(),
                            disk_id: disk_id.clone(),
                            expected: expected_sha256.to_string(),
                            actual: "<mismatch>".to_string(),
                        });
                    }
                    Err(e) => {
                        last_err = Some(e);
                    }
                }
                continue;
            }
            match verify_blocks_streaming(
                &disk.path,
                block_ids,
                expected_size,
                block_size,
                expected_sha256,
            ) {
                Ok(true) => {
                    stream_blocks_to_writer(&disk.path, block_ids, expected_size, block_size, writer)?;
                    return Ok(expected_size);
                }
                Ok(false) => {
                    last_err = Some(ZilogError::ChecksumMismatch {
                        path: vpath.to_string(),
                        disk_id: disk_id.clone(),
                        expected: expected_sha256.to_string(),
                        actual: "<mismatch>".to_string(),
                    });
                }
                Err(e) => {
                    last_err = Some(ZilogError::Io(e));
                }
            }
        }

        Err(last_err.unwrap_or_else(|| ZilogError::NoHealthyReplica(vpath.to_string())))
    }

    /// Moves a file to `.Trash/<virtual_path>` (or permanently deletes if already in `.Trash/`).
    pub fn delete(&mut self, virtual_path: &str) -> Result<bool> {
        let vpath = normalize_virtual_path(virtual_path)?;
        if vpath == ".Trash" || vpath.starts_with(".Trash/") {
            self.delete_permanent(&vpath)?;
            return Ok(true);
        }

        if let Some(existing) = self.metadata.files.get(&vpath) {
            check_posix_perm(existing.uid, existing.gid, existing.mode, true, &vpath)?;
        }
        let Some(mut entry) = self.metadata.files.remove(&vpath) else {
            return self.rmdir(&vpath).map(|()| true);
        };

        let trash_path = format!(".Trash/{vpath}");
        // If an older trashed copy exists at the same path, free its blocks first.
        if let Some(old_trash) = self.metadata.files.remove(&trash_path) {
            self.free_entry_blocks(&old_trash);
        }

        entry.virtual_path = trash_path.clone();
        self.metadata.files.insert(trash_path.clone(), entry);
        self.ensure_parent_dirs(&trash_path);
        self.compact_all_active_disks();

        self.save_and_sync_peers()?;
        Ok(false)
    }

    /// Permanently deletes a file from metadata, frees its blocks, and compacts trailing free blocks.
    pub fn delete_permanent(&mut self, virtual_path: &str) -> Result<()> {
        let vpath = normalize_virtual_path(virtual_path)?;
        if let Some(existing) = self.metadata.files.get(&vpath) {
            check_posix_perm(existing.uid, existing.gid, existing.mode, true, &vpath)?;
        }
        let Some(entry) = self.metadata.files.remove(&vpath) else {
            let prefix = format!("{vpath}/");
            let sub_files: Vec<String> = self
                .metadata
                .files
                .keys()
                .filter(|k| k.starts_with(&prefix))
                .cloned()
                .collect();
            let sub_dirs: Vec<String> = self
                .metadata
                .dirs
                .keys()
                .filter(|k| *k == &vpath || k.starts_with(&prefix))
                .cloned()
                .collect();
            if sub_files.is_empty() && sub_dirs.is_empty() {
                return Err(ZilogError::FileNotFound(vpath));
            }
            for k in sub_files {
                if let Some(e) = self.metadata.files.remove(&k) {
                    self.free_entry_blocks(&e);
                }
            }
            for d in sub_dirs {
                self.metadata.dirs.remove(&d);
            }
            self.reclaim_orphan_blocks();
            self.compact_all_active_disks();
            self.save_and_sync_peers()?;
            return Ok(());
        };

        self.free_entry_blocks(&entry);

        self.reclaim_orphan_blocks();
        self.compact_all_active_disks();
        self.save_and_sync_peers()?;
        Ok(())
    }

    /// Restores a file from `.Trash/<path>` back to `<path>`.
    pub fn restore(&mut self, virtual_path: &str) -> Result<FileEntry> {
        let norm = normalize_virtual_path(virtual_path)?;
        let (trash_path, dest_path) = if let Some(rest) = norm.strip_prefix(".Trash/") {
            (norm.clone(), rest.to_string())
        } else {
            (format!(".Trash/{norm}"), norm)
        };

        let mut entry = self
            .metadata
            .files
            .remove(&trash_path)
            .ok_or_else(|| ZilogError::FileNotFound(trash_path.clone()))?;

        if let Some(existing) = self.metadata.files.remove(&dest_path) {
            self.free_entry_blocks(&existing);
        }

        entry.virtual_path = dest_path.clone();
        self.metadata.files.insert(dest_path.clone(), entry.clone());
        self.ensure_parent_dirs(&dest_path);
        self.compact_all_active_disks();

        self.save_and_sync_peers()?;
        Ok(entry)
    }

    /// Permanently deletes all files inside `.Trash/` and reclaims their blocks.
    pub fn empty_trash(&mut self) -> Result<usize> {
        let trash_keys: Vec<String> = self
            .metadata
            .files
            .keys()
            .filter(|k| k.starts_with(".Trash/"))
            .cloned()
            .collect();

        let count = trash_keys.len();
        for key in trash_keys {
            if let Some(entry) = self.metadata.files.remove(&key) {
                self.free_entry_blocks(&entry);
            }
        }

        self.metadata
            .dirs
            .retain(|k, _| k != ".Trash" && !k.starts_with(".Trash/"));

        self.reclaim_orphan_blocks();
        self.compact_all_active_disks();
        self.save_and_sync_peers()?;
        Ok(count)
    }

    /// Returns metadata for a single file.
    pub fn get_entry(&self, virtual_path: &str) -> Result<&FileEntry> {
        let vpath = normalize_virtual_path(virtual_path)?;
        self.metadata
            .files
            .get(&vpath)
            .ok_or_else(|| ZilogError::FileNotFound(vpath))
    }

    /// Creates a virtual directory (and any missing parent directories).
    pub fn mkdir(&mut self, virtual_path: &str) -> Result<DirEntry> {
        let vpath = normalize_virtual_path(virtual_path)?;
        self.ensure_parent_dirs(&vpath);
        #[cfg(unix)]
        let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        #[cfg(not(unix))]
        let (uid, gid) = (0u32, 0u32);

        let dir = self
            .metadata
            .dirs
            .entry(vpath.clone())
            .or_insert_with(|| DirEntry {
                virtual_path: vpath,
                uid,
                gid,
                mode: 0o755,
            })
            .clone();

        self.save_and_sync_peers()?;
        Ok(dir)
    }

    /// Removes an empty virtual directory.
    pub fn rmdir(&mut self, virtual_path: &str) -> Result<()> {
        let vpath = normalize_virtual_path(virtual_path)?;
        let prefix = format!("{vpath}/");
        let has_children = self.metadata.files.keys().any(|k| k.starts_with(&prefix))
            || self.metadata.dirs.keys().any(|k| k.starts_with(&prefix));
        if has_children {
            return Err(ZilogError::InvalidPath(format!(
                "Directory not empty: {vpath}"
            )));
        }
        if self.metadata.dirs.remove(&vpath).is_none() {
            return Err(ZilogError::FileNotFound(vpath));
        }
        self.save_and_sync_peers()?;
        Ok(())
    }

    /// Renames or moves a virtual file or directory (metadata-only, no block re-copy).
    pub fn rename(&mut self, src_path: &str, dst_path: &str) -> Result<()> {
        let src = normalize_virtual_path(src_path)?;
        let dst = normalize_virtual_path(dst_path)?;
        if src == dst {
            return Ok(());
        }

        if let Some(mut entry) = self.metadata.files.remove(&src) {
            if let Some(old_dst) = self.metadata.files.remove(&dst) {
                self.free_entry_blocks(&old_dst);
                self.reclaim_orphan_blocks();
            }
            entry.virtual_path = dst.clone();
            self.ensure_parent_dirs(&dst);
            self.metadata.files.insert(dst, entry);
            self.save_and_sync_peers()?;
            return Ok(());
        }

        let src_prefix = format!("{src}/");
        let dst_prefix = format!("{dst}/");
        let has_dir = self.metadata.dirs.contains_key(&src)
            || self.metadata.files.keys().any(|k| k.starts_with(&src_prefix));
        if !has_dir {
            return Err(ZilogError::FileNotFound(src));
        }

        self.ensure_parent_dirs(&dst);
        if let Some(mut dir_entry) = self.metadata.dirs.remove(&src) {
            dir_entry.virtual_path = dst.clone();
            self.metadata.dirs.insert(dst.clone(), dir_entry);
        }

        let sub_dirs: Vec<String> = self
            .metadata
            .dirs
            .keys()
            .filter(|k| k.starts_with(&src_prefix))
            .cloned()
            .collect();
        for old_k in sub_dirs {
            if let Some(mut d) = self.metadata.dirs.remove(&old_k) {
                let new_k = format!("{dst_prefix}{}", &old_k[src_prefix.len()..]);
                d.virtual_path = new_k.clone();
                self.metadata.dirs.insert(new_k, d);
            }
        }

        let sub_files: Vec<String> = self
            .metadata
            .files
            .keys()
            .filter(|k| k.starts_with(&src_prefix))
            .cloned()
            .collect();
        for old_k in sub_files {
            if let Some(mut f) = self.metadata.files.remove(&old_k) {
                let new_k = format!("{dst_prefix}{}", &old_k[src_prefix.len()..]);
                if let Some(old_dst) = self.metadata.files.remove(&new_k) {
                    self.free_entry_blocks(&old_dst);
                }
                f.virtual_path = new_k.clone();
                self.metadata.files.insert(new_k, f);
            }
        }

        self.reclaim_orphan_blocks();
        self.save_and_sync_peers()?;
        Ok(())
    }

    /// Returns metadata for a directory (including root `""`), defaulting to `0755 root:root`.
    pub fn get_dir_entry(&self, dir_path: &str) -> DirEntry {
        let key = dir_path.trim_matches('/').to_string();
        self.metadata
            .dirs
            .get(&key)
            .cloned()
            .unwrap_or_else(|| DirEntry::with_defaults(key))
    }

    /// Updates POSIX ownership (uid and/or gid) on a file or directory (including `/`).
    pub fn chown(
        &mut self,
        virtual_path: &str,
        uid: Option<u32>,
        gid: Option<u32>,
    ) -> Result<DirEntry> {
        let trimmed = virtual_path.trim_matches('/');
        if trimmed.is_empty() {
            let dir = self
                .metadata
                .dirs
                .entry(String::new())
                .or_insert_with(|| DirEntry::with_defaults(String::new()));
            if let Some(u) = uid {
                dir.uid = u;
            }
            if let Some(g) = gid {
                dir.gid = g;
            }
            let out = dir.clone();
            self.save_and_sync_peers()?;
            return Ok(out);
        }

        let vpath = normalize_virtual_path(virtual_path)?;
        if let Some(entry) = self.metadata.files.get_mut(&vpath) {
            if let Some(u) = uid {
                entry.uid = u;
            }
            if let Some(g) = gid {
                entry.gid = g;
            }
            let out = DirEntry {
                virtual_path: entry.virtual_path.clone(),
                uid: entry.uid,
                gid: entry.gid,
                mode: entry.mode,
            };
            self.save_and_sync_peers()?;
            return Ok(out);
        }

        if self.dir_exists(&vpath) {
            let dir = self
                .metadata
                .dirs
                .entry(vpath.clone())
                .or_insert_with(|| DirEntry::with_defaults(vpath));
            if let Some(u) = uid {
                dir.uid = u;
            }
            if let Some(g) = gid {
                dir.gid = g;
            }
            let out = dir.clone();
            self.save_and_sync_peers()?;
            return Ok(out);
        }

        Err(ZilogError::FileNotFound(vpath))
    }

    /// Updates POSIX mode bits on a file or directory (including `/`).
    pub fn chmod(&mut self, virtual_path: &str, mode: u32) -> Result<DirEntry> {
        let trimmed = virtual_path.trim_matches('/');
        if trimmed.is_empty() {
            let dir = self
                .metadata
                .dirs
                .entry(String::new())
                .or_insert_with(|| DirEntry::with_defaults(String::new()));
            dir.mode = mode & 0o7777;
            let out = dir.clone();
            self.save_and_sync_peers()?;
            return Ok(out);
        }

        let vpath = normalize_virtual_path(virtual_path)?;
        if let Some(entry) = self.metadata.files.get_mut(&vpath) {
            entry.mode = mode & 0o7777;
            let out = DirEntry {
                virtual_path: entry.virtual_path.clone(),
                uid: entry.uid,
                gid: entry.gid,
                mode: entry.mode,
            };
            self.save_and_sync_peers()?;
            return Ok(out);
        }

        if self.dir_exists(&vpath) {
            let dir = self
                .metadata
                .dirs
                .entry(vpath.clone())
                .or_insert_with(|| DirEntry::with_defaults(vpath));
            dir.mode = mode & 0o7777;
            let out = dir.clone();
            self.save_and_sync_peers()?;
            return Ok(out);
        }

        Err(ZilogError::FileNotFound(vpath))
    }

    fn dir_exists(&self, dir_path: &str) -> bool {
        if self.metadata.dirs.contains_key(dir_path) {
            return true;
        }
        let prefix = format!("{dir_path}/");
        self.metadata
            .files
            .keys()
            .any(|k| k.starts_with(&prefix))
    }

    fn ensure_parent_dirs(&mut self, vpath: &str) {
        let mut cur = Path::new(vpath);
        while let Some(parent) = cur.parent() {
            let s = parent.to_string_lossy();
            if s.is_empty() {
                break;
            }
            self.metadata
                .dirs
                .entry(s.to_string())
                .or_insert_with(|| DirEntry::with_defaults(s.to_string()));
            cur = parent;
        }
    }

    /// Lists all files tracked by zilog-FS.
    pub fn list(&self) -> Vec<&FileEntry> {
        self.metadata.files.values().collect()
    }

    /// Lists all directories tracked by zilog-FS.
    pub fn list_dirs(&self) -> Vec<&DirEntry> {
        self.metadata.dirs.values().collect()
    }

    /// Returns a snapshot of cluster status and replication health.
    pub fn status(&self) -> ClusterStatus {
        let active_disks: Vec<DiskConfig> = self
            .config
            .disks
            .iter()
            .filter(|d| d.state == DiskState::Active)
            .cloned()
            .collect();
        let decommissioned_disks: Vec<DiskConfig> = self
            .config
            .disks
            .iter()
            .filter(|d| d.state == DiskState::Decommissioned)
            .cloned()
            .collect();

        let block_size = self.config.block_size as u64;
        let disk_blk_lens: HashMap<&str, Option<u64>> = active_disks
            .iter()
            .map(|d| {
                let len = if let Some(ep) = d.endpoint() {
                    crate::worker::remote_health(ep)
                        .ok()
                        .map(|s| s.blk_bytes)
                } else if d.path.join(BLOCK_FILE).exists() {
                    fs::metadata(d.path.join(BLOCK_FILE))
                        .ok()
                        .map(|m| m.len())
                } else {
                    None
                };
                (d.id.as_str(), len)
            })
            .collect();

        let under_replicated_files = self
            .metadata
            .files
            .values()
            .filter(|entry| {
                let is_healthy_map = |rep_map: &BTreeMap<String, Vec<u64>>| {
                    let healthy_count = rep_map
                        .iter()
                        .filter(|(id, blocks)| {
                            let Some(Some(blk_len)) = disk_blk_lens.get(id.as_str()) else {
                                return false;
                            };
                            blocks
                                .iter()
                                .all(|&b| (b + 1) * block_size <= *blk_len)
                        })
                        .count();
                    healthy_count < self.config.replication_factor
                };
                if entry.chunks.is_empty() {
                    is_healthy_map(&entry.replica_blocks)
                } else {
                    entry.chunks.iter().any(|c| is_healthy_map(&c.replica_blocks))
                }
            })
            .count();

        ClusterStatus {
            replication_factor: self.config.replication_factor,
            min_replication: self.config.min_replication,
            block_size: self.config.block_size,
            total_disks: self.config.disks.len(),
            active_disks,
            decommissioned_disks,
            total_files: self.metadata.files.len(),
            under_replicated_files,
        }
    }

    /// Returns actual on-disk (`zilog.blk`, `zilog.meta`) and underlying filesystem sizes per disk.
    pub fn disk_usage(&self) -> Vec<DiskUsage> {
        self.config
            .disks
            .iter()
            .map(|d| {
                if let Some(ep) = d.endpoint() {
                    match crate::worker::remote_health(ep) {
                        Ok(st) => {
                            let desc = d.description.clone().or_else(|| {
                                (!st.data_dir.is_empty()).then_some(st.data_dir.clone())
                            });
                            DiskUsage {
                                id: d.id.clone(),
                                state: d.state,
                                path: d.path.clone(),
                                description: desc,
                                exists: st.ok,
                                blk_bytes: st.blk_bytes,
                                meta_bytes: st.meta_bytes,
                                fs_total_bytes: st.fs_total,
                                fs_avail_bytes: st.fs_avail,
                            }
                        }
                        Err(_) => DiskUsage {
                            id: d.id.clone(),
                            state: d.state,
                            path: d.path.clone(),
                            description: d.description.clone(),
                            exists: false,
                            blk_bytes: 0,
                            meta_bytes: 0,
                            fs_total_bytes: None,
                            fs_avail_bytes: None,
                        },
                    }
                } else {
                    let exists = d.path.exists();
                    let blk_bytes = fs::metadata(d.path.join(BLOCK_FILE))
                        .map(|m| m.len())
                        .unwrap_or(0);
                    let meta_bytes = fs::metadata(d.path.join("zilog.meta"))
                        .map(|m| m.len())
                        .unwrap_or(0);
                    let (fs_total_bytes, fs_avail_bytes) = if exists {
                        stat_fs_bytes(&d.path)
                    } else {
                        (None, None)
                    };
                    DiskUsage {
                        id: d.id.clone(),
                        state: d.state,
                        path: d.path.clone(),
                        description: d.description.clone(),
                        exists,
                        blk_bytes,
                        meta_bytes,
                        fs_total_bytes,
                        fs_avail_bytes,
                    }
                }
            })
            .collect()
    }

    /// Safely decommissions any disk while enforcing `min_replication` (at least 1).
    /// Migrates block replicas to remaining active disks before taking the disk offline.
    pub fn decom(&mut self, disk_id_or_path: &str) -> Result<DecomReport> {
        let idx = self
            .config
            .find_disk_index(disk_id_or_path)
            .ok_or_else(|| ZilogError::DiskNotFound(disk_id_or_path.to_string()))?;

        if self.config.disks[idx].state == DiskState::Decommissioned {
            return Err(ZilogError::DiskAlreadyDecommissioned(
                self.config.disks[idx].id.clone(),
            ));
        }

        let target_disk_id = self.config.disks[idx].id.clone();
        let active_count = self.config.active_disks().len();
        let active_after = active_count.saturating_sub(1);

        if active_after < self.config.min_replication {
            return Err(ZilogError::CannotDecommissionBelowMin {
                disk_id: target_disk_id,
                active_after,
                min_replication: self.config.min_replication,
            });
        }

        let remaining_active_ids: Vec<String> = self
            .config
            .disks
            .iter()
            .filter(|d| d.state == DiskState::Active && d.id != target_disk_id)
            .map(|d| d.id.clone())
            .collect();
        let remaining_set: HashSet<String> = remaining_active_ids.iter().cloned().collect();
        let desired_replicas = self.config.replication_factor.min(active_after);
        let block_size = self.config.block_size;

        let mut files_migrated = 0usize;
        let vpaths: Vec<String> = self.metadata.files.keys().cloned().collect();

        for vpath in vpaths {
            let entry = self.metadata.files.get(&vpath).unwrap().clone();
            if entry.chunks.is_empty() {
                if !entry.replica_blocks.contains_key(&target_disk_id) {
                    continue;
                }
                let mut kept = entry
                    .replica_blocks
                    .iter()
                    .filter(|(id, _)| *id != &target_disk_id && remaining_set.contains(*id))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect::<BTreeMap<_, _>>();
                if kept.len() < desired_replicas {
                    let data = self.read_verified_from_map(
                        &entry.virtual_path,
                        &entry.replica_blocks,
                        entry.size,
                        &entry.sha256,
                        None,
                    )?;
                    let needed = desired_replicas - kept.len();
                    let already_on: Vec<String> = kept.keys().cloned().collect();
                    let candidates =
                        self.select_target_disks_from(&remaining_active_ids, &already_on, needed);
                    for cand_id in candidates {
                        let cand_disk = self.config.disk_by_id(&cand_id).unwrap().clone();
                        let block_ids =
                            self.allocate_and_write_blocks(&cand_id, &cand_disk, &data, block_size)?;
                        kept.insert(cand_id, block_ids);
                        files_migrated += 1;
                    }
                }
                if kept.len() < self.config.min_replication {
                    return Err(ZilogError::CannotDecommissionBelowMin {
                        disk_id: target_disk_id,
                        active_after: kept.len(),
                        min_replication: self.config.min_replication,
                    });
                }
                if let Some(mut_entry) = self.metadata.files.get_mut(&vpath) {
                    mut_entry.replica_blocks = kept;
                }
            } else {
                let mut updated_chunks = entry.chunks.clone();
                let mut changed = false;
                for chunk in &mut updated_chunks {
                    if !chunk.replica_blocks.contains_key(&target_disk_id) {
                        continue;
                    }
                    changed = true;
                    let mut kept: BTreeMap<String, Vec<u64>> = chunk
                        .replica_blocks
                        .iter()
                        .filter(|(id, _)| *id != &target_disk_id && remaining_set.contains(*id))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    if kept.len() < desired_replicas {
                        let data = self.read_verified_from_map(
                            &entry.virtual_path,
                            &chunk.replica_blocks,
                            chunk.size,
                            &chunk.sha256,
                            None,
                        )?;
                        let needed = desired_replicas - kept.len();
                        let already_on: Vec<String> = kept.keys().cloned().collect();
                        let candidates = self.select_target_disks_from(
                            &remaining_active_ids,
                            &already_on,
                            needed,
                        );
                        for cand_id in candidates {
                            let cand_disk = self.config.disk_by_id(&cand_id).unwrap().clone();
                            let block_ids = self.allocate_and_write_blocks(
                                &cand_id, &cand_disk, &data, block_size,
                            )?;
                            kept.insert(cand_id, block_ids);
                            files_migrated += 1;
                        }
                    }
                    if kept.len() < self.config.min_replication {
                        return Err(ZilogError::CannotDecommissionBelowMin {
                            disk_id: target_disk_id,
                            active_after: kept.len(),
                            min_replication: self.config.min_replication,
                        });
                    }
                    chunk.replica_blocks = kept;
                }
                if changed && let Some(mut_entry) = self.metadata.files.get_mut(&vpath) {
                    mut_entry.chunks = updated_chunks;
                }
            }
        }

        self.config.disks[idx].state = DiskState::Decommissioned;
        self.config.save(&self.config_path)?;

        self.save_and_sync_peers()?;

        Ok(DecomReport {
            disk_id: target_disk_id,
            files_migrated,
            active_disks_remaining: active_after,
        })
    }

    /// Recommissions an existing decommissioned disk or adds a new disk,
    /// then automatically syncs under-replicated blocks from other active disks.
    pub fn recom(&mut self, disk_id: &str, path: Option<PathBuf>) -> Result<SyncReport> {
        if let Some(ref candidate_path) = path {
            let norm_candidate =
                fs::canonicalize(candidate_path).unwrap_or_else(|_| candidate_path.clone());
            for disk in &self.config.disks {
                if disk.id != disk_id {
                    let norm_existing =
                        fs::canonicalize(&disk.path).unwrap_or_else(|_| disk.path.clone());
                    if norm_existing == norm_candidate {
                        return Err(ZilogError::DiskPathAlreadyInUse {
                            path: candidate_path.clone(),
                            disk_id: disk.id.clone(),
                        });
                    }
                }
            }
        }

        if let Some(idx) = self.config.find_disk_index(disk_id) {
            if let Some(new_path) = path {
                self.config.disks[idx].path = new_path;
            }
            self.config.disks[idx].state = DiskState::Active;
            ensure_disk_for_config(&self.config.disks[idx])?;
        } else {
            let disk_path = path.ok_or_else(|| ZilogError::MissingDiskPath(disk_id.to_string()))?;
            let disk = DiskConfig {
                id: disk_id.to_string(),
                path: disk_path,
                state: DiskState::Active,
                description: None,
            };
            ensure_disk_for_config(&disk)?;
            self.config.disks.push(disk);
        }

        self.config.save(&self.config_path)?;
        self.sync()
    }

    /// Updates the human-readable description for a configured disk.
    pub fn set_disk_description(&mut self, disk_id: &str, desc: Option<String>) -> Result<()> {
        let idx = self
            .config
            .find_disk_index(disk_id)
            .ok_or_else(|| ZilogError::DiskNotFound(disk_id.to_string()))?;
        self.config.disks[idx].description = desc;
        self.config.save(&self.config_path)?;
        Ok(())
    }

    /// Resets allocator & stale replica pointers for a disk that rejoined with `--clean` (empty `zilog.blk`).
    pub fn reset_disk_for_clean_rejoin(&mut self, disk_id: &str) {
        self.metadata.allocators.remove(disk_id);
        self.metadata.disk_offline_since.remove(disk_id);
        for entry in self.metadata.files.values_mut() {
            entry.replica_blocks.remove(disk_id);
            for chunk in &mut entry.chunks {
                chunk.replica_blocks.remove(disk_id);
            }
        }
    }

    /// Repairs under-replicated files, evicts disks offline >= `offline_grace_secs`,
    /// and removes stale/corrupt block pointers across all active disks.
    pub fn sync(&mut self) -> Result<SyncReport> {
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let grace = self.config.offline_grace_secs;
        let mut log_events = Vec::new();

        // Check reachability of all active disks and evict any that have been dead >= offline_grace_secs.
        let active_snapshot: Vec<DiskConfig> =
            self.config.active_disks().into_iter().cloned().collect();
        let mut reachable_count = 0usize;
        let mut newly_evicted = Vec::new();
        for d in &active_snapshot {
            let is_up = if let Some(ep) = d.endpoint() {
                crate::worker::remote_health(ep).is_ok()
            } else {
                d.path.exists()
            };
            if is_up {
                self.metadata.disk_offline_since.remove(&d.id);
                reachable_count += 1;
            } else {
                let since = *self
                    .metadata
                    .disk_offline_since
                    .entry(d.id.clone())
                    .or_insert(now_secs);
                if grace > 0 && now_secs.saturating_sub(since) >= grace {
                    newly_evicted.push(d.id.clone());
                }
            }
        }

        if !newly_evicted.is_empty() && reachable_count >= self.config.min_replication {
            for dead_id in newly_evicted {
                if let Some(idx) = self.config.find_disk_index(&dead_id) {
                    self.config.disks[idx].state = DiskState::Decommissioned;
                    self.metadata.disk_offline_since.remove(&dead_id);
                    log_events.push(format!(
                        "EVICTED {dead_id} (offline >= {grace}s; relocating replicas)"
                    ));
                }
            }
            let _ = self.config.save(&self.config_path);
        }

        let active_ids: Vec<String> = self
            .config
            .active_disks()
            .into_iter()
            .filter(|d| !self.metadata.disk_offline_since.contains_key(&d.id))
            .map(|d| d.id.clone())
            .collect();
        if active_ids.is_empty() {
            return Err(ZilogError::NoActiveDisks);
        }

        let target_count = self.config.replication_factor.min(active_ids.len());
        let mut files_checked = 0usize;
        let mut replicas_created = 0usize;
        let mut bytes_synced = 0u64;
        let mut under_replicated_remaining = 0usize;
        let mut unrecoverable_files = Vec::new();

        let vpaths: Vec<String> = self.metadata.files.keys().cloned().collect();
        for vpath in vpaths {
            files_checked += 1;
            let mut entry = self.metadata.files.get(&vpath).unwrap().clone();

            if entry.chunks.is_empty() {
                let (created, synced, under, unrec) = self.sync_replica_map(
                    &vpath,
                    &mut entry.replica_blocks,
                    entry.size,
                    &entry.sha256,
                    &active_ids,
                    target_count,
                    &mut log_events,
                )?;
                replicas_created += created;
                bytes_synced += synced;
                if under {
                    under_replicated_remaining += 1;
                }
                if unrec {
                    unrecoverable_files.push(vpath.clone());
                }
            } else {
                let mut any_under = false;
                let mut any_unrec = false;
                for chunk in &mut entry.chunks {
                    let (created, synced, under, unrec) = self.sync_replica_map(
                        &vpath,
                        &mut chunk.replica_blocks,
                        chunk.size,
                        &chunk.sha256,
                        &active_ids,
                        target_count,
                        &mut log_events,
                    )?;
                    replicas_created += created;
                    bytes_synced += synced;
                    if under {
                        any_under = true;
                    }
                    if unrec {
                        any_unrec = true;
                    }
                }
                if any_under {
                    under_replicated_remaining += 1;
                }
                if any_unrec {
                    unrecoverable_files.push(vpath.clone());
                }
            }

            if let Some(mut_entry) = self.metadata.files.get_mut(&vpath) {
                *mut_entry = entry;
            }
        }

        self.reclaim_orphan_blocks();
        self.compact_all_active_disks();
        self.save_and_sync_peers()?;

        log_events.push(format!(
            "SUMMARY files_checked={files_checked} replicas_created={replicas_created} bytes_synced={bytes_synced} under_replicated={under_replicated_remaining} unrecoverable={}",
            unrecoverable_files.len()
        ));
        let _ = append_sync_log(&self.config_path, "SYNC", &log_events);

        Ok(SyncReport {
            files_checked,
            replicas_created,
            bytes_synced,
            under_replicated_remaining,
            unrecoverable_files,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn sync_replica_map(
        &mut self,
        vpath: &str,
        replica_map: &mut BTreeMap<String, Vec<u64>>,
        size: u64,
        sha256: &str,
        active_ids: &[String],
        target_count: usize,
        log_events: &mut Vec<String>,
    ) -> Result<(usize, u64, bool, bool)> {
        let block_size = self.config.block_size;
        let mut healthy_blocks: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        let mut replicas_created = 0usize;
        let mut bytes_synced = 0u64;

        for (rep_id, block_ids) in replica_map.iter() {
            let is_healthy = if let Some(disk) = self.config.disk_by_id(rep_id)
                && disk.state == DiskState::Active
            {
                if let Some(ep) = disk.endpoint() {
                    crate::worker::remote_read_blocks(ep, block_ids, size, block_size)
                        .map(|b| compute_sha256(&b) == sha256)
                        .unwrap_or(false)
                } else {
                    verify_blocks_on_disk(&disk.path, block_ids, size, block_size, sha256)
                }
            } else {
                false
            };
            if is_healthy {
                healthy_blocks.insert(rep_id.clone(), block_ids.clone());
            } else {
                self.metadata
                    .allocators
                    .entry(rep_id.clone())
                    .or_default()
                    .free(block_ids);
            }
        }

        if healthy_blocks.is_empty() {
            *replica_map = healthy_blocks;
            log_events.push(format!("UNRECOVERABLE {vpath} (0 healthy replicas)"));
            return Ok((0, 0, true, true));
        }

        let mut unrecoverable = false;
        if healthy_blocks.len() < target_count {
            match self.read_verified_from_map(vpath, &healthy_blocks, size, sha256, None) {
                Ok(data) => {
                    let needed = target_count - healthy_blocks.len();
                    let already_on: Vec<String> = healthy_blocks.keys().cloned().collect();
                    let candidates =
                        self.select_target_disks_from(active_ids, &already_on, needed);

                    for cand_id in candidates {
                        let cand_disk = self.config.disk_by_id(&cand_id).unwrap().clone();
                        let block_ids = self.allocate_and_write_blocks(
                            &cand_id, &cand_disk, &data, block_size,
                        )?;
                        healthy_blocks.insert(cand_id.clone(), block_ids);
                        replicas_created += 1;
                        bytes_synced += size;
                        log_events.push(format!("REPAIRED {vpath} -> {cand_id} ({size}B)"));
                    }
                }
                Err(_) => {
                    unrecoverable = true;
                    log_events.push(format!("UNRECOVERABLE {vpath} (read failed)"));
                }
            }
        }

        let under = healthy_blocks.len() < self.config.replication_factor;
        *replica_map = healthy_blocks;
        Ok((replicas_created, bytes_synced, under, unrecoverable))
    }

    /// Rebalances file replicas evenly across all active disks and compacts `zilog.blk` holes.
    pub fn rebalance(&mut self) -> Result<RebalanceReport> {
        self.sync()?;

        let active_ids: Vec<String> = self
            .config
            .active_disks()
            .into_iter()
            .map(|d| d.id.clone())
            .collect();
        if active_ids.len() < 2 {
            let compacted = self.compact_all_active_disk_holes()?;
            self.save_and_sync_peers()?;
            return Ok(RebalanceReport {
                replicas_moved: 0,
                bytes_moved: 0,
                blocks_compacted: compacted,
            });
        }

        let block_size = self.config.block_size;
        let mut load: HashMap<String, usize> =
            active_ids.iter().map(|id| (id.clone(), 0usize)).collect();
        for entry in self.metadata.files.values() {
            if entry.chunks.is_empty() {
                for (rep, blocks) in &entry.replica_blocks {
                    if let Some(cnt) = load.get_mut(rep) {
                        *cnt += blocks.len();
                    }
                }
            } else {
                for c in &entry.chunks {
                    for (rep, blocks) in &c.replica_blocks {
                        if let Some(cnt) = load.get_mut(rep) {
                            *cnt += blocks.len();
                        }
                    }
                }
            }
        }

        let multi_host = {
            let hosts: HashSet<String> = active_ids
                .iter()
                .filter_map(|id| self.config.disk_by_id(id).map(|d| d.host_key()))
                .collect();
            hosts.len() > 1
        };

        let mut replicas_moved = 0usize;
        let mut bytes_moved = 0u64;

        loop {
            let (max_id, max_load) = load
                .iter()
                .max_by(|a, b| a.1.cmp(b.1).then_with(|| a.0.cmp(b.0)))
                .map(|(k, v)| (k.clone(), *v))
                .unwrap();
            let (min_id, min_load) = load
                .iter()
                .min_by(|a, b| a.1.cmp(b.1).then_with(|| a.0.cmp(b.0)))
                .map(|(k, v)| (k.clone(), *v))
                .unwrap();

            if max_id == min_id || max_load <= min_load + 1 {
                break;
            }

            let cur_gap = max_load - min_load;
            let min_host = self
                .config
                .disk_by_id(&min_id)
                .map(|d| d.host_key())
                .unwrap_or_default();
            // Pick a file on max_id that is NOT on min_id (and preferably not already on min_host)
            // whose move strictly shrinks the gap.
            let candidate = self
                .metadata
                .files
                .values()
                .flat_map(|entry| {
                    let mut items: Vec<(String, Option<usize>, u64, String, &BTreeMap<String, Vec<u64>>)> =
                        Vec::new();
                    if entry.chunks.is_empty() {
                        items.push((
                            entry.virtual_path.clone(),
                            None,
                            entry.size,
                            entry.sha256.clone(),
                            &entry.replica_blocks,
                        ));
                    } else {
                        for (idx, c) in entry.chunks.iter().enumerate() {
                            items.push((
                                entry.virtual_path.clone(),
                                Some(idx),
                                c.size,
                                c.sha256.clone(),
                                &c.replica_blocks,
                            ));
                        }
                    }
                    items
                })
                .filter_map(|(vpath, chunk_idx, sz, sha, rep_map)| {
                    let blocks = rep_map.get(&max_id)?;
                    if rep_map.contains_key(&min_id) || blocks.is_empty() {
                        return None;
                    }
                    if multi_host {
                        let already_on_min_host = rep_map.keys().any(|rep_id| {
                            rep_id != &max_id
                                && self
                                    .config
                                    .disk_by_id(rep_id)
                                    .is_some_and(|d| d.host_key() == min_host)
                        });
                        if already_on_min_host {
                            return None;
                        }
                    }
                    let b = blocks.len();
                    let new_max = max_load - b;
                    let new_min = min_load + b;
                    let new_gap = new_max.abs_diff(new_min);
                    if new_gap < cur_gap {
                        Some((new_gap, vpath, chunk_idx, sz, sha, b))
                    } else {
                        None
                    }
                })
                .min_by_key(|(gap, _, _, _, _, _)| *gap);

            let Some((_, vpath, chunk_idx, sz, sha, b)) = candidate else {
                break;
            };

            let entry = self.metadata.files.get(&vpath).unwrap().clone();
            let rep_map = match chunk_idx {
                None => &entry.replica_blocks,
                Some(idx) => &entry.chunks[idx].replica_blocks,
            };
            let data = self.read_verified_from_map(&vpath, rep_map, sz, &sha, None)?;
            let min_disk = self.config.disk_by_id(&min_id).unwrap().clone();
            let new_blocks =
                self.allocate_and_write_blocks(&min_id, &min_disk, &data, block_size)?;

            if let Some(mut_entry) = self.metadata.files.get_mut(&vpath) {
                let target_map = match chunk_idx {
                    None => &mut mut_entry.replica_blocks,
                    Some(idx) => &mut mut_entry.chunks[idx].replica_blocks,
                };
                if let Some(old_blocks) = target_map.remove(&max_id) {
                    self.metadata
                        .allocators
                        .entry(max_id.clone())
                        .or_default()
                        .free(&old_blocks);
                }
                target_map.insert(min_id.clone(), new_blocks);
            }

            *load.get_mut(&max_id).unwrap() -= b;
            *load.get_mut(&min_id).unwrap() += b;
            replicas_moved += 1;
            bytes_moved += sz;
        }

        let blocks_compacted = self.compact_all_active_disk_holes()?;
        self.save_and_sync_peers()?;

        let _ = append_sync_log(
            &self.config_path,
            "REBALANCE",
            &[format!(
                "SUMMARY replicas_moved={replicas_moved} bytes_moved={bytes_moved} blocks_compacted={blocks_compacted}"
            )],
        );

        Ok(RebalanceReport {
            replicas_moved,
            bytes_moved,
            blocks_compacted,
        })
    }

    fn allocate_and_write_blocks(
        &mut self,
        disk_id: &str,
        disk: &DiskConfig,
        data: &[u8],
        block_size: usize,
    ) -> Result<Vec<u64>> {
        let num_blocks = if data.is_empty() {
            0
        } else {
            data.len().div_ceil(block_size)
        };
        let block_ids = self
            .metadata
            .allocators
            .entry(disk_id.to_string())
            .or_default()
            .allocate(num_blocks);

        if let Some(ep) = disk.endpoint() {
            crate::worker::remote_write_blocks(ep, &block_ids, data, block_size)?;
        } else {
            write_blocks_to_disk(&disk.path, &block_ids, data, block_size)?;
        }
        Ok(block_ids)
    }

    fn free_entry_blocks(&mut self, entry: &FileEntry) {
        for (disk_id, blocks) in &entry.replica_blocks {
            self.metadata
                .allocators
                .entry(disk_id.clone())
                .or_default()
                .free(blocks);
        }
        for chunk in &entry.chunks {
            for (disk_id, blocks) in &chunk.replica_blocks {
                self.metadata
                    .allocators
                    .entry(disk_id.clone())
                    .or_default()
                    .free(blocks);
            }
        }
    }

    fn read_verified_from_replicas(
        &self,
        entry: &FileEntry,
        skip_disk_id: Option<&str>,
    ) -> Result<Vec<u8>> {
        if entry.chunks.is_empty() {
            return self.read_verified_from_map(
                &entry.virtual_path,
                &entry.replica_blocks,
                entry.size,
                &entry.sha256,
                skip_disk_id,
            );
        }
        let mut out = Vec::with_capacity(entry.size as usize);
        for chunk in &entry.chunks {
            let part = self.read_verified_from_map(
                &entry.virtual_path,
                &chunk.replica_blocks,
                chunk.size,
                &chunk.sha256,
                skip_disk_id,
            )?;
            out.extend_from_slice(&part);
        }
        Ok(out)
    }

    fn read_verified_from_map(
        &self,
        vpath: &str,
        replica_blocks: &BTreeMap<String, Vec<u64>>,
        expected_size: u64,
        expected_sha256: &str,
        skip_disk_id: Option<&str>,
    ) -> Result<Vec<u8>> {
        let mut last_err = None;
        let block_size = self.config.block_size;

        for (disk_id, block_ids) in replica_blocks {
            if skip_disk_id == Some(disk_id.as_str()) {
                continue;
            }
            let Some(disk) = self.config.disk_by_id(disk_id) else {
                continue;
            };
            if disk.state != DiskState::Active {
                continue;
            }

            let read_res = if let Some(ep) = disk.endpoint() {
                crate::worker::remote_read_blocks(ep, block_ids, expected_size, block_size)
            } else {
                read_blocks_from_disk(&disk.path, block_ids, expected_size, block_size)
                    .map_err(ZilogError::Io)
            };

            match read_res {
                Ok(bytes) => {
                    let actual = compute_sha256(&bytes);
                    if actual == expected_sha256 {
                        return Ok(bytes);
                    }
                    last_err = Some(ZilogError::ChecksumMismatch {
                        path: vpath.to_string(),
                        disk_id: disk_id.clone(),
                        expected: expected_sha256.to_string(),
                        actual,
                    });
                }
                Err(e) => {
                    last_err = Some(e);
                }
            }
        }

        Err(last_err.unwrap_or_else(|| ZilogError::NoHealthyReplica(vpath.to_string())))
    }

    fn select_target_disks(&self, exclude: &[String], count: usize) -> Vec<String> {
        let active_ids: Vec<String> = self
            .config
            .active_disks()
            .into_iter()
            .map(|d| d.id.clone())
            .collect();
        self.select_target_disks_from(&active_ids, exclude, count)
    }

    fn select_target_disks_from(
        &self,
        pool: &[String],
        exclude: &[String],
        count: usize,
    ) -> Vec<String> {
        let empty = HashMap::new();
        self.select_target_disks_with_load(pool, exclude, count, &empty)
    }

    fn select_target_disks_with_load(
        &self,
        pool: &[String],
        exclude: &[String],
        count: usize,
        extra_load: &HashMap<String, usize>,
    ) -> Vec<String> {
        let mut exclude_set: HashSet<String> = exclude.iter().cloned().collect();
        let mut used_hosts: HashSet<String> = exclude
            .iter()
            .filter_map(|id| self.config.disk_by_id(id).map(|d| d.host_key()))
            .collect();

        let mut load: HashMap<&str, usize> = pool
            .iter()
            .map(|id| (id.as_str(), extra_load.get(id).copied().unwrap_or(0)))
            .collect();
        for entry in self.metadata.files.values() {
            for (rep, blocks) in &entry.replica_blocks {
                if let Some(cnt) = load.get_mut(rep.as_str()) {
                    *cnt += blocks.len().max(1);
                }
            }
            for c in &entry.chunks {
                for (rep, blocks) in &c.replica_blocks {
                    if let Some(cnt) = load.get_mut(rep.as_str()) {
                        *cnt += blocks.len().max(1);
                    }
                }
            }
        }

        let mut chosen = Vec::with_capacity(count);
        for _ in 0..count {
            let mut candidates: Vec<&String> = pool
                .iter()
                .filter(|id| !exclude_set.contains(id.as_str()))
                .collect();
            if candidates.is_empty() {
                break;
            }

            candidates.sort_by(|a, b| {
                let ha = self
                    .config
                    .disk_by_id(a)
                    .map(|d| used_hosts.contains(&d.host_key()))
                    .unwrap_or(false);
                let hb = self
                    .config
                    .disk_by_id(b)
                    .map(|d| used_hosts.contains(&d.host_key()))
                    .unwrap_or(false);
                let la = load.get(a.as_str()).copied().unwrap_or(0);
                let lb = load.get(b.as_str()).copied().unwrap_or(0);
                // Prefer a distinct host first (false < true), then lowest block load, then ID.
                ha.cmp(&hb).then_with(|| la.cmp(&lb)).then_with(|| a.cmp(b))
            });

            let picked = candidates[0].clone();
            if let Some(d) = self.config.disk_by_id(&picked) {
                used_hosts.insert(d.host_key());
            }
            exclude_set.insert(picked.clone());
            chosen.push(picked);
        }

        chosen
    }

    fn compact_all_active_disks(&mut self) {
        let block_size = self.config.block_size as u64;
        let active: Vec<DiskConfig> = self.config.active_disks().into_iter().cloned().collect();

        for disk in active {
            let new_blocks = self
                .metadata
                .allocators
                .get_mut(&disk.id)
                .map(|alloc| alloc.compact_tail())
                .unwrap_or(0);
            let target_len = new_blocks * block_size;
            if let Some(ep) = disk.endpoint() {
                let _ = crate::worker::remote_truncate(ep, target_len);
            } else {
                let blk_path = disk.path.join(BLOCK_FILE);
                if let Ok(f) = OpenOptions::new().write(true).open(&blk_path)
                    && let Ok(meta) = f.metadata()
                    && meta.len() > target_len
                {
                    let _ = f.set_len(target_len);
                }
            }
        }
    }

    /// Eliminates internal free-block holes by relocating tail blocks into lower free slots,
    /// then truncates `zilog.blk` on every active disk.
    fn compact_all_active_disk_holes(&mut self) -> Result<usize> {
        let block_size = self.config.block_size;
        let active: Vec<DiskConfig> = self.config.active_disks().into_iter().cloned().collect();

        let mut moved_blocks = 0usize;

        for disk in active {
            let disk_id = disk.id.clone();
            let disk_path = disk.path.clone();
            // First trim any already-trailing free blocks.
            let Some(alloc) = self.metadata.allocators.get_mut(&disk_id) else {
                if let Some(ep) = disk.endpoint() {
                    let _ = crate::worker::remote_truncate(ep, 0);
                } else {
                    let blk_path = disk_path.join(BLOCK_FILE);
                    if let Ok(f) = OpenOptions::new().write(true).open(&blk_path)
                        && let Ok(meta) = f.metadata()
                        && meta.len() > 0
                    {
                        f.set_len(0)?;
                    }
                }
                continue;
            };
            alloc.compact_tail();
            if alloc.free_blocks.is_empty() {
                let target_len = alloc.next_block * block_size as u64;
                if let Some(ep) = disk.endpoint() {
                    let _ = crate::worker::remote_truncate(ep, target_len);
                } else {
                    let blk_path = disk_path.join(BLOCK_FILE);
                    if let Ok(f) = OpenOptions::new().write(true).open(&blk_path)
                        && let Ok(meta) = f.metadata()
                        && meta.len() > target_len
                    {
                        f.set_len(target_len)?;
                    }
                }
                continue;
            }

            // Build reverse index: block_id -> (vpath, Option<chunk_idx>, idx_in_file)
            let mut owner_map: HashMap<u64, (String, Option<usize>, usize)> = HashMap::new();
            for (vpath, entry) in &self.metadata.files {
                if let Some(blocks) = entry.replica_blocks.get(&disk_id) {
                    for (idx, &blk_id) in blocks.iter().enumerate() {
                        owner_map.insert(blk_id, (vpath.clone(), None, idx));
                    }
                }
                for (c_idx, chunk) in entry.chunks.iter().enumerate() {
                    if let Some(blocks) = chunk.replica_blocks.get(&disk_id) {
                        for (idx, &blk_id) in blocks.iter().enumerate() {
                            owner_map.insert(blk_id, (vpath.clone(), Some(c_idx), idx));
                        }
                    }
                }
            }

            let mut moves: Vec<(u64, u64)> = Vec::new();
            loop {
                let alloc = self.metadata.allocators.get_mut(&disk_id).unwrap();
                alloc.compact_tail();
                if alloc.free_blocks.is_empty() || alloc.next_block == 0 {
                    break;
                }
                alloc.free_blocks.sort_unstable();
                let dst_blk = alloc.free_blocks[0];
                let src_blk = alloc.next_block - 1;
                if dst_blk >= src_blk {
                    break;
                }

                moves.push((src_blk, dst_blk));

                if let Some((vpath, c_idx, idx)) = owner_map.remove(&src_blk)
                    && let Some(entry) = self.metadata.files.get_mut(&vpath)
                {
                    let target_blocks = match c_idx {
                        None => entry.replica_blocks.get_mut(&disk_id),
                        Some(ci) => entry.chunks[ci].replica_blocks.get_mut(&disk_id),
                    };
                    if let Some(blocks) = target_blocks {
                        blocks[idx] = dst_blk;
                        owner_map.insert(dst_blk, (vpath, c_idx, idx));
                    }
                }

                alloc.free_blocks.remove(0);
                alloc.free_blocks.push(src_blk);
                alloc.compact_tail();
            }

            let final_len =
                self.metadata.allocators.get(&disk_id).unwrap().next_block * block_size as u64;

            if let Some(ep) = disk.endpoint() {
                crate::worker::remote_relocate_blocks(ep, block_size, &moves, final_len)?;
            } else {
                let blk_path = disk_path.join(BLOCK_FILE);
                if blk_path.exists() {
                    let mut file = OpenOptions::new().read(true).write(true).open(&blk_path)?;
                    if !moves.is_empty() {
                        let mut buf = vec![0u8; block_size];
                        for (src_blk, dst_blk) in &moves {
                            file.seek(SeekFrom::Start(*src_blk * block_size as u64))?;
                            file.read_exact(&mut buf)?;
                            file.seek(SeekFrom::Start(*dst_blk * block_size as u64))?;
                            file.write_all(&buf)?;
                        }
                        file.sync_data()?;
                    }
                    if let Ok(meta) = file.metadata()
                        && meta.len() > final_len
                    {
                        file.set_len(final_len)?;
                    }
                }
            }

            moved_blocks += moves.len();
        }

        Ok(moved_blocks)
    }

    fn save_and_sync_peers(&mut self) -> Result<()> {
        let db_bytes = self.metadata.save_for_master(&self.config_path)?;
        if self.config.peers.is_empty() {
            return Ok(());
        }
        let cfg_toml = fs::read_to_string(&self.config_path).unwrap_or_default();
        let token = self.config.cluster_token.clone();
        for peer in &self.config.peers {
            let _ = push_snapshot_to_peer(peer, &token, &cfg_toml, &db_bytes);
        }
        Ok(())
    }

    /// Registers an active-active peer Master URL in `zilog-fs.toml`.
    pub fn add_peer(&mut self, peer_url: &str) -> Result<()> {
        let norm = peer_url.trim_end_matches('/').to_string();
        if !self.config.peers.contains(&norm) {
            self.config.peers.push(norm);
            self.config.save(&self.config_path)?;
        }
        Ok(())
    }

    /// Removes a peer Master URL from `zilog-fs.toml`.
    pub fn remove_peer(&mut self, peer_url: &str) -> Result<()> {
        let norm = peer_url.trim_end_matches('/');
        self.config.peers.retain(|p| p.trim_end_matches('/') != norm);
        self.config.save(&self.config_path)?;
        Ok(())
    }

    /// Exports current config TOML and SQLite metadata bytes for peer replication.
    pub fn export_snapshot(&self) -> Result<(String, Vec<u8>)> {
        let cfg_toml = fs::read_to_string(&self.config_path)?;
        let db_bytes = self.metadata.encode_sqlite_bytes()?;
        Ok((cfg_toml, db_bytes))
    }

    /// Applies an incoming snapshot from an active-active peer Master if its metadata version is newer.
    pub fn apply_peer_snapshot(&mut self, peer_cfg_toml: &str, db_bytes: &[u8]) -> Result<bool> {
        let incoming_meta = ClusterMetadata::decode_bytes(db_bytes)?;
        if incoming_meta.version <= self.metadata.version {
            return Ok(false);
        }

        if let Ok(incoming_cfg) = toml::from_str::<ZilogConfig>(peer_cfg_toml) {
            // Preserve local peers list while syncing disks/replication settings.
            let mut merged = incoming_cfg;
            merged.peers = self.config.peers.clone();
            if merged.validate().is_ok() {
                self.config = merged;
                let _ = self.config.save(&self.config_path);
            }
        }

        self.metadata = incoming_meta;
        let master_path = ClusterMetadata::master_meta_path(&self.config_path);
        let tmp_path = master_path.with_extension("meta.tmp");
        fs::write(&tmp_path, db_bytes)?;
        fs::rename(&tmp_path, &master_path)?;
        Ok(true)
    }

    /// Pulls newer metadata from any configured peer Master (used for catch-up / split-brain healing).
    pub fn pull_from_peers(&mut self) -> Result<bool> {
        let mut updated = false;
        let token = self.config.cluster_token.clone();
        let peers = self.config.peers.clone();
        for peer in peers {
            if let Ok((cfg_toml, db_bytes)) = pull_snapshot_from_peer(&peer, &token)
                && self.apply_peer_snapshot(&cfg_toml, &db_bytes)?
            {
                updated = true;
            }
        }
        Ok(updated)
    }

    /// Reclaims any orphaned block IDs (e.g. from a crash mid-write) not referenced by any file.
    fn reclaim_orphan_blocks(&mut self) {
        let mut used_per_disk: HashMap<String, HashSet<u64>> = HashMap::new();
        for entry in self.metadata.files.values() {
            for (disk_id, blocks) in &entry.replica_blocks {
                used_per_disk
                    .entry(disk_id.clone())
                    .or_default()
                    .extend(blocks.iter().copied());
            }
            for chunk in &entry.chunks {
                for (disk_id, blocks) in &chunk.replica_blocks {
                    used_per_disk
                        .entry(disk_id.clone())
                        .or_default()
                        .extend(blocks.iter().copied());
                }
            }
        }
        for (disk_id, alloc) in &mut self.metadata.allocators {
            let used = used_per_disk.get(disk_id);
            let free_set: HashSet<u64> = alloc.free_blocks.iter().copied().collect();
            for blk in 0..alloc.next_block {
                let is_used = used.is_some_and(|u| u.contains(&blk));
                if !is_used && !free_set.contains(&blk) {
                    alloc.free_blocks.push(blk);
                }
            }
        }
    }
}

fn acquire_cluster_lock(config_path: &Path, readonly: bool) -> Result<File> {
    if !readonly
        && let Some(parent) = config_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let lock_path = config_path.with_extension("toml.lock");
    let lock_file = if readonly && lock_path.exists() {
        let f = OpenOptions::new().read(true).open(&lock_path)?;
        f.lock_shared()?;
        f
    } else if readonly {
        let f = OpenOptions::new().read(true).open(config_path)?;
        f.lock_shared()?;
        f
    } else {
        let f = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&lock_path)?;
        f.lock()?;
        f
    };
    Ok(lock_file)
}

/// Returns the sync log file path associated with a cluster config.
pub fn sync_log_path(config_path: &Path) -> PathBuf {
    config_path.with_extension("sync.log")
}

/// Reads the last `limit` lines from the cluster's sync log.
pub fn read_sync_log(config_path: &Path, limit: usize) -> Result<Vec<String>> {
    let path = sync_log_path(config_path);
    if !path.exists() {
        return Ok(Vec::new());
    }
    let file = File::open(&path)?;
    let reader = BufReader::new(file);
    let mut lines: Vec<String> = reader.lines().map_while(|l| l.ok()).collect();
    if lines.len() > limit {
        lines.drain(..lines.len() - limit);
    }
    Ok(lines)
}

fn append_sync_log(config_path: &Path, op: &str, events: &[String]) -> Result<()> {
    let path = sync_log_path(config_path);
    let mut f = OpenOptions::new().create(true).append(true).open(&path)?;
    let ts = format_utc_now();
    for ev in events {
        writeln!(f, "[{ts}] {op} {ev}")?;
    }
    Ok(())
}

fn format_utc_now() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    // Civil date/time from Unix seconds (Howard Hinnant's algorithm)
    let days = (secs / 86400) as i64;
    let rem = secs % 86400;
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;

    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02} {hour:02}:{min:02}:{sec:02} UTC")
}

fn ensure_disk_for_config(disk: &DiskConfig) -> Result<()> {
    if let Some(ep) = disk.endpoint() {
        crate::worker::remote_health(ep).map_err(ZilogError::RemoteError)?;
        Ok(())
    } else {
        ensure_disk_layout(&disk.path)
    }
}

fn ensure_disk_layout(disk_path: &Path) -> Result<()> {
    fs::create_dir_all(disk_path)?;
    let blk_path = disk_path.join(BLOCK_FILE);
    if !blk_path.exists() {
        OpenOptions::new()
            .create(true)
            .write(true)
            .open(&blk_path)?;
    }
    Ok(())
}

fn write_blocks_to_disk(
    disk_path: &Path,
    block_ids: &[u64],
    data: &[u8],
    block_size: usize,
) -> Result<()> {
    ensure_disk_layout(disk_path)?;
    let blk_path = disk_path.join(BLOCK_FILE);
    let mut file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(&blk_path)?;

    let mut buf = vec![0u8; block_size];
    for (idx, &block_id) in block_ids.iter().enumerate() {
        let start = idx * block_size;
        let end = (start + block_size).min(data.len());
        let slice = &data[start..end];

        buf.fill(0);
        buf[..slice.len()].copy_from_slice(slice);

        let offset = block_id * block_size as u64;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(&buf)?;
    }
    file.sync_data()?;
    Ok(())
}

fn read_blocks_from_disk(
    disk_path: &Path,
    block_ids: &[u64],
    total_size: u64,
    block_size: usize,
) -> std::io::Result<Vec<u8>> {
    let blk_path = disk_path.join(BLOCK_FILE);
    let mut file = OpenOptions::new().read(true).open(&blk_path)?;
    let mut out = Vec::with_capacity(total_size as usize);
    let mut buf = vec![0u8; block_size];

    for &block_id in block_ids {
        let offset = block_id * block_size as u64;
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut buf)?;
        out.extend_from_slice(&buf);
    }

    out.truncate(total_size as usize);
    Ok(out)
}

fn verify_blocks_streaming(
    disk_path: &Path,
    block_ids: &[u64],
    total_size: u64,
    block_size: usize,
    expected_sha256: &str,
) -> std::io::Result<bool> {
    let blk_path = disk_path.join(BLOCK_FILE);
    let mut file = OpenOptions::new().read(true).open(&blk_path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; block_size];
    let mut remaining = total_size;

    for &block_id in block_ids {
        let offset = block_id * block_size as u64;
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut buf)?;
        let take = remaining.min(block_size as u64) as usize;
        hasher.update(&buf[..take]);
        remaining -= take as u64;
    }

    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{:02x}", byte);
    }
    Ok(hex == expected_sha256)
}

fn stream_blocks_to_writer(
    disk_path: &Path,
    block_ids: &[u64],
    total_size: u64,
    block_size: usize,
    writer: &mut dyn Write,
) -> std::io::Result<()> {
    let blk_path = disk_path.join(BLOCK_FILE);
    let mut file = OpenOptions::new().read(true).open(&blk_path)?;
    let mut buf = vec![0u8; block_size];
    let mut remaining = total_size;

    for &block_id in block_ids {
        let offset = block_id * block_size as u64;
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut buf)?;
        let take = remaining.min(block_size as u64) as usize;
        writer.write_all(&buf[..take])?;
        remaining -= take as u64;
    }
    writer.flush()?;
    Ok(())
}

fn verify_blocks_on_disk(
    disk_path: &Path,
    block_ids: &[u64],
    total_size: u64,
    block_size: usize,
    expected_sha256: &str,
) -> bool {
    verify_blocks_streaming(disk_path, block_ids, total_size, block_size, expected_sha256)
        .unwrap_or(false)
}

pub fn encode_snapshot_frame(cfg_toml: &str, db_bytes: &[u8]) -> Vec<u8> {
    let cfg_bytes = cfg_toml.as_bytes();
    let mut frame = Vec::with_capacity(4 + cfg_bytes.len() + db_bytes.len());
    frame.extend_from_slice(&(cfg_bytes.len() as u32).to_le_bytes());
    frame.extend_from_slice(cfg_bytes);
    frame.extend_from_slice(db_bytes);
    frame
}

pub fn decode_snapshot_frame(frame: &[u8]) -> Result<(String, Vec<u8>)> {
    if frame.len() < 4 {
        return Err(ZilogError::RemoteError("Snapshot frame too short".into()));
    }
    let cfg_len = u32::from_le_bytes([frame[0], frame[1], frame[2], frame[3]]) as usize;
    if frame.len() < 4 + cfg_len {
        return Err(ZilogError::RemoteError("Truncated snapshot frame".into()));
    }
    let cfg_toml = String::from_utf8_lossy(&frame[4..4 + cfg_len]).to_string();
    let db_bytes = frame[4 + cfg_len..].to_vec();
    Ok((cfg_toml, db_bytes))
}

pub fn push_snapshot_to_peer(
    peer_url: &str,
    token: &str,
    cfg_toml: &str,
    db_bytes: &[u8],
) -> Result<()> {
    let url = format!("{}/cluster/meta", peer_url.trim_end_matches('/'));
    let frame = encode_snapshot_frame(cfg_toml, db_bytes);
    let mut req = ureq::post(&url).timeout(std::time::Duration::from_secs(5));
    if !token.is_empty() {
        req = req.set("X-Zilog-Token", token);
    }
    req.send_bytes(&frame)
        .map_err(|e| ZilogError::RemoteError(format!("{url}: {e}")))?;
    Ok(())
}

pub fn pull_snapshot_from_peer(peer_url: &str, token: &str) -> Result<(String, Vec<u8>)> {
    let url = format!("{}/cluster/meta", peer_url.trim_end_matches('/'));
    let mut req = ureq::get(&url).timeout(std::time::Duration::from_secs(10));
    if !token.is_empty() {
        req = req.set("X-Zilog-Token", token);
    }
    let resp = req
        .call()
        .map_err(|e| ZilogError::RemoteError(format!("{url}: {e}")))?;
    let mut bytes = Vec::new();
    resp.into_reader().read_to_end(&mut bytes)?;
    decode_snapshot_frame(&bytes)
}

fn check_posix_perm(
    uid: u32,
    gid: u32,
    mode: u32,
    write: bool,
    vpath: &str,
) -> Result<()> {
    #[cfg(unix)]
    {
        let euid = unsafe { libc::geteuid() };
        if euid == 0 {
            return Ok(());
        }
        let egid = unsafe { libc::getegid() };
        let needed = if write { 0o2 } else { 0o4 };
        let shift = if euid == uid {
            6
        } else if egid == gid {
            3
        } else {
            0
        };
        if ((mode >> shift) & needed) != needed {
            return Err(ZilogError::PermissionDenied(vpath.to_string()));
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (uid, gid, mode, write, vpath);
    }
    Ok(())
}

fn load_unix_id_map(path: &str) -> HashMap<u32, String> {
    let mut map = HashMap::new();
    let Ok(raw) = fs::read_to_string(path) else {
        return map;
    };
    for line in raw.lines() {
        let mut cols = line.split(':');
        if let (Some(name), Some(_), Some(id_str)) = (cols.next(), cols.next(), cols.next())
            && let Ok(id) = id_str.parse::<u32>()
        {
            map.insert(id, name.to_string());
        }
    }
    map
}

pub fn format_ls_output(zfs: &ZilogFs, path: &str, long: bool, show_desc: bool) -> String {
    format_ls_output_opts(zfs, path, long, show_desc, false)
}

pub fn format_ls_output_opts(
    zfs: &ZilogFs,
    path: &str,
    long: bool,
    show_desc: bool,
    human: bool,
) -> String {
    let prefix = path.trim_matches('/');
    let mut dirs = std::collections::BTreeSet::new();
    let mut files = Vec::new();

    for d in zfs.list_dirs() {
        if d.virtual_path.is_empty() {
            continue;
        }
        let rel = if prefix.is_empty() {
            d.virtual_path.as_str()
        } else if let Some(rest) = d.virtual_path.strip_prefix(&format!("{prefix}/")) {
            rest
        } else {
            continue;
        };
        let first = rel.split('/').next().unwrap_or("");
        if !first.is_empty() {
            dirs.insert(first.to_string());
        }
    }

    for entry in zfs.list() {
        let rel = if prefix.is_empty() {
            entry.virtual_path.as_str()
        } else if entry.virtual_path == prefix {
            files.push((entry.virtual_path.as_str(), entry));
            continue;
        } else if let Some(rest) = entry.virtual_path.strip_prefix(&format!("{prefix}/")) {
            rest
        } else {
            continue;
        };

        if let Some((dir, _)) = rel.split_once('/') {
            dirs.insert(dir.to_string());
        } else {
            files.push((rel, entry));
        }
    }

    let mut out = String::new();
    use std::fmt::Write as _;

    if !long {
        for dir in dirs {
            let _ = writeln!(&mut out, "{dir}/");
        }
        for (name, _) in files {
            let _ = writeln!(&mut out, "{name}");
        }
        return out;
    }

    let users = load_unix_id_map("/etc/passwd");
    let groups = load_unix_id_map("/etc/group");

    struct Row {
        mode: String,
        owner: String,
        size: String,
        ver: String,
        replicas: String,
        sha: String,
        name: String,
    }

    let mut rows = Vec::with_capacity(dirs.len() + files.len());
    for dir in dirs {
        let full_dir = if prefix.is_empty() {
            dir.clone()
        } else {
            format!("{prefix}/{dir}")
        };
        let d_entry = zfs.get_dir_entry(&full_dir);
        let u_name = users
            .get(&d_entry.uid)
            .cloned()
            .unwrap_or_else(|| d_entry.uid.to_string());
        let g_name = groups
            .get(&d_entry.gid)
            .cloned()
            .unwrap_or_else(|| d_entry.gid.to_string());
        rows.push(Row {
            mode: format!("{:04o}", d_entry.mode),
            owner: format!("{u_name}:{g_name}"),
            size: "<DIR>".to_string(),
            ver: "-".to_string(),
            replicas: "-".to_string(),
            sha: "-".to_string(),
            name: format!("{dir}/"),
        });
    }
    let desc_map: HashMap<String, String> = if show_desc {
        zfs.config()
            .disks
            .iter()
            .map(|d| {
                let label = d
                    .description
                    .clone()
                    .unwrap_or_else(|| d.path.display().to_string());
                (d.id.clone(), format!("{}({})", d.id, label))
            })
            .collect()
    } else {
        HashMap::new()
    };

    for (name, entry) in files {
        let u_name = users
            .get(&entry.uid)
            .cloned()
            .unwrap_or_else(|| entry.uid.to_string());
        let g_name = groups
            .get(&entry.gid)
            .cloned()
            .unwrap_or_else(|| entry.gid.to_string());
        let rep_str = if show_desc {
            let mapped: Vec<String> = entry
                .replicas()
                .into_iter()
                .map(|id| desc_map.get(&id).cloned().unwrap_or(id))
                .collect();
            format!("[{}]", mapped.join(","))
        } else {
            format!("[{}]", entry.replicas().join(","))
        };
        let size_str = if human {
            format_bytes(entry.size)
        } else {
            format!("{}B", entry.size)
        };
        rows.push(Row {
            mode: format!("{:04o}", entry.mode),
            owner: format!("{u_name}:{g_name}"),
            size: size_str,
            ver: format!("v{}", entry.version),
            replicas: rep_str,
            sha: entry.sha256[..12].to_string(),
            name: name.to_string(),
        });
    }

    let w_mode = rows.iter().map(|r| r.mode.len()).max().unwrap_or(4);
    let w_owner = rows.iter().map(|r| r.owner.len()).max().unwrap_or(1);
    let w_size = rows.iter().map(|r| r.size.len()).max().unwrap_or(1);
    let w_ver = rows.iter().map(|r| r.ver.len()).max().unwrap_or(2);
    let w_rep = rows.iter().map(|r| r.replicas.len()).max().unwrap_or(1);
    let w_sha = rows.iter().map(|r| r.sha.len()).max().unwrap_or(1);

    for r in rows {
        if show_desc {
            let _ = writeln!(
                &mut out,
                "{:<w_mode$}  {:<w_owner$}  {:>w_size$}  {:<w_ver$}  {:<w_rep$}  {:<w_sha$}  {}",
                r.mode, r.owner, r.size, r.ver, r.replicas, r.sha, r.name
            );
        } else {
            let _ = writeln!(
                &mut out,
                "{:<w_mode$}  {:<w_owner$}  {:>w_size$}  {}",
                r.mode, r.owner, r.size, r.name
            );
        }
    }
    out
}

pub fn format_stat_output(zfs: &ZilogFs, path: &str) -> Result<String> {
    use std::fmt::Write as _;
    let norm = path.trim_matches('/');
    let users = load_unix_id_map("/etc/passwd");
    let groups = load_unix_id_map("/etc/group");
    let desc_map: HashMap<String, String> = zfs
        .config()
        .disks
        .iter()
        .map(|d| {
            let label = d
                .description
                .clone()
                .unwrap_or_else(|| d.path.display().to_string());
            (d.id.clone(), format!("{}({})", d.id, label))
        })
        .collect();

    let mut out = String::new();
    if !norm.is_empty()
        && let Ok(entry) = zfs.get_entry(norm)
    {
        let u = users
            .get(&entry.uid)
            .cloned()
            .unwrap_or_else(|| entry.uid.to_string());
        let g = groups
            .get(&entry.gid)
            .cloned()
            .unwrap_or_else(|| entry.gid.to_string());
        let reps: Vec<String> = entry
            .replicas()
            .into_iter()
            .map(|id| desc_map.get(&id).cloned().unwrap_or(id))
            .collect();
        let _ = writeln!(&mut out, "Path:     /{}", entry.virtual_path);
        let _ = writeln!(&mut out, "Type:     file");
        let _ = writeln!(
            &mut out,
            "Size:     {} B ({})",
            entry.size,
            format_bytes(entry.size)
        );
        let _ = writeln!(&mut out, "Mode:     {:04o}", entry.mode);
        let _ = writeln!(
            &mut out,
            "Owner:    {u}:{g} ({}:{})",
            entry.uid, entry.gid
        );
        let _ = writeln!(&mut out, "Version:  v{}", entry.version);
        let _ = writeln!(&mut out, "SHA256:   {}", entry.sha256);
        let _ = writeln!(&mut out, "Replicas: [{}]", reps.join(", "));
        if !entry.chunks.is_empty() {
            let _ = writeln!(&mut out, "Chunks:   {}", entry.chunks.len());
            for c in &entry.chunks {
                let creps: Vec<String> = c
                    .replica_blocks
                    .keys()
                    .map(|id| desc_map.get(id).cloned().unwrap_or_else(|| id.clone()))
                    .collect();
                let _ = writeln!(
                    &mut out,
                    "  - chunk[{}]: {} B  sha256={}  replicas=[{}]",
                    c.index,
                    c.size,
                    &c.sha256[..12],
                    creps.join(", ")
                );
            }
        }
        return Ok(out);
    }

    let prefix = if norm.is_empty() {
        String::new()
    } else {
        format!("{norm}/")
    };
    let is_dir = norm.is_empty()
        || zfs.list_dirs().iter().any(|d| d.virtual_path == norm)
        || zfs.list().iter().any(|f| f.virtual_path.starts_with(&prefix));
    if !is_dir {
        return Err(ZilogError::FileNotFound(norm.to_string()));
    }

    let d_entry = zfs.get_dir_entry(norm);
    let u = users
        .get(&d_entry.uid)
        .cloned()
        .unwrap_or_else(|| d_entry.uid.to_string());
    let g = groups
        .get(&d_entry.gid)
        .cloned()
        .unwrap_or_else(|| d_entry.gid.to_string());
    let (dir_cnt, file_cnt, total_bytes) = count_under(zfs, norm);
    let _ = writeln!(&mut out, "Path:       /{norm}");
    let _ = writeln!(&mut out, "Type:       directory");
    let _ = writeln!(&mut out, "Mode:       {:04o}", d_entry.mode);
    let _ = writeln!(
        &mut out,
        "Owner:      {u}:{g} ({}:{})",
        d_entry.uid, d_entry.gid
    );
    let _ = writeln!(&mut out, "Subdirs:    {dir_cnt}");
    let _ = writeln!(&mut out, "Files:      {file_cnt}");
    let _ = writeln!(
        &mut out,
        "Total Size: {} B ({})",
        total_bytes,
        format_bytes(total_bytes)
    );
    Ok(out)
}

pub fn count_under(zfs: &ZilogFs, path: &str) -> (usize, usize, u64) {
    let norm = path.trim_matches('/');
    let prefix = if norm.is_empty() {
        String::new()
    } else {
        format!("{norm}/")
    };

    let mut dirs = std::collections::BTreeSet::new();
    for d in zfs.list_dirs() {
        if d.virtual_path.is_empty() {
            continue;
        }
        if norm.is_empty() || d.virtual_path.starts_with(&prefix) {
            dirs.insert(d.virtual_path.clone());
        }
    }
    let mut files = 0usize;
    let mut bytes = 0u64;
    for f in zfs.list() {
        if norm.is_empty() || f.virtual_path == norm || f.virtual_path.starts_with(&prefix) {
            files += 1;
            bytes += f.size;
            if let Some((parent, _)) = f.virtual_path.rsplit_once('/')
                && (norm.is_empty() || parent == norm || parent.starts_with(&prefix))
                && parent != norm
            {
                dirs.insert(parent.to_string());
            }
        }
    }
    (dirs.len(), files, bytes)
}

pub fn format_count_output(zfs: &ZilogFs, path: &str, human: bool) -> String {
    let norm = path.trim_matches('/');
    let display = if norm.is_empty() {
        "/".to_string()
    } else {
        format!("/{norm}")
    };
    let (dirs, files, bytes) = count_under(zfs, norm);
    let sz = if human {
        format_bytes(bytes)
    } else {
        bytes.to_string()
    };
    format!("{dirs:>8}  {files:>8}  {sz:>12}  {display}\n")
}

pub fn format_du_output(zfs: &ZilogFs, path: &str, human: bool, summarize: bool) -> String {
    use std::fmt::Write as _;
    let norm = path.trim_matches('/');
    let fmt_sz = |b: u64| -> String {
        if human {
            format_bytes(b)
        } else {
            b.to_string()
        }
    };

    let mut out = String::new();
    if !norm.is_empty()
        && let Ok(entry) = zfs.get_entry(norm)
    {
        let _ = writeln!(&mut out, "{:>10}  /{}", fmt_sz(entry.size), entry.virtual_path);
        return out;
    }

    let prefix = if norm.is_empty() {
        String::new()
    } else {
        format!("{norm}/")
    };

    if summarize {
        let (_, _, total) = count_under(zfs, norm);
        let disp = if norm.is_empty() {
            "/".to_string()
        } else {
            format!("/{norm}")
        };
        let _ = writeln!(&mut out, "{:>10}  {disp}", fmt_sz(total));
        return out;
    }

    let mut totals: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();
    for d in zfs.list_dirs() {
        if d.virtual_path.is_empty() {
            continue;
        }
        let rel = if prefix.is_empty() {
            d.virtual_path.as_str()
        } else if let Some(rest) = d.virtual_path.strip_prefix(&prefix) {
            rest
        } else {
            continue;
        };
        let first = rel.split('/').next().unwrap_or("");
        if !first.is_empty() {
            totals.entry(format!("{prefix}{first}")).or_insert(0);
        }
    }

    let mut grand_total = 0u64;
    for f in zfs.list() {
        let rel = if prefix.is_empty() {
            f.virtual_path.as_str()
        } else if let Some(rest) = f.virtual_path.strip_prefix(&prefix) {
            rest
        } else {
            continue;
        };
        grand_total += f.size;
        let first = rel.split('/').next().unwrap_or("");
        if !first.is_empty() {
            *totals.entry(format!("{prefix}{first}")).or_insert(0) += f.size;
        }
    }

    for (k, b) in totals {
        let _ = writeln!(&mut out, "{:>10}  /{k}", fmt_sz(b));
    }
    let disp = if norm.is_empty() {
        "/".to_string()
    } else {
        format!("/{norm}")
    };
    let _ = writeln!(&mut out, "{:>10}  {disp}", fmt_sz(grand_total));
    out
}

pub fn find_entries(zfs: &ZilogFs, path: &str, name_pattern: Option<&str>) -> Vec<String> {
    let norm = path.trim_matches('/');
    let prefix = if norm.is_empty() {
        String::new()
    } else {
        format!("{norm}/")
    };
    let matches_pat = |full: &str| -> bool {
        let Some(pat) = name_pattern else {
            return true;
        };
        let base = full.rsplit('/').next().unwrap_or(full);
        if let Some(sub) = pat.strip_prefix('*').and_then(|s| s.strip_suffix('*')) {
            base.contains(sub)
        } else if let Some(suf) = pat.strip_prefix('*') {
            base.ends_with(suf)
        } else if let Some(pre) = pat.strip_suffix('*') {
            base.starts_with(pre)
        } else {
            base == pat
        }
    };

    let mut results = std::collections::BTreeSet::new();
    for d in zfs.list_dirs() {
        if d.virtual_path.is_empty() {
            continue;
        }
        if (norm.is_empty() || d.virtual_path == norm || d.virtual_path.starts_with(&prefix))
            && matches_pat(&d.virtual_path)
        {
            results.insert(format!("/{}/", d.virtual_path));
        }
    }
    for f in zfs.list() {
        if (norm.is_empty() || f.virtual_path == norm || f.virtual_path.starts_with(&prefix))
            && matches_pat(&f.virtual_path)
        {
            results.insert(format!("/{}", f.virtual_path));
        }
    }
    results.into_iter().collect()
}

pub fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut val = bytes as f64;
    let mut idx = 0;
    while val >= 1024.0 && idx < UNITS.len() - 1 {
        val /= 1024.0;
        idx += 1;
    }
    if idx == 0 {
        format!("{bytes} B")
    } else {
        format!("{val:.1} {}", UNITS[idx])
    }
}

pub fn format_disk_usage_table(usages: &[DiskUsage]) -> String {
    struct Row {
        id: String,
        state: String,
        blk: String,
        meta: String,
        fs_total: String,
        fs_avail: String,
        use_pct: String,
        desc: String,
        path: String,
    }

    let mut rows = Vec::with_capacity(usages.len() + 1);
    rows.push(Row {
        id: "Disk".into(),
        state: "State".into(),
        blk: "zilog.blk".into(),
        meta: "zilog.meta".into(),
        fs_total: "FS Total".into(),
        fs_avail: "FS Avail".into(),
        use_pct: "FS Use%".into(),
        desc: "Desc".into(),
        path: "Path".into(),
    });

    for u in usages {
        let state = match (u.state, u.exists) {
            (DiskState::Active, true) => "active",
            (DiskState::Active, false) => "missing",
            (DiskState::Decommissioned, _) => "decom",
        };
        let (fs_total, fs_avail, use_pct) = match (u.fs_total_bytes, u.fs_avail_bytes) {
            (Some(t), Some(a)) if t > 0 => {
                let used = t.saturating_sub(a);
                let pct = ((used as f64 / t as f64) * 100.0).round() as u64;
                (format_bytes(t), format_bytes(a), format!("{pct}%"))
            }
            _ => ("-".into(), "-".into(), "-".into()),
        };
        rows.push(Row {
            id: u.id.clone(),
            state: state.into(),
            blk: format_bytes(u.blk_bytes),
            meta: format_bytes(u.meta_bytes),
            fs_total,
            fs_avail,
            use_pct,
            desc: u.description.clone().unwrap_or_else(|| "-".into()),
            path: u.path.display().to_string(),
        });
    }

    let w_id = rows.iter().map(|r| r.id.len()).max().unwrap_or(4);
    let w_st = rows.iter().map(|r| r.state.len()).max().unwrap_or(5);
    let w_blk = rows.iter().map(|r| r.blk.len()).max().unwrap_or(9);
    let w_meta = rows.iter().map(|r| r.meta.len()).max().unwrap_or(10);
    let w_tot = rows.iter().map(|r| r.fs_total.len()).max().unwrap_or(8);
    let w_avl = rows.iter().map(|r| r.fs_avail.len()).max().unwrap_or(8);
    let w_pct = rows.iter().map(|r| r.use_pct.len()).max().unwrap_or(7);
    let w_desc = rows.iter().map(|r| r.desc.len()).max().unwrap_or(4);

    let mut out = String::new();
    for r in rows {
        use std::fmt::Write as _;
        let _ = writeln!(
            &mut out,
            "{:<w_id$}  {:<w_st$}  {:>w_blk$}  {:>w_meta$}  {:>w_tot$}  {:>w_avl$}  {:>w_pct$}  {:<w_desc$}  {}",
            r.id, r.state, r.blk, r.meta, r.fs_total, r.fs_avail, r.use_pct, r.desc, r.path
        );
    }
    out
}

pub(crate) fn stat_fs_bytes(path: &Path) -> (Option<u64>, Option<u64>) {
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let Ok(c_path) = CString::new(path.as_os_str().as_bytes()) else {
            return (None, None);
        };
        let mut vfs: libc::statvfs = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut vfs) };
        if rc != 0 {
            return (None, None);
        }
        let frsize = if vfs.f_frsize > 0 {
            vfs.f_frsize as u64
        } else {
            vfs.f_bsize as u64
        };
        let total = (vfs.f_blocks as u64).saturating_mul(frsize);
        let avail = (vfs.f_bavail as u64).saturating_mul(frsize);
        (Some(total), Some(avail))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        (None, None)
    }
}

fn compute_sha256(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{:02x}", byte);
    }
    hex
}

fn normalize_virtual_path(raw: &str) -> Result<String> {
    if raw.is_empty() || raw.contains('\0') || raw.contains('\\') {
        return Err(ZilogError::InvalidPath(raw.to_string()));
    }
    let mut parts = Vec::new();
    for comp in Path::new(raw).components() {
        match comp {
            Component::Normal(seg) => {
                let s = seg
                    .to_str()
                    .ok_or_else(|| ZilogError::InvalidPath(raw.to_string()))?;
                parts.push(s);
            }
            Component::RootDir | Component::CurDir => {}
            Component::ParentDir | Component::Prefix(_) => {
                return Err(ZilogError::InvalidPath(raw.to_string()));
            }
        }
    }
    if parts.is_empty() {
        return Err(ZilogError::InvalidPath(raw.to_string()));
    }
    Ok(parts.join("/"))
}
