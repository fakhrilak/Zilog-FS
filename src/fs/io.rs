use super::cluster::stat_fs_bytes;
use super::namespace::{check_posix_perm, normalize_virtual_path};
use super::{BLOCK_FILE, ZilogFs};
use crate::config::{DiskConfig, DiskState};
use crate::error::{Result, ZilogError};
use crate::metadata::{BlockExtents, FileChunk, FileEntry};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

pub(super) static IN_FLIGHT_UPLOADS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

const WORKER_HEALTH_TTL: Duration = Duration::from_secs(5);
static WORKER_HEALTH_CACHE: OnceLock<Mutex<HashMap<String, (Instant, Option<u64>)>>> =
    OnceLock::new();

pub(super) fn peek_cached_remote_health(ep: &str) -> Option<Option<u64>> {
    let cache = WORKER_HEALTH_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let now = Instant::now();
    let guard = cache.lock().unwrap();
    if let Some(&(ts, avail)) = guard.get(ep)
        && now.duration_since(ts) < WORKER_HEALTH_TTL
    {
        return Some(avail);
    }
    None
}

fn cached_remote_health(ep: &str) -> Option<Option<u64>> {
    let cache = WORKER_HEALTH_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let now = Instant::now();
    {
        let guard = cache.lock().unwrap();
        if let Some(&(ts, avail)) = guard.get(ep)
            && now.duration_since(ts) < WORKER_HEALTH_TTL
        {
            return Some(avail);
        }
    }
    if let Ok(st) = crate::worker::remote_health(ep) {
        let mut guard = cache.lock().unwrap();
        guard.insert(ep.to_string(), (now, st.fs_avail));
        Some(st.fs_avail)
    } else {
        let mut guard = cache.lock().unwrap();
        guard.remove(ep);
        None
    }
}

impl ZilogFs {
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

        // Enforce parent traversal and write permission if overwriting an existing file.
        self.check_parent_dirs_exec(&vpath)?;
        if let Some(old_entry) = self.metadata.files.get(&vpath) {
            check_posix_perm(old_entry.uid, old_entry.gid, old_entry.mode, true, &vpath)?;
        }

        // Free old blocks if overwriting an existing file.
        let had_old_entry = if let Some(old_entry) = self.metadata.files.get(&vpath).cloned() {
            self.free_entry_blocks(&old_entry);
            true
        } else {
            false
        };

        let target_count = self.config.replication_factor.min(active_len);
        let sha256 = compute_sha256(data);
        let size = data.len() as u64;
        let block_size = self.config.block_size;

        // Hybrid Erasure Coding (e.g. EC 2+1 on >= 3 active disks for large single-PUT files).
        if self.ec_enabled_for_chunk(size, active_len) {
            let k = self.config.ec_data_shards;
            let m = self.config.ec_parity_shards;
            let total_shards = k + m;
            if let Ok((stripe, shards)) = crate::ec::encode_stripe(data, k, m, block_size) {
                let chosen_ids = self.select_target_disks(&[], total_shards);
                if chosen_ids.len() == total_shards {
                    let shard_blocks = stripe.shard_size.div_ceil(block_size);
                    let mut planned: Vec<(usize, String, DiskConfig, Vec<u64>)> =
                        Vec::with_capacity(total_shards);
                    for (s_idx, disk_id) in chosen_ids.into_iter().enumerate() {
                        let disk = self
                            .config
                            .disk_by_id(&disk_id)
                            .ok_or_else(|| ZilogError::DiskNotFound(disk_id.clone()))?
                            .clone();
                        let ids = self
                            .metadata
                            .allocators
                            .entry(disk_id.clone())
                            .or_default()
                            .allocate(shard_blocks);
                        planned.push((s_idx, disk_id, disk, ids));
                    }
                    let ec_res: Vec<(usize, String, Vec<u64>, bool)> = std::thread::scope(|s| {
                        let hs: Vec<_> = planned
                            .into_iter()
                            .map(|(s_idx, disk_id, disk, ids)| {
                                let shard_ref = &shards[s_idx];
                                s.spawn(move || {
                                    let ok = if let Some(ep) = disk.endpoint() {
                                        crate::worker::remote_write_blocks(
                                            ep,
                                            &ids,
                                            shard_ref,
                                            block_size,
                                        )
                                        .is_ok()
                                    } else {
                                        write_blocks_to_disk(
                                            &disk.path,
                                            &ids,
                                            shard_ref,
                                            block_size,
                                        )
                                        .is_ok()
                                    };
                                    (s_idx, disk_id, ids, ok)
                                })
                            })
                            .collect();
                        hs.into_iter().map(|h| h.join().unwrap()).collect()
                    });
                    if ec_res.iter().all(|(_, _, _, ok)| *ok) {
                        let mut rb = BTreeMap::new();
                        let mut idx_map = BTreeMap::new();
                        for (s_idx, disk_id, ids, _) in ec_res {
                            rb.insert(disk_id.clone(), BlockExtents::from(ids));
                            idx_map.insert(disk_id, s_idx);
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
                            sha256: sha256.clone(),
                            version: next_version,
                            uid: 0,
                            gid: 0,
                            mode: 0o644,
                            replica_blocks: BTreeMap::new(),
                            chunks: vec![FileChunk {
                                index: 0,
                                size,
                                sha256,
                                replica_blocks: rb,
                                ec: Some(stripe),
                                ec_shard_index: idx_map,
                            }],
                            hardlink_id: None,
                            symlink_target: None,
                        };
                        self.metadata.files.insert(vpath.clone(), entry.clone());
                        self.ensure_parent_dirs(&vpath);
                        let _ = had_old_entry;
                        self.save_file_and_sync_peers(&vpath, false)?;
                        return Ok(entry);
                    }
                    // Roll back failed EC shard allocations and fall through to replication.
                    for (_, disk_id, ids, _) in ec_res {
                        self.metadata
                            .allocators
                            .entry(disk_id)
                            .or_default()
                            .free(&ids);
                    }
                }
            }
        }

        let chosen_ids = self.select_target_disks(&[], target_count);
        let mut replica_blocks = BTreeMap::new();

        for disk_id in &chosen_ids {
            let disk = self
                .config
                .disk_by_id(disk_id)
                .ok_or_else(|| ZilogError::DiskNotFound(disk_id.clone()))?
                .clone();

            let block_ids = self.allocate_and_write_blocks(disk_id, &disk, data, block_size)?;
            replica_blocks.insert(disk_id.clone(), BlockExtents::from(block_ids));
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
            hardlink_id: None,
            symlink_target: None,
        };
        self.metadata.files.insert(vpath.clone(), entry.clone());
        self.ensure_parent_dirs(&vpath);
        let _ = had_old_entry;
        self.save_file_and_sync_peers(&vpath, false)?;

        Ok(entry)
    }

    /// Streams a local file into `zilog.blk` in `block_size` chunks (O(block_size) RAM),
    /// replicating across up to `replication_factor` active disks.
    pub fn put_file(&mut self, virtual_path: &str, local_path: &Path) -> Result<FileEntry> {
        let src_meta = fs::metadata(local_path)?;
        #[cfg(unix)]
        let (uid, gid, mode) = {
            use std::os::unix::fs::MetadataExt;
            (src_meta.uid(), src_meta.gid(), src_meta.mode() & 0o7777)
        };
        #[cfg(not(unix))]
        let (uid, gid, mode) = (0u32, 0u32, 0o644u32);
        self.put_file_with_attrs(virtual_path, local_path, uid, gid, mode)
    }

    /// Streams a local file into `zilog.blk` with explicit POSIX ownership and permissions
    /// in a single metadata save.
    pub fn put_file_with_attrs(
        &mut self,
        virtual_path: &str,
        local_path: &Path,
        uid: u32,
        gid: u32,
        mode: u32,
    ) -> Result<FileEntry> {
        let vpath = normalize_virtual_path(virtual_path)?;
        let active_len = self.config.active_disks().len();
        if active_len < self.config.min_replication {
            return Err(ZilogError::InvalidReplication {
                requested: active_len,
                min: self.config.min_replication,
            });
        }

        let mut src = File::open(local_path)?;
        self.check_parent_dirs_exec(&vpath)?;
        if let Some(old_entry) = self.metadata.files.get(&vpath) {
            check_posix_perm(old_entry.uid, old_entry.gid, old_entry.mode, true, &vpath)?;
        }
        let src_meta = src.metadata()?;
        let file_size = src_meta.len();

        let had_old_entry = if let Some(old_entry) = self.metadata.files.get(&vpath).cloned() {
            self.free_entry_blocks(&old_entry);
            true
        } else {
            false
        };

        let target_count = self.config.replication_factor.min(active_len);
        let block_size = self.config.block_size;
        let num_blocks = if file_size == 0 {
            0
        } else {
            (file_size as usize).div_ceil(block_size)
        };

        // Gather reachable active disks and their free filesystem space in parallel.
        let active_disks: Vec<DiskConfig> = self
            .config
            .active_disks()
            .into_iter()
            .cloned()
            .collect();
        let disk_avail: HashMap<String, Option<u64>> = std::thread::scope(|s| {
            let handles: Vec<_> = active_disks
                .into_iter()
                .map(|d| {
                    s.spawn(move || {
                        if let Some(ep) = d.endpoint() {
                            cached_remote_health(ep).map(|avail| (d.id, avail))
                        } else if ensure_disk_layout(&d.path).is_ok() {
                            let (_, avail) = stat_fs_bytes(&d.path);
                            Some((d.id, avail))
                        } else {
                            None
                        }
                    })
                })
                .collect();
            handles
                .into_iter()
                .filter_map(|h| h.join().ok().flatten())
                .collect()
        });
        let mut disk_avail = disk_avail;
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

            // Hybrid Erasure Coding (e.g. EC 2+1 on >= 3 active disks for large chunks).
            if self.ec_enabled_for_chunk(filled as u64, eligible.len()) {
                let k = self.config.ec_data_shards;
                let m = self.config.ec_parity_shards;
                let total_shards = k + m;
                if let Ok((stripe, shards)) =
                    crate::ec::encode_stripe(&batch_buf[..filled], k, m, block_size)
                {
                    let shard_blocks = stripe.shard_size.div_ceil(block_size);
                    let shard_bytes = (shard_blocks * block_size) as u64;
                    let ec_disks = self.select_target_disks_with_load(
                        &eligible,
                        &[],
                        total_shards,
                        &extra_load,
                    );
                    if ec_disks.len() == total_shards {
                        let mut planned_ec: Vec<(usize, String, DiskConfig, Vec<u64>)> =
                            Vec::with_capacity(total_shards);
                        for (s_idx, disk_id) in ec_disks.into_iter().enumerate() {
                            let disk = self.config.disk_by_id(&disk_id).unwrap().clone();
                            let block_ids = self
                                .metadata
                                .allocators
                                .entry(disk_id.clone())
                                .or_default()
                                .allocate(shard_blocks);
                            planned_ec.push((s_idx, disk_id, disk, block_ids));
                        }
                        let ec_res: Vec<(usize, String, Vec<u64>, bool)> =
                            std::thread::scope(|s| {
                                let hs: Vec<_> = planned_ec
                                    .into_iter()
                                    .map(|(s_idx, disk_id, disk, block_ids)| {
                                        let shard_ref = &shards[s_idx];
                                        s.spawn(move || {
                                            let ok = if let Some(ep) = disk.endpoint() {
                                                crate::worker::remote_write_blocks(
                                                    ep,
                                                    &block_ids,
                                                    shard_ref,
                                                    block_size,
                                                )
                                                .is_ok()
                                            } else {
                                                write_blocks_to_disk(
                                                    &disk.path,
                                                    &block_ids,
                                                    shard_ref,
                                                    block_size,
                                                )
                                                .is_ok()
                                            };
                                            (s_idx, disk_id, block_ids, ok)
                                        })
                                    })
                                    .collect();
                                hs.into_iter().map(|h| h.join().unwrap()).collect()
                            });
                        if ec_res.iter().all(|(_, _, _, ok)| *ok) {
                            let mut rb = BTreeMap::new();
                            let mut idx_map = BTreeMap::new();
                            for (s_idx, disk_id, block_ids, _) in ec_res {
                                *extra_load.entry(disk_id.clone()).or_insert(0) += shard_blocks;
                                if let Some(Some(avail)) = disk_avail.get_mut(&disk_id) {
                                    *avail = avail.saturating_sub(shard_bytes);
                                }
                                rb.insert(disk_id.clone(), BlockExtents::from(block_ids));
                                idx_map.insert(disk_id, s_idx);
                            }
                            chunks.push(FileChunk {
                                index: chunk_idx,
                                size: filled as u64,
                                sha256: chunk_sha,
                                replica_blocks: rb,
                                ec: Some(stripe),
                                ec_shard_index: idx_map,
                            });
                            chunk_idx += 1;
                            blocks_written += actual_blocks;
                            continue;
                        }
                        // Roll back failed EC shard allocations and fall through to replication.
                        for (_, disk_id, block_ids, _) in ec_res {
                            self.metadata
                                .allocators
                                .entry(disk_id)
                                .or_default()
                                .free(&block_ids);
                        }
                    }
                }
            }

            let chosen =
                self.select_target_disks_with_load(&eligible, &[], target_count, &extra_load);
            let mut chunk_reps = BTreeMap::new();

            let mut planned: Vec<(String, DiskConfig, Vec<u64>)> = Vec::with_capacity(chosen.len());
            for disk_id in chosen {
                let disk = self.config.disk_by_id(&disk_id).unwrap().clone();
                let block_ids = self
                    .metadata
                    .allocators
                    .entry(disk_id.clone())
                    .or_default()
                    .allocate(actual_blocks);
                planned.push((disk_id, disk, block_ids));
            }

            let payload_slice = &batch_buf[..filled];
            let write_results: Vec<(String, Vec<u64>, bool)> = if planned.len() <= 1 {
                planned
                    .into_iter()
                    .map(|(disk_id, disk, block_ids)| {
                        let ok = if let Some(ep) = disk.endpoint() {
                            crate::worker::remote_write_blocks(
                                ep,
                                &block_ids,
                                payload_slice,
                                block_size,
                            )
                            .is_ok()
                        } else {
                            write_blocks_to_disk(&disk.path, &block_ids, payload_slice, block_size)
                                .is_ok()
                        };
                        (disk_id, block_ids, ok)
                    })
                    .collect()
            } else {
                std::thread::scope(|s| {
                    let handles: Vec<_> = planned
                        .into_iter()
                        .map(|(disk_id, disk, block_ids)| {
                            s.spawn(move || {
                                let ok = if let Some(ep) = disk.endpoint() {
                                    crate::worker::remote_write_blocks(
                                        ep,
                                        &block_ids,
                                        payload_slice,
                                        block_size,
                                    )
                                    .is_ok()
                                } else {
                                    write_blocks_to_disk(
                                        &disk.path,
                                        &block_ids,
                                        payload_slice,
                                        block_size,
                                    )
                                    .is_ok()
                                };
                                (disk_id, block_ids, ok)
                            })
                        })
                        .collect();
                    handles.into_iter().map(|h| h.join().unwrap()).collect()
                })
            };

            for (disk_id, block_ids, ok) in write_results {
                if ok {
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
                            .free_extents(blks);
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
                replica_blocks: chunk_reps
                    .into_iter()
                    .map(|(k, v)| (k, BlockExtents::from(v)))
                    .collect(),
                ec: None,
                ec_shard_index: BTreeMap::new(),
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
            hardlink_id: None,
            symlink_target: None,
        };
        self.metadata.files.insert(vpath.clone(), entry.clone());
        self.ensure_parent_dirs(&vpath);
        let _ = had_old_entry;
        self.save_file_and_sync_peers(&vpath, true)?;

        Ok(entry)
    }

    /// Lock-friendly, parallelizable variant of [`put_file_with_attrs`] for the shared cached state.
    ///
    /// Acquires `lock_cluster` + the shared metadata write lock ONLY for short metadata steps
    /// (block allocation, failure rollback, final commit). Source-file reads, hashing, disk
    /// health probing, and block writes to disks/workers run WITHOUT holding either lock, so
    /// multiple uploads run in parallel and NFS/S3 readers (`ls`, `stat`, `read`) are never stalled.
    pub fn put_file_shared(
        cfg: &Path,
        virtual_path: &str,
        local_path: &Path,
        uid: u32,
        gid: u32,
        mode: u32,
    ) -> Result<FileEntry> {
        struct InFlightGuard;
        impl Drop for InFlightGuard {
            fn drop(&mut self) {
                IN_FLIGHT_UPLOADS.fetch_sub(1, std::sync::atomic::Ordering::Release);
            }
        }
        IN_FLIGHT_UPLOADS.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let _in_flight = InFlightGuard;

        let vpath = normalize_virtual_path(virtual_path)?;

        // Step 0 (shared read lock only): validate and snapshot settings.
        let (
            active_disks,
            block_size,
            min_replication,
            replication_factor,
            batch_mb,
            ec_data_shards,
            ec_parity_shards,
            ec_min_size_mb,
        ) = Self::with_cached_readonly(cfg, |zfs| {
            let active: Vec<DiskConfig> =
                zfs.config.active_disks().into_iter().cloned().collect();
            if active.len() < zfs.config.min_replication {
                return Err(ZilogError::InvalidReplication {
                    requested: active.len(),
                    min: zfs.config.min_replication,
                });
            }
            if let Some(old) = zfs.metadata.files.get(&vpath) {
                check_posix_perm(old.uid, old.gid, old.mode, true, &vpath)?;
            }
            Ok((
                active,
                zfs.config.block_size,
                zfs.config.min_replication,
                zfs.config.replication_factor,
                zfs.config.batch_size_mb,
                zfs.config.ec_data_shards,
                zfs.config.ec_parity_shards,
                zfs.config.ec_min_size_mb,
            ))
        })?;
        let target_count = replication_factor.min(active_disks.len());

        let mut src = File::open(local_path)?;
        let file_size = src.metadata()?.len();
        let num_blocks = if file_size == 0 {
            0
        } else {
            (file_size as usize).div_ceil(block_size)
        };

        // Disk free-space / worker health probing -- fast path avoids OS thread spawns when cached.
        let mut disk_avail: HashMap<String, Option<u64>> = HashMap::with_capacity(active_disks.len());
        let mut uncached: Vec<DiskConfig> = Vec::new();
        for d in &active_disks {
            if let Some(ep) = d.endpoint() {
                if let Some(avail) = peek_cached_remote_health(ep) {
                    disk_avail.insert(d.id.clone(), avail);
                } else {
                    uncached.push(d.clone());
                }
            } else if ensure_disk_layout(&d.path).is_ok() {
                let (_, avail) = stat_fs_bytes(&d.path);
                disk_avail.insert(d.id.clone(), avail);
            }
        }
        if !uncached.is_empty() {
            let probed: HashMap<String, Option<u64>> = std::thread::scope(|s| {
                let handles: Vec<_> = uncached
                    .into_iter()
                    .map(|d| {
                        s.spawn(move || {
                            d.endpoint()
                                .and_then(cached_remote_health)
                                .map(|avail| (d.id, avail))
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .filter_map(|h| h.join().ok().flatten())
                    .collect()
            });
            disk_avail.extend(probed);
        }
        if disk_avail.len() < min_replication {
            return Err(ZilogError::InvalidReplication {
                requested: disk_avail.len(),
                min: min_replication,
            });
        }

        let write_one = |disk: &DiskConfig, block_ids: &[u64], payload: &[u8]| -> bool {
            if let Some(ep) = disk.endpoint() {
                crate::worker::remote_write_blocks(ep, block_ids, payload, block_size).is_ok()
            } else {
                write_blocks_to_disk(&disk.path, block_ids, payload, block_size).is_ok()
            }
        };

        let abort = |chunks: &[FileChunk], extra: &[(String, Vec<u64>)]| {
            let Ok(_lock) = Self::lock_cluster(cfg) else {
                return;
            };
            let _ = Self::with_cached_mut(cfg, |zfs| {
                for c in chunks {
                    for (did, blks) in &c.replica_blocks {
                        zfs.metadata
                            .allocators
                            .entry(did.clone())
                            .or_default()
                            .free_extents(blks);
                    }
                }
                for (did, blks) in extra {
                    zfs.metadata
                        .allocators
                        .entry(did.clone())
                        .or_default()
                        .free(blks);
                }
                Ok(())
            });
        };

        let batch_blocks = ((batch_mb * 1024 * 1024) / block_size)
            .max(1)
            .min(num_blocks.max(1));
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
                let n = match src.read(&mut batch_buf[filled..target_bytes]) {
                    Ok(n) => n,
                    Err(e) => {
                        abort(&chunks, &[]);
                        return Err(e.into());
                    }
                };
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

            let mut eligible: Vec<String> = disk_avail
                .iter()
                .filter(|(_, a)| a.map(|a| a >= padded_bytes + 65536).unwrap_or(true))
                .map(|(id, _)| id.clone())
                .collect();
            if eligible.is_empty() {
                eligible = disk_avail.keys().cloned().collect();
            }

            // Hybrid Erasure Coding (e.g. EC 2+1 on >= 3 active disks for large chunks).
            if ec_data_shards > 0
                && ec_parity_shards > 0
                && (filled as u64) >= (ec_min_size_mb as u64).saturating_mul(1024 * 1024)
                && eligible.len() >= ec_data_shards + ec_parity_shards
            {
                let total_shards = ec_data_shards + ec_parity_shards;
                if let Ok((stripe, shards)) = crate::ec::encode_stripe(
                    &batch_buf[..filled],
                    ec_data_shards,
                    ec_parity_shards,
                    block_size,
                ) {
                    let shard_blocks = stripe.shard_size.div_ceil(block_size);
                    let shard_bytes = (shard_blocks * block_size) as u64;
                    let planned_ec: Vec<(usize, String, DiskConfig, Vec<u64>)> = {
                        let _lock = Self::lock_cluster(cfg)?;
                        Self::with_cached_mut(cfg, |zfs| {
                            let chosen = zfs.select_target_disks_with_load(
                                &eligible,
                                &[],
                                total_shards,
                                &extra_load,
                            );
                            if chosen.len() < total_shards {
                                return Ok(Vec::new());
                            }
                            let mut out = Vec::with_capacity(total_shards);
                            for (s_idx, disk_id) in chosen.into_iter().enumerate() {
                                let disk = zfs.config.disk_by_id(&disk_id).unwrap().clone();
                                let ids = zfs
                                    .metadata
                                    .allocators
                                    .entry(disk_id.clone())
                                    .or_default()
                                    .allocate(shard_blocks);
                                out.push((s_idx, disk_id, disk, ids));
                            }
                            Ok(out)
                        })?
                    };
                    if planned_ec.len() == total_shards {
                        let ec_res: Vec<(usize, String, Vec<u64>, bool)> =
                            std::thread::scope(|s| {
                                let w = &write_one;
                                let hs: Vec<_> = planned_ec
                                    .into_iter()
                                    .map(|(s_idx, disk_id, disk, ids)| {
                                        let shard_ref = &shards[s_idx];
                                        s.spawn(move || {
                                            let ok = w(&disk, &ids, shard_ref);
                                            (s_idx, disk_id, ids, ok)
                                        })
                                    })
                                    .collect();
                                hs.into_iter().map(|h| h.join().unwrap()).collect()
                            });
                        if ec_res.iter().all(|(_, _, _, ok)| *ok) {
                            let mut rb = BTreeMap::new();
                            let mut idx_map = BTreeMap::new();
                            for (s_idx, disk_id, ids, _) in ec_res {
                                *extra_load.entry(disk_id.clone()).or_insert(0) += shard_blocks;
                                if let Some(Some(avail)) = disk_avail.get_mut(&disk_id) {
                                    *avail = avail.saturating_sub(shard_bytes);
                                }
                                rb.insert(disk_id.clone(), BlockExtents::from(ids));
                                idx_map.insert(disk_id, s_idx);
                            }
                            chunks.push(FileChunk {
                                index: chunk_idx,
                                size: filled as u64,
                                sha256: chunk_sha,
                                replica_blocks: rb,
                                ec: Some(stripe),
                                ec_shard_index: idx_map,
                            });
                            chunk_idx += 1;
                            blocks_written += actual_blocks;
                            continue;
                        }
                        // Roll back failed EC shard allocations and fall through to replication.
                        let _lock = Self::lock_cluster(cfg)?;
                        Self::with_cached_mut(cfg, |zfs| {
                            for (_, did, ids, _) in &ec_res {
                                zfs.metadata
                                    .allocators
                                    .entry(did.clone())
                                    .or_default()
                                    .free(ids);
                            }
                            Ok(())
                        })?;
                    }
                }
            }

            // Short cluster + write-lock: pick disks + allocate block ids.
            let planned: Vec<(String, DiskConfig, Vec<u64>)> = {
                let _lock = Self::lock_cluster(cfg)?;
                Self::with_cached_mut(cfg, |zfs| {
                    let chosen = zfs.select_target_disks_with_load(
                        &eligible,
                        &[],
                        target_count,
                        &extra_load,
                    );
                    let mut planned = Vec::with_capacity(chosen.len());
                    for disk_id in chosen {
                        let disk = zfs.config.disk_by_id(&disk_id).unwrap().clone();
                        let ids = zfs
                            .metadata
                            .allocators
                            .entry(disk_id.clone())
                            .or_default()
                            .allocate(actual_blocks);
                        planned.push((disk_id, disk, ids));
                    }
                    Ok(planned)
                })?
            };

            // Block I/O with NO metadata lock held.
            let payload = &batch_buf[..filled];
            let write_results: Vec<(String, Vec<u64>, bool)> = if planned.len() <= 1 {
                planned
                    .into_iter()
                    .map(|(id, d, b)| {
                        let ok = write_one(&d, &b, payload);
                        (id, b, ok)
                    })
                    .collect()
            } else {
                std::thread::scope(|s| {
                    let w = &write_one;
                    let hs: Vec<_> = planned
                        .into_iter()
                        .map(|(id, d, b)| {
                            s.spawn(move || {
                                let ok = w(&d, &b, payload);
                                (id, b, ok)
                            })
                        })
                        .collect();
                    hs.into_iter().map(|h| h.join().unwrap()).collect()
                })
            };

            let mut chunk_reps = BTreeMap::new();
            let mut failed: Vec<(String, Vec<u64>)> = Vec::new();
            for (disk_id, block_ids, ok) in write_results {
                if ok {
                    *extra_load.entry(disk_id.clone()).or_insert(0) += actual_blocks;
                    if let Some(Some(avail)) = disk_avail.get_mut(&disk_id) {
                        *avail = avail.saturating_sub(padded_bytes);
                    }
                    chunk_reps.insert(disk_id, block_ids);
                } else {
                    disk_avail.remove(&disk_id);
                    failed.push((disk_id, block_ids));
                }
            }
            if !failed.is_empty() {
                let _lock = Self::lock_cluster(cfg)?;
                Self::with_cached_mut(cfg, |zfs| {
                    for (did, ids) in &failed {
                        zfs.metadata.allocators.entry(did.clone()).or_default().free(ids);
                    }
                    Ok(())
                })?;
            }

            // Replacement disks if a replica failed (rare path).
            while chunk_reps.len() < target_count {
                let already: Vec<String> = chunk_reps.keys().cloned().collect();
                let pool: Vec<String> = disk_avail
                    .iter()
                    .filter(|(id, a)| {
                        !already.contains(id)
                            && a.map(|a| a >= padded_bytes + 65536).unwrap_or(true)
                    })
                    .map(|(id, _)| id.clone())
                    .collect();
                if pool.is_empty() {
                    break;
                }
                let picked: Option<(String, DiskConfig, Vec<u64>)> = {
                    let _lock = Self::lock_cluster(cfg)?;
                    Self::with_cached_mut(cfg, |zfs| {
                        let Some(rep) = zfs
                            .select_target_disks_with_load(&pool, &already, 1, &extra_load)
                            .into_iter()
                            .next()
                        else {
                            return Ok(None);
                        };
                        let disk = zfs.config.disk_by_id(&rep).unwrap().clone();
                        let ids = zfs
                            .metadata
                            .allocators
                            .entry(rep.clone())
                            .or_default()
                            .allocate(actual_blocks);
                        Ok(Some((rep, disk, ids)))
                    })?
                };
                let Some((rep_id, disk, ids)) = picked else {
                    break;
                };
                if write_one(&disk, &ids, payload) {
                    *extra_load.entry(rep_id.clone()).or_insert(0) += actual_blocks;
                    if let Some(Some(avail)) = disk_avail.get_mut(&rep_id) {
                        *avail = avail.saturating_sub(padded_bytes);
                    }
                    chunk_reps.insert(rep_id, ids);
                } else {
                    disk_avail.remove(&rep_id);
                    let _lock = Self::lock_cluster(cfg)?;
                    Self::with_cached_mut(cfg, |zfs| {
                        zfs.metadata.allocators.entry(rep_id.clone()).or_default().free(&ids);
                        Ok(())
                    })?;
                }
            }

            if chunk_reps.len() < min_replication {
                let extra: Vec<(String, Vec<u64>)> = chunk_reps.into_iter().collect();
                abort(&chunks, &extra);
                return Err(ZilogError::InvalidReplication {
                    requested: extra.len(),
                    min: min_replication,
                });
            }

            chunks.push(FileChunk {
                index: chunk_idx,
                size: filled as u64,
                sha256: chunk_sha,
                replica_blocks: chunk_reps
                    .into_iter()
                    .map(|(k, v)| (k, BlockExtents::from(v)))
                    .collect(),
                ec: None,
                ec_shard_index: BTreeMap::new(),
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

        // Final short cluster + write-lock: swap in the new entry and persist.
        let _lock = Self::lock_cluster(cfg)?;
        Self::with_cached_mut(cfg, |zfs| {
            let old = zfs.metadata.files.get(&vpath).cloned();
            if let Some(o) = &old {
                zfs.free_entry_blocks(o);
            }
            let entry = FileEntry {
                virtual_path: vpath.clone(),
                size: file_size,
                sha256,
                version: old.as_ref().map(|e| e.version + 1).unwrap_or(1),
                uid,
                gid,
                mode,
                replica_blocks: BTreeMap::new(),
                chunks,
                hardlink_id: None,
                symlink_target: None,
            };
            zfs.metadata.files.insert(vpath.clone(), entry.clone());
            zfs.ensure_parent_dirs(&vpath);
            zfs.save_file_and_sync_peers(&vpath, true)?;
            Ok(entry)
        })
    }

    /// Reads and checksum-verifies a file by reassembling its blocks from any healthy active replica.
    pub fn get(&self, virtual_path: &str) -> Result<Vec<u8>> {
        let vpath = normalize_virtual_path(virtual_path)?;
        self.check_parent_dirs_exec(&vpath)?;
        let entry = self
            .metadata
            .files
            .get(&vpath)
            .ok_or_else(|| ZilogError::FileNotFound(vpath.clone()))?;
        check_posix_perm(entry.uid, entry.gid, entry.mode, false, &vpath)?;
        if entry.size == 0 {
            return Ok(Vec::new());
        }

        self.read_verified_from_replicas(entry, None)
    }

    /// Streams a checksum-verified file to `writer` in `block_size` chunks (O(block_size) RAM).
    pub fn get_to_writer(&self, virtual_path: &str, writer: &mut dyn Write) -> Result<u64> {
        let vpath = normalize_virtual_path(virtual_path)?;
        self.check_parent_dirs_exec(&vpath)?;
        let entry = self
            .metadata
            .files
            .get(&vpath)
            .ok_or_else(|| ZilogError::FileNotFound(vpath.clone()))?;
        check_posix_perm(entry.uid, entry.gid, entry.mode, false, &vpath)?;
        if entry.size == 0 {
            return Ok(0);
        }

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
            if chunk.ec.is_some() {
                let data = self.read_ec_chunk(&entry.virtual_path, chunk)?;
                writer.write_all(&data)?;
            } else {
                self.stream_replica_map_to_writer(
                    &entry.virtual_path,
                    &chunk.replica_blocks,
                    chunk.size,
                    &chunk.sha256,
                    writer,
                )?;
            }
        }
        Ok(entry.size)
    }

    pub(super) fn ec_enabled_for_chunk(&self, chunk_size: u64, eligible_disks: usize) -> bool {
        let k = self.config.ec_data_shards;
        let m = self.config.ec_parity_shards;
        k >= 1
            && m >= 1
            && eligible_disks >= k + m
            && chunk_size >= (self.config.ec_min_size_mb as u64) * 1024 * 1024
    }

    /// Reads and reconstructs an erasure-coded chunk (tolerating up to `m` missing/corrupt shards).
    pub(super) fn read_ec_chunk(&self, vpath: &str, chunk: &FileChunk) -> Result<Vec<u8>> {
        let Some(stripe) = chunk.ec.as_ref() else {
            return self.read_verified_from_map(
                vpath,
                &chunk.replica_blocks,
                chunk.size,
                &chunk.sha256,
                None,
            );
        };
        let total = stripe.data_shards + stripe.parity_shards;
        let block_size = self.config.block_size;
        let mut shards: Vec<Option<Vec<u8>>> = vec![None; total];
        for (disk_id, &s_idx) in &chunk.ec_shard_index {
            if s_idx >= total {
                continue;
            }
            let Some(blocks) = chunk.replica_blocks.get(disk_id) else {
                continue;
            };
            let Some(disk) = self.config.disk_by_id(disk_id) else {
                continue;
            };
            if disk.state != DiskState::Active {
                continue;
            }
            let expanded = blocks.to_ids();
            let read_res = if let Some(ep) = disk.endpoint() {
                crate::worker::remote_read_blocks(
                    ep,
                    &expanded,
                    stripe.shard_size as u64,
                    block_size,
                )
            } else {
                read_blocks_from_disk(
                    &disk.path,
                    &expanded,
                    stripe.shard_size as u64,
                    block_size,
                )
                .map_err(ZilogError::Io)
            };
            if let Ok(bytes) = read_res && bytes.len() == stripe.shard_size {
                shards[s_idx] = Some(bytes);
                let have = shards.iter().filter(|s| s.is_some()).count();
                // Fast path: once all `data_shards` are available we don't need to read parity.
                if have >= stripe.data_shards
                    && shards[..stripe.data_shards].iter().all(|s| s.is_some())
                {
                    break;
                }
            }
        }
        let data = crate::ec::decode_stripe(stripe, shards)?;
        if !chunk.sha256.is_empty() && compute_sha256(&data) != chunk.sha256 {
            return Err(ZilogError::ChecksumMismatch {
                path: vpath.to_string(),
                disk_id: "ec-stripe".to_string(),
                expected: chunk.sha256.clone(),
                actual: compute_sha256(&data),
            });
        }
        Ok(data)
    }

    /// Fast block-level range read for erasure-coded chunks.
    /// Reads ONLY the overlapping 4 KiB blocks directly from the owning data shard(s),
    /// falling back to full Reed-Solomon reconstruction (`read_ec_chunk`) only if a shard fails.
    fn read_ec_range(
        &self,
        vpath: &str,
        chunk: &FileChunk,
        rel_start: u64,
        rel_end: u64,
    ) -> Result<Vec<u8>> {
        let Some(stripe) = chunk.ec.as_ref() else {
            return self.read_range_from_map(
                vpath,
                &chunk.replica_blocks,
                chunk.size,
                rel_start,
                rel_end,
            );
        };
        let shard_sz = stripe.shard_size as u64;
        if shard_sz == 0 {
            return Ok(Vec::new());
        }

        let mut out = Vec::with_capacity((rel_end - rel_start) as usize);
        let mut pos = rel_start;
        let mut fast_ok = true;

        while pos < rel_end {
            let shard_idx = (pos / shard_sz) as usize;
            if shard_idx >= stripe.data_shards {
                fast_ok = false;
                break;
            }
            let shard_offset = pos % shard_sz;
            let take_end = rel_end.min(((shard_idx + 1) as u64) * shard_sz);
            let shard_end = shard_offset + (take_end - pos);

            let owner_disk = chunk
                .ec_shard_index
                .iter()
                .find(|&(_, idx)| *idx == shard_idx)
                .map(|(disk_id, _)| disk_id.as_str());

            let Some(disk_id) = owner_disk else {
                fast_ok = false;
                break;
            };
            let Some(blocks) = chunk.replica_blocks.get(disk_id) else {
                fast_ok = false;
                break;
            };
            let Some(disk) = self.config.disk_by_id(disk_id) else {
                fast_ok = false;
                break;
            };
            if disk.state != DiskState::Active {
                fast_ok = false;
                break;
            }

            match self.read_range_from_single_disk(
                vpath,
                disk_id,
                blocks,
                shard_sz,
                shard_offset,
                shard_end,
            ) {
                Ok(part) if part.len() == (shard_end - shard_offset) as usize => {
                    out.extend_from_slice(&part);
                    pos = take_end;
                }
                _ => {
                    fast_ok = false;
                    break;
                }
            }
        }

        if fast_ok {
            return Ok(out);
        }

        // Fallback: full EC reconstruction from surviving data+parity shards.
        let full = self.read_ec_chunk(vpath, chunk)?;
        Ok(full[rel_start as usize..rel_end as usize].to_vec())
    }

    /// Reads a byte range `[offset, offset + len)` from a virtual file by fetching only the
    /// overlapping blocks (instead of loading entire 128 MiB chunks).
    pub fn read_range(&self, virtual_path: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        let vpath = normalize_virtual_path(virtual_path)?;
        self.check_parent_dirs_exec(&vpath)?;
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
            return self.read_range_from_map(
                &vpath,
                &entry.replica_blocks,
                entry.size,
                offset,
                target_end,
            );
        }

        self.read_range_from_chunks(&vpath, &entry.chunks, offset, (target_end - offset) as usize)
    }

    /// Reads a byte range `[offset, offset + len)` from an explicit slice of `FileChunk`s
    /// (used by both `read_range` and in-flight `SharedStreamWriter` reads).
    pub(crate) fn read_range_from_chunks(
        &self,
        vpath: &str,
        chunks: &[FileChunk],
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let total: u64 = chunks.iter().map(|c| c.size).sum();
        if offset >= total {
            return Ok(Vec::new());
        }
        let target_end = offset.saturating_add(len as u64).min(total);
        let mut out = Vec::with_capacity((target_end - offset) as usize);
        let mut cursor = 0u64;
        for chunk in chunks {
            let chunk_end = cursor + chunk.size;
            if chunk_end > offset && cursor < target_end {
                let rel_start = offset.saturating_sub(cursor);
                let rel_end = target_end.min(chunk_end) - cursor;
                let part = if chunk.ec.is_some() {
                    self.read_ec_range(vpath, chunk, rel_start, rel_end)?
                } else {
                    self.read_range_from_map(
                        vpath,
                        &chunk.replica_blocks,
                        chunk.size,
                        rel_start,
                        rel_end,
                    )?
                };
                out.extend_from_slice(&part);
            }
            cursor = chunk_end;
            if cursor >= target_end {
                break;
            }
        }
        Ok(out)
    }

    /// Zero-clone fast path for reading a byte range directly from one known disk/shard.
    fn read_range_from_single_disk(
        &self,
        vpath: &str,
        disk_id: &str,
        block_ids: &BlockExtents,
        object_size: u64,
        start: u64,
        end: u64,
    ) -> Result<Vec<u8>> {
        const MAX_BLOCKS_PER_REQ: usize = 256; // 1 MiB at 4 KiB blocks (keeps HTTP query URL small)
        let clamped_end = end.min(object_size);
        if start >= clamped_end {
            return Ok(Vec::new());
        }
        let Some(disk) = self.config.disk_by_id(disk_id) else {
            return Err(ZilogError::NoHealthyReplica(vpath.to_string()));
        };
        if disk.state != DiskState::Active {
            return Err(ZilogError::NoHealthyReplica(vpath.to_string()));
        }

        let block_size = self.config.block_size;
        let block_size_u64 = block_size as u64;
        let first_block = (start / block_size_u64) as usize;
        let last_block_excl = (clamped_end.div_ceil(block_size_u64)) as usize;
        let mut out = Vec::with_capacity((clamped_end - start) as usize);

        let mut b_cur = first_block;
        while b_cur < last_block_excl {
            let b_end = (b_cur + MAX_BLOCKS_PER_REQ).min(last_block_excl);
            if b_end > block_ids.len() {
                return Err(ZilogError::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!(
                        "block map truncated for '{vpath}' on disk '{disk_id}' ({} < {b_end})",
                        block_ids.len()
                    ),
                )));
            }
            let win_start_byte = b_cur as u64 * block_size_u64;
            let win_end_byte = (b_end as u64 * block_size_u64).min(clamped_end);
            let slice_read_len = win_end_byte - win_start_byte;
            let trim_start = start.saturating_sub(win_start_byte) as usize;
            let trim_end = slice_read_len as usize;

            let slice_ids = block_ids.slice_ids(b_cur, b_end);
            let bytes = if let Some(ep) = disk.endpoint() {
                crate::worker::remote_read_blocks(ep, &slice_ids, slice_read_len, block_size)?
            } else {
                read_blocks_from_disk(&disk.path, &slice_ids, slice_read_len, block_size)
                    .map_err(ZilogError::Io)?
            };
            if bytes.len() < trim_end {
                return Err(ZilogError::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!(
                        "short range read for '{vpath}' on disk '{disk_id}' ({} < {trim_end})",
                        bytes.len()
                    ),
                )));
            }
            out.extend_from_slice(&bytes[trim_start..trim_end]);
            b_cur = b_end;
        }

        Ok(out)
    }

    fn read_range_from_map(
        &self,
        vpath: &str,
        replica_blocks: &BTreeMap<String, BlockExtents>,
        object_size: u64,
        start: u64,
        end: u64,
    ) -> Result<Vec<u8>> {
        const MAX_BLOCKS_PER_REQ: usize = 256; // 1 MiB at 4 KiB blocks (keeps HTTP query URL small)
        let clamped_end = end.min(object_size);
        if start >= clamped_end {
            return Ok(Vec::new());
        }

        let block_size = self.config.block_size;
        let block_size_u64 = block_size as u64;
        let first_block = (start / block_size_u64) as usize;
        let last_block_excl = (clamped_end.div_ceil(block_size_u64)) as usize;
        let mut out = Vec::with_capacity((clamped_end - start) as usize);
        let mut last_err = None;

        let mut b_cur = first_block;
        while b_cur < last_block_excl {
            let b_end = (b_cur + MAX_BLOCKS_PER_REQ).min(last_block_excl);
            let win_start_byte = b_cur as u64 * block_size_u64;
            let win_end_byte = (b_end as u64 * block_size_u64).min(clamped_end);
            let slice_read_len = win_end_byte - win_start_byte;
            let trim_start = start.saturating_sub(win_start_byte) as usize;
            let trim_end = slice_read_len as usize;

            let mut fetched = false;
            for (disk_id, block_ids) in replica_blocks {
                let Some(disk) = self.config.disk_by_id(disk_id) else {
                    continue;
                };
                if disk.state != DiskState::Active {
                    continue;
                }
                if b_end > block_ids.len() {
                    last_err = Some(ZilogError::Io(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        format!(
                            "block map truncated for '{vpath}' on disk '{disk_id}' ({} < {b_end})",
                            block_ids.len()
                        ),
                    )));
                    continue;
                }
                let slice_ids = block_ids.slice_ids(b_cur, b_end);
                let read_res = if let Some(ep) = disk.endpoint() {
                    crate::worker::remote_read_blocks(ep, &slice_ids, slice_read_len, block_size)
                } else {
                    read_blocks_from_disk(&disk.path, &slice_ids, slice_read_len, block_size)
                        .map_err(ZilogError::Io)
                };

                match read_res {
                    Ok(bytes) if bytes.len() >= trim_end => {
                        out.extend_from_slice(&bytes[trim_start..trim_end]);
                        fetched = true;
                        break;
                    }
                    Ok(bytes) => {
                        last_err = Some(ZilogError::Io(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            format!(
                                "short range read for '{vpath}' on disk '{disk_id}' ({} < {trim_end})",
                                bytes.len()
                            ),
                        )));
                    }
                    Err(e) => {
                        last_err = Some(e);
                    }
                }
            }

            if !fetched {
                return Err(
                    last_err.unwrap_or_else(|| ZilogError::NoHealthyReplica(vpath.to_string()))
                );
            }
            b_cur = b_end;
        }

        Ok(out)
    }

    fn stream_replica_map_to_writer(
        &self,
        vpath: &str,
        replica_blocks: &BTreeMap<String, BlockExtents>,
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
            let expanded = block_ids.to_ids();
            if let Some(ep) = disk.endpoint() {
                match crate::worker::remote_read_blocks(ep, &expanded, expected_size, block_size) {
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
                &expanded,
                expected_size,
                block_size,
                expected_sha256,
            ) {
                Ok(true) => {
                    let mut bytes = Vec::with_capacity(expected_size as usize);
                    stream_blocks_to_writer(&disk.path, &expanded, expected_size, block_size, &mut bytes)?;
                    writer.write_all(&bytes)?;
                    writer.flush()?;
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


    pub(super) fn allocate_and_write_blocks(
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

    pub(super) fn free_entry_blocks(&mut self, entry: &FileEntry) {
        if entry.symlink_target.is_some() {
            return;
        }
        if let Some(hl_id) = entry.hardlink_id
            && self
                .metadata
                .files
                .values()
                .any(|other| other.virtual_path != entry.virtual_path && other.hardlink_id == Some(hl_id))
        {
            // Other hardlinks still reference these blocks; do not free them until the last link is removed.
            return;
        }
        for (disk_id, blocks) in &entry.replica_blocks {
            self.metadata
                .allocators
                .entry(disk_id.clone())
                .or_default()
                .free_extents(blocks);
        }
        for chunk in &entry.chunks {
            for (disk_id, blocks) in &chunk.replica_blocks {
                self.metadata
                    .allocators
                    .entry(disk_id.clone())
                    .or_default()
                    .free_extents(blocks);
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
            let part = if chunk.ec.is_some() {
                self.read_ec_chunk(&entry.virtual_path, chunk)?
            } else {
                self.read_verified_from_map(
                    &entry.virtual_path,
                    &chunk.replica_blocks,
                    chunk.size,
                    &chunk.sha256,
                    skip_disk_id,
                )?
            };
            out.extend_from_slice(&part);
        }
        Ok(out)
    }

    pub(super) fn read_verified_from_map(
        &self,
        vpath: &str,
        replica_blocks: &BTreeMap<String, BlockExtents>,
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

            let expanded = block_ids.to_ids();
            let read_res = if let Some(ep) = disk.endpoint() {
                crate::worker::remote_read_blocks(ep, &expanded, expected_size, block_size)
            } else {
                read_blocks_from_disk(&disk.path, &expanded, expected_size, block_size)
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


    /// Reclaims any orphaned block IDs (e.g. from a crash mid-write) not referenced by any file.
    pub(super) fn reclaim_orphan_blocks(&mut self) {
        if IN_FLIGHT_UPLOADS.load(std::sync::atomic::Ordering::Acquire) > 0 {
            return;
        }
        // Compute max block index per disk first so we can allocate compact bitmaps
        // (1 bit per block: 183M blocks = ~22 MiB & <150 ms instead of ~4 GiB HashSet & minutes).
        let mut max_used_per_disk: HashMap<String, u64> = HashMap::new();
        for (disk_id, alloc) in &self.metadata.allocators {
            max_used_per_disk.insert(disk_id.clone(), alloc.next_block);
        }
        for entry in self.metadata.files.values() {
            for (disk_id, blocks) in &entry.replica_blocks {
                if let Some(last) = blocks.iter().max() {
                    let mx = max_used_per_disk.entry(disk_id.clone()).or_insert(0);
                    if last + 1 > *mx {
                        *mx = last + 1;
                    }
                }
            }
            for chunk in &entry.chunks {
                for (disk_id, blocks) in &chunk.replica_blocks {
                    if let Some(last) = blocks.iter().max() {
                        let mx = max_used_per_disk.entry(disk_id.clone()).or_insert(0);
                        if last + 1 > *mx {
                            *mx = last + 1;
                        }
                    }
                }
            }
        }

        let mut used_bits: HashMap<String, Vec<u64>> = max_used_per_disk
            .iter()
            .map(|(id, &n)| (id.clone(), vec![0u64; (n as usize).div_ceil(64)]))
            .collect();

        let mark_used = |bits: &mut [u64], blk: u64| {
            let word = (blk >> 6) as usize;
            if word < bits.len() {
                bits[word] |= 1u64 << (blk & 63);
            }
        };

        for entry in self.metadata.files.values() {
            for (disk_id, blocks) in &entry.replica_blocks {
                if let Some(bits) = used_bits.get_mut(disk_id) {
                    for b in blocks.iter() {
                        mark_used(bits, b);
                    }
                }
            }
            for chunk in &entry.chunks {
                for (disk_id, blocks) in &chunk.replica_blocks {
                    if let Some(bits) = used_bits.get_mut(disk_id) {
                        for b in blocks.iter() {
                            mark_used(bits, b);
                        }
                    }
                }
            }
        }

        for (disk_id, alloc) in &mut self.metadata.allocators {
            let min_next = max_used_per_disk.get(disk_id).copied().unwrap_or(0);
            if alloc.next_block < min_next {
                alloc.next_block = min_next;
            }
            let Some(bits) = used_bits.get(disk_id) else {
                continue;
            };
            let is_used = |blk: u64| -> bool {
                let word = (blk >> 6) as usize;
                word < bits.len() && (bits[word] & (1u64 << (blk & 63))) != 0
            };

            // Rebuild free_blocks cleanly from the complement of `used_bits` in 0..alloc.next_block.
            // This both strips any mistakenly-freed live blocks AND reclaims all orphan blocks in O(N/64).
            let mut new_free: Vec<u64> = Vec::new();
            let total_blocks = alloc.next_block;
            for (w_idx, &word) in bits.iter().enumerate() {
                let base = (w_idx as u64) << 6;
                if base >= total_blocks {
                    break;
                }
                let mut inv = !word;
                let rem = total_blocks - base;
                if rem < 64 {
                    inv &= (1u64 << rem) - 1;
                }
                while inv != 0 {
                    let tz = inv.trailing_zeros() as u64;
                    new_free.push(base + tz);
                    inv &= inv - 1;
                }
            }
            let _ = is_used;
            alloc.free_blocks = new_free;
        }
    }
}

pub(crate) fn ensure_disk_for_config(disk: &DiskConfig) -> Result<()> {
    if let Some(ep) = disk.endpoint() {
        crate::worker::remote_health(ep).map_err(ZilogError::RemoteError)?;
        Ok(())
    } else {
        ensure_disk_layout(&disk.path)
    }
}

pub(crate) fn ensure_disk_layout(disk_path: &Path) -> Result<()> {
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

/// Coalesces contiguous `block_ids` into large sequential writes instead of 4KB per-block syscalls.
pub(crate) fn write_contiguous_blocks(
    file: &mut File,
    block_ids: &[u64],
    data: &[u8],
    block_size: usize,
) -> std::io::Result<()> {
    let mut i = 0;
    let mut pad_buf = vec![0u8; block_size];
    while i < block_ids.len() {
        let start_blk = block_ids[i];
        let mut run_len = 1usize;
        while i + run_len < block_ids.len()
            && block_ids[i + run_len] == start_blk + run_len as u64
        {
            run_len += 1;
        }

        let offset = start_blk * block_size as u64;
        file.seek(SeekFrom::Start(offset))?;

        let data_start = i * block_size;
        let full_blocks_end = (i + run_len) * block_size;
        if full_blocks_end <= data.len() {
            file.write_all(&data[data_start..full_blocks_end])?;
        } else {
            let full_end_idx = if data.len() > data_start {
                ((data.len() - data_start) / block_size) * block_size + data_start
            } else {
                data_start
            };
            if full_end_idx > data_start {
                file.write_all(&data[data_start..full_end_idx])?;
            }
            let written_blocks = (full_end_idx - data_start) / block_size;
            for b in written_blocks..run_len {
                let b_start = (i + b) * block_size;
                let b_end = (b_start + block_size).min(data.len());
                let slice = if b_start < data.len() {
                    &data[b_start..b_end]
                } else {
                    &[]
                };
                pad_buf.fill(0);
                pad_buf[..slice.len()].copy_from_slice(slice);
                file.write_all(&pad_buf)?;
            }
        }
        i += run_len;
    }
    Ok(())
}

pub(crate) fn write_blocks_to_disk(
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

    write_contiguous_blocks(&mut file, block_ids, data, block_size)?;
    if data.len() >= 16 * 1024 * 1024 {
        file.sync_data()?;
    } else {
        file.flush()?;
    }
    Ok(())
}

pub(crate) fn read_blocks_from_disk(
    disk_path: &Path,
    block_ids: &[u64],
    total_size: u64,
    block_size: usize,
) -> std::io::Result<Vec<u8>> {
    let blk_path = disk_path.join(BLOCK_FILE);
    let mut file = OpenOptions::new().read(true).open(&blk_path)?;
    let total_bytes = block_ids.len().saturating_mul(block_size);
    let mut out = vec![0u8; total_bytes];
    let mut i = 0usize;

    // Coalesce contiguous block runs into large sequential reads instead of 4 KiB per-block syscalls.
    while i < block_ids.len() {
        let start_blk = block_ids[i];
        let mut run_len = 1usize;
        while i + run_len < block_ids.len()
            && block_ids[i + run_len] == start_blk + run_len as u64
        {
            run_len += 1;
        }
        let offset = start_blk * block_size as u64;
        let byte_start = i * block_size;
        let byte_end = byte_start + run_len * block_size;
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut out[byte_start..byte_end])?;
        i += run_len;
    }

    out.truncate(total_size as usize);
    Ok(out)
}

pub(crate) fn verify_blocks_streaming(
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

pub(crate) fn stream_blocks_to_writer(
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

pub(crate) fn verify_blocks_on_disk(
    disk_path: &Path,
    block_ids: &[u64],
    total_size: u64,
    block_size: usize,
    expected_sha256: &str,
) -> bool {
    verify_blocks_streaming(disk_path, block_ids, total_size, block_size, expected_sha256)
        .unwrap_or(false)
}


pub(crate) fn compute_sha256(data: &[u8]) -> String {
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

/// Lock-free chunk-by-chunk streaming writer directly to ZilogFs disks/workers without
/// staging the full file on local disk.
///
/// Each `write_chunk` call encodes (EC or replication) and transfers blocks to disks/workers
/// without holding the cluster metadata lock, so concurrent reads (`ls`, `stat`, `read`)
/// remain fast. Uncommitted chunks are automatically rolled back on `Drop`.
pub struct SharedStreamWriter {
    cfg: PathBuf,
    vpath: String,
    block_size: usize,
    batch_bytes: usize,
    min_replication: usize,
    target_count: usize,
    ec_data_shards: usize,
    ec_parity_shards: usize,
    ec_min_size_mb: usize,
    disk_avail: HashMap<String, Option<u64>>,
    extra_load: HashMap<String, usize>,
    whole_hasher: Sha256,
    chunks: Vec<FileChunk>,
    total_written: u64,
    committed: bool,
}

impl SharedStreamWriter {
    pub fn begin(cfg: &Path, virtual_path: &str) -> Result<Self> {
        let vpath = normalize_virtual_path(virtual_path)?;
        let (
            active_disks,
            block_size,
            min_replication,
            replication_factor,
            batch_mb,
            ec_data_shards,
            ec_parity_shards,
            ec_min_size_mb,
        ) = ZilogFs::with_cached_readonly(cfg, |zfs| {
            let active: Vec<DiskConfig> =
                zfs.config.active_disks().into_iter().cloned().collect();
            if active.len() < zfs.config.min_replication {
                return Err(ZilogError::InvalidReplication {
                    requested: active.len(),
                    min: zfs.config.min_replication,
                });
            }
            if let Some(old) = zfs.metadata.files.get(&vpath) {
                check_posix_perm(old.uid, old.gid, old.mode, true, &vpath)?;
            }
            Ok((
                active,
                zfs.config.block_size,
                zfs.config.min_replication,
                zfs.config.replication_factor,
                zfs.config.batch_size_mb,
                zfs.config.ec_data_shards,
                zfs.config.ec_parity_shards,
                zfs.config.ec_min_size_mb,
            ))
        })?;

        let target_count = replication_factor.min(active_disks.len());
        let mut disk_avail: HashMap<String, Option<u64>> = HashMap::with_capacity(active_disks.len());
        let mut uncached: Vec<DiskConfig> = Vec::new();
        for d in &active_disks {
            if let Some(ep) = d.endpoint() {
                if let Some(avail) = peek_cached_remote_health(ep) {
                    disk_avail.insert(d.id.clone(), avail);
                } else {
                    uncached.push(d.clone());
                }
            } else if ensure_disk_layout(&d.path).is_ok() {
                let (_, avail) = stat_fs_bytes(&d.path);
                disk_avail.insert(d.id.clone(), avail);
            }
        }
        if !uncached.is_empty() {
            let probed: HashMap<String, Option<u64>> = std::thread::scope(|s| {
                let handles: Vec<_> = uncached
                    .into_iter()
                    .map(|d| {
                        s.spawn(move || {
                            d.endpoint()
                                .and_then(cached_remote_health)
                                .map(|avail| (d.id, avail))
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .filter_map(|h| h.join().ok().flatten())
                    .collect()
            });
            disk_avail.extend(probed);
        }
        if disk_avail.len() < min_replication {
            return Err(ZilogError::InvalidReplication {
                requested: disk_avail.len(),
                min: min_replication,
            });
        }

        let batch_blocks = ((batch_mb.max(1) * 1024 * 1024) / block_size).max(1);
        let batch_bytes = batch_blocks * block_size;

        IN_FLIGHT_UPLOADS.fetch_add(1, std::sync::atomic::Ordering::AcqRel);

        Ok(Self {
            cfg: cfg.to_path_buf(),
            vpath,
            block_size,
            batch_bytes,
            min_replication,
            target_count,
            ec_data_shards,
            ec_parity_shards,
            ec_min_size_mb,
            disk_avail,
            extra_load: HashMap::new(),
            whole_hasher: Sha256::new(),
            chunks: Vec::new(),
            total_written: 0,
            committed: false,
        })
    }

    pub fn chunk_bytes(&self) -> usize {
        self.batch_bytes
    }

    pub fn total_written(&self) -> u64 {
        self.total_written
    }

    pub fn write_chunk(&mut self, payload: &[u8]) -> Result<()> {
        if payload.is_empty() {
            return Ok(());
        }
        let filled = payload.len();
        let block_size = self.block_size;
        let actual_blocks = filled.div_ceil(block_size);
        let padded_bytes = (actual_blocks * block_size) as u64;
        let chunk_idx = self.chunks.len();

        let write_one = |disk: &DiskConfig, block_ids: &[u64], data: &[u8]| -> bool {
            if let Some(ep) = disk.endpoint() {
                crate::worker::remote_write_blocks(ep, block_ids, data, block_size).is_ok()
            } else {
                write_blocks_to_disk(&disk.path, block_ids, data, block_size).is_ok()
            }
        };

        let chunk_sha = compute_sha256(payload);

        let mut eligible: Vec<String> = self
            .disk_avail
            .iter()
            .filter(|(_, a)| a.map(|a| a >= padded_bytes + 65536).unwrap_or(true))
            .map(|(id, _)| id.clone())
            .collect();
        if eligible.is_empty() {
            eligible = self.disk_avail.keys().cloned().collect();
        }

        // Hybrid Erasure Coding for large chunks (>= ec_min_size_mb).
        if self.ec_data_shards > 0
            && self.ec_parity_shards > 0
            && (filled as u64) >= (self.ec_min_size_mb as u64).saturating_mul(1024 * 1024)
            && eligible.len() >= self.ec_data_shards + self.ec_parity_shards
        {
            let total_shards = self.ec_data_shards + self.ec_parity_shards;
            if let Ok((stripe, shards)) = crate::ec::encode_stripe(
                payload,
                self.ec_data_shards,
                self.ec_parity_shards,
                block_size,
            ) {
                let shard_blocks = stripe.shard_size.div_ceil(block_size);
                let shard_bytes = (shard_blocks * block_size) as u64;
                let planned_ec: Vec<(usize, String, DiskConfig, Vec<u64>)> = {
                    let _lock = ZilogFs::lock_cluster(&self.cfg)?;
                    ZilogFs::with_cached_mut(&self.cfg, |zfs| {
                        let chosen = zfs.select_target_disks_with_load(
                            &eligible,
                            &[],
                            total_shards,
                            &self.extra_load,
                        );
                        if chosen.len() < total_shards {
                            return Ok(Vec::new());
                        }
                        let mut out = Vec::with_capacity(total_shards);
                        for (s_idx, disk_id) in chosen.into_iter().enumerate() {
                            let disk = zfs.config.disk_by_id(&disk_id).unwrap().clone();
                            let ids = zfs
                                .metadata
                                .allocators
                                .entry(disk_id.clone())
                                .or_default()
                                .allocate(shard_blocks);
                            out.push((s_idx, disk_id, disk, ids));
                        }
                        Ok(out)
                    })?
                };
                if planned_ec.len() == total_shards {
                    let ec_res: Vec<(usize, String, Vec<u64>, bool)> =
                        std::thread::scope(|s| {
                            let w = &write_one;
                            let hs: Vec<_> = planned_ec
                                .into_iter()
                                .map(|(s_idx, disk_id, disk, ids)| {
                                    let shard_ref = &shards[s_idx];
                                    s.spawn(move || {
                                        let ok = w(&disk, &ids, shard_ref);
                                        (s_idx, disk_id, ids, ok)
                                    })
                                })
                                .collect();
                            hs.into_iter().map(|h| h.join().unwrap()).collect()
                        });
                    if ec_res.iter().all(|(_, _, _, ok)| *ok) {
                        let mut rb = BTreeMap::new();
                        let mut idx_map = BTreeMap::new();
                        for (s_idx, disk_id, ids, _) in ec_res {
                            *self.extra_load.entry(disk_id.clone()).or_insert(0) += shard_blocks;
                            if let Some(Some(avail)) = self.disk_avail.get_mut(&disk_id) {
                                *avail = avail.saturating_sub(shard_bytes);
                            }
                            rb.insert(disk_id.clone(), BlockExtents::from(ids));
                            idx_map.insert(disk_id, s_idx);
                        }
                        self.whole_hasher.update(payload);
                        self.chunks.push(FileChunk {
                            index: chunk_idx,
                            size: filled as u64,
                            sha256: chunk_sha,
                            replica_blocks: rb,
                            ec: Some(stripe),
                            ec_shard_index: idx_map,
                        });
                        self.total_written += filled as u64;
                        return Ok(());
                    }
                    // Roll back failed EC shard allocations and fall through to replication.
                    let _lock = ZilogFs::lock_cluster(&self.cfg)?;
                    ZilogFs::with_cached_mut(&self.cfg, |zfs| {
                        for (_, did, ids, _) in &ec_res {
                            zfs.metadata
                                .allocators
                                .entry(did.clone())
                                .or_default()
                                .free(ids);
                        }
                        Ok(())
                    })?;
                }
            }
        }

        // Replication path: short cluster lock to allocate block IDs, then lock-free I/O.
        let planned: Vec<(String, DiskConfig, Vec<u64>)> = {
            let _lock = ZilogFs::lock_cluster(&self.cfg)?;
            ZilogFs::with_cached_mut(&self.cfg, |zfs| {
                let chosen = zfs.select_target_disks_with_load(
                    &eligible,
                    &[],
                    self.target_count,
                    &self.extra_load,
                );
                let mut planned = Vec::with_capacity(chosen.len());
                for disk_id in chosen {
                    let disk = zfs.config.disk_by_id(&disk_id).unwrap().clone();
                    let ids = zfs
                        .metadata
                        .allocators
                        .entry(disk_id.clone())
                        .or_default()
                        .allocate(actual_blocks);
                    planned.push((disk_id, disk, ids));
                }
                Ok(planned)
            })?
        };

        let write_results: Vec<(String, Vec<u64>, bool)> = if planned.len() <= 1 {
            planned
                .into_iter()
                .map(|(id, d, b)| {
                    let ok = write_one(&d, &b, payload);
                    (id, b, ok)
                })
                .collect()
        } else {
            std::thread::scope(|s| {
                let w = &write_one;
                let hs: Vec<_> = planned
                    .into_iter()
                    .map(|(id, d, b)| {
                        s.spawn(move || {
                            let ok = w(&d, &b, payload);
                            (id, b, ok)
                        })
                    })
                    .collect();
                hs.into_iter().map(|h| h.join().unwrap()).collect()
            })
        };

        let mut chunk_reps = BTreeMap::new();
        let mut failed: Vec<(String, Vec<u64>)> = Vec::new();
        for (disk_id, block_ids, ok) in write_results {
            if ok {
                *self.extra_load.entry(disk_id.clone()).or_insert(0) += actual_blocks;
                if let Some(Some(avail)) = self.disk_avail.get_mut(&disk_id) {
                    *avail = avail.saturating_sub(padded_bytes);
                }
                chunk_reps.insert(disk_id, block_ids);
            } else {
                self.disk_avail.remove(&disk_id);
                failed.push((disk_id, block_ids));
            }
        }
        if !failed.is_empty() {
            let _lock = ZilogFs::lock_cluster(&self.cfg)?;
            ZilogFs::with_cached_mut(&self.cfg, |zfs| {
                for (did, ids) in &failed {
                    zfs.metadata
                        .allocators
                        .entry(did.clone())
                        .or_default()
                        .free(ids);
                }
                Ok(())
            })?;
        }

        while chunk_reps.len() < self.target_count {
            let already: Vec<String> = chunk_reps.keys().cloned().collect();
            let pool: Vec<String> = self
                .disk_avail
                .iter()
                .filter(|(id, a)| {
                    !already.contains(id)
                        && a.map(|a| a >= padded_bytes + 65536).unwrap_or(true)
                })
                .map(|(id, _)| id.clone())
                .collect();
            if pool.is_empty() {
                break;
            }
            let picked: Option<(String, DiskConfig, Vec<u64>)> = {
                let _lock = ZilogFs::lock_cluster(&self.cfg)?;
                ZilogFs::with_cached_mut(&self.cfg, |zfs| {
                    let Some(rep) = zfs
                        .select_target_disks_with_load(&pool, &already, 1, &self.extra_load)
                        .into_iter()
                        .next()
                    else {
                        return Ok(None);
                    };
                    let disk = zfs.config.disk_by_id(&rep).unwrap().clone();
                    let ids = zfs
                        .metadata
                        .allocators
                        .entry(rep.clone())
                        .or_default()
                        .allocate(actual_blocks);
                    Ok(Some((rep, disk, ids)))
                })?
            };
            let Some((rep_id, disk, ids)) = picked else {
                break;
            };
            if write_one(&disk, &ids, payload) {
                *self.extra_load.entry(rep_id.clone()).or_insert(0) += actual_blocks;
                if let Some(Some(avail)) = self.disk_avail.get_mut(&rep_id) {
                    *avail = avail.saturating_sub(padded_bytes);
                }
                chunk_reps.insert(rep_id, ids);
            } else {
                self.disk_avail.remove(&rep_id);
                let _lock = ZilogFs::lock_cluster(&self.cfg)?;
                ZilogFs::with_cached_mut(&self.cfg, |zfs| {
                    zfs.metadata
                        .allocators
                        .entry(rep_id.clone())
                        .or_default()
                        .free(&ids);
                    Ok(())
                })?;
            }
        }

        if chunk_reps.len() < self.min_replication {
            let extra: Vec<(String, Vec<u64>)> = chunk_reps.into_iter().collect();
            let _lock = ZilogFs::lock_cluster(&self.cfg)?;
            let _ = ZilogFs::with_cached_mut(&self.cfg, |zfs| {
                for (did, ids) in &extra {
                    zfs.metadata
                        .allocators
                        .entry(did.clone())
                        .or_default()
                        .free(ids);
                }
                Ok(())
            });
            return Err(ZilogError::InvalidReplication {
                requested: extra.len(),
                min: self.min_replication,
            });
        }

        self.whole_hasher.update(payload);
        self.chunks.push(FileChunk {
            index: chunk_idx,
            size: filled as u64,
            sha256: chunk_sha,
            replica_blocks: chunk_reps
                .into_iter()
                .map(|(k, v)| (k, BlockExtents::from(v)))
                .collect(),
            ec: None,
            ec_shard_index: BTreeMap::new(),
        });
        self.total_written += filled as u64;
        Ok(())
    }

    pub fn read_uploaded_range(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        if self.chunks.is_empty() || len == 0 || offset >= self.total_written {
            return Ok(Vec::new());
        }
        ZilogFs::with_cached_readonly(&self.cfg, |zfs| {
            zfs.read_range_from_chunks(&self.vpath, &self.chunks, offset, len)
        })
    }

    pub fn spill_to_writer(&self, writer: &mut dyn Write) -> Result<u64> {
        if self.chunks.is_empty() {
            return Ok(0);
        }
        ZilogFs::with_cached_readonly(&self.cfg, |zfs| {
            for chunk in &self.chunks {
                if chunk.ec.is_some() {
                    let data = zfs.read_ec_chunk(&self.vpath, chunk)?;
                    writer.write_all(&data)?;
                } else {
                    zfs.stream_replica_map_to_writer(
                        &self.vpath,
                        &chunk.replica_blocks,
                        chunk.size,
                        &chunk.sha256,
                        writer,
                    )?;
                }
            }
            Ok(self.total_written)
        })
    }

    pub fn commit(
        mut self,
        final_virtual_path: &str,
        uid: u32,
        gid: u32,
        mode: u32,
    ) -> Result<FileEntry> {
        let vpath = normalize_virtual_path(final_virtual_path)?;
        let digest = self.whole_hasher.clone().finalize();
        let mut sha256 = String::with_capacity(digest.len() * 2);
        for byte in digest {
            use std::fmt::Write as _;
            let _ = write!(&mut sha256, "{:02x}", byte);
        }

        let file_size = self.total_written;
        let _lock = ZilogFs::lock_cluster(&self.cfg)?;
        let entry = ZilogFs::with_cached_mut(&self.cfg, |zfs| {
            let old = zfs.metadata.files.get(&vpath).cloned();
            if let Some(o) = &old {
                check_posix_perm(o.uid, o.gid, o.mode, true, &vpath)?;
                zfs.free_entry_blocks(o);
            }
            let chunks = std::mem::take(&mut self.chunks);
            let entry = FileEntry {
                virtual_path: vpath.clone(),
                size: file_size,
                sha256,
                version: old.as_ref().map(|e| e.version + 1).unwrap_or(1),
                uid,
                gid,
                mode,
                replica_blocks: BTreeMap::new(),
                chunks,
                hardlink_id: None,
                symlink_target: None,
            };
            zfs.metadata.files.insert(vpath.clone(), entry.clone());
            zfs.ensure_parent_dirs(&vpath);
            zfs.save_file_and_sync_peers(&vpath, true)?;
            Ok(entry)
        })?;
        self.committed = true;
        Ok(entry)
    }
}

impl Drop for SharedStreamWriter {
    fn drop(&mut self) {
        IN_FLIGHT_UPLOADS.fetch_sub(1, std::sync::atomic::Ordering::Release);
        if !self.committed && !self.chunks.is_empty() {
            let chunks = std::mem::take(&mut self.chunks);
            if let Ok(_lock) = ZilogFs::lock_cluster(&self.cfg) {
                let _ = ZilogFs::with_cached_mut(&self.cfg, |zfs| {
                    for c in &chunks {
                        for (did, blks) in &c.replica_blocks {
                            zfs.metadata
                                .allocators
                                .entry(did.clone())
                                .or_default()
                                .free_extents(blks);
                        }
                    }
                    Ok(())
                });
            }
        }
    }
}
