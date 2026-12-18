use super::io::{compute_sha256, ensure_disk_for_config, verify_blocks_on_disk};
use super::peer::append_sync_log;
use super::{BLOCK_FILE, ClusterStatus, DecomReport, DiskUsage, RebalanceReport, SyncReport, ZilogFs};
use crate::config::{DiskConfig, DiskState};
use crate::error::{Result, ZilogError};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

impl ZilogFs {
    /// Returns true if any non-empty file has at least 1 active replica but fewer than target replication.
    pub fn has_repairable_under_replicated(&self) -> bool {
        let active_set: HashSet<&str> = self
            .config
            .active_disks()
            .into_iter()
            .map(|d| d.id.as_str())
            .collect();
        let target = self.config.replication_factor.min(active_set.len());
        if target <= 1 {
            return false;
        }
        self.metadata.files.values().any(|entry| {
            if entry.size == 0 {
                return false;
            }
            if entry.chunks.is_empty() {
                let n = entry
                    .replica_blocks
                    .keys()
                    .filter(|id| active_set.contains(id.as_str()))
                    .count();
                n >= 1 && n < target
            } else {
                entry.chunks.iter().any(|c| {
                    let n = c
                        .replica_blocks
                        .keys()
                        .filter(|id| active_set.contains(id.as_str()))
                        .count();
                    n >= 1 && n < target
                })
            }
        })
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
        let disk_blk_lens: HashMap<&str, Option<u64>> = std::thread::scope(|s| {
            let handles: Vec<_> = active_disks
                .iter()
                .map(|d| {
                    s.spawn(move || {
                        let len = if let Some(ep) = d.endpoint() {
                            crate::worker::remote_health(ep)
                                .ok()
                                .map(|st| st.blk_bytes)
                        } else if d.path.join(BLOCK_FILE).exists() {
                            fs::metadata(d.path.join(BLOCK_FILE))
                                .ok()
                                .map(|m| m.len())
                        } else {
                            None
                        };
                        (d.id.as_str(), len)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        let mut under_replicated_files = 0usize;
        let mut missing_files = 0usize;

        for entry in self.metadata.files.values() {
            if entry.size == 0 {
                continue;
            }
            let healthy_count_for = |rep_map: &BTreeMap<String, Vec<u64>>| {
                rep_map
                    .iter()
                    .filter(|(id, blocks)| {
                        let Some(Some(blk_len)) = disk_blk_lens.get(id.as_str()) else {
                            return false;
                        };
                        blocks
                            .iter()
                            .all(|&b| (b + 1) * block_size <= *blk_len)
                    })
                    .count()
            };
            let min_healthy = if entry.chunks.is_empty() {
                healthy_count_for(&entry.replica_blocks)
            } else {
                entry
                    .chunks
                    .iter()
                    .map(|c| healthy_count_for(&c.replica_blocks))
                    .min()
                    .unwrap_or(0)
            };
            if min_healthy == 0 {
                missing_files += 1;
            } else if min_healthy < self.config.replication_factor {
                under_replicated_files += 1;
            }
        }

        ClusterStatus {
            replication_factor: self.config.replication_factor,
            min_replication: self.config.min_replication,
            block_size: self.config.block_size,
            total_disks: self.config.disks.len(),
            active_disks,
            decommissioned_disks,
            total_files: self.metadata.files.len(),
            under_replicated_files,
            missing_files,
        }
    }

    /// Returns actual on-disk (`zilog.blk`, `zilog.meta`) and underlying filesystem sizes per disk.
    pub fn disk_usage(&self) -> Vec<DiskUsage> {
        std::thread::scope(|s| {
            let handles: Vec<_> = self
                .config
                .disks
                .iter()
                .map(|d| {
                    s.spawn(move || {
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
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        })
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

        // Pre-check: estimate bytes that must be migrated off `target_disk_id` and verify
        // remaining active disks (respecting cross-host anti-affinity) have enough free space
        // BEFORE writing any blocks.
        let target_host = self.config.disks[idx].host_key();
        let remaining_hosts: HashSet<String> = remaining_active_ids
            .iter()
            .filter_map(|id| self.config.disk_by_id(id).map(|d| d.host_key()))
            .collect();
        let other_hosts_count = remaining_hosts.iter().filter(|h| *h != &target_host).count();
        // Only force same-host placement when there is at most 1 other host in the cluster
        // (e.g. a 2-node cluster where the other host already holds the surviving replica).
        let must_stay_on_target_host = other_hosts_count == 1;

        let mut bytes_to_migrate = 0u64;
        let mut bytes_same_host_needed = 0u64;
        for entry in self.metadata.files.values() {
            if entry.chunks.is_empty() {
                if !entry.replica_blocks.contains_key(&target_disk_id) {
                    continue;
                }
                let kept_ids: Vec<&String> = entry
                    .replica_blocks
                    .keys()
                    .filter(|id| *id != &target_disk_id && remaining_set.contains(*id))
                    .collect();
                if kept_ids.len() < desired_replicas {
                    let needed = (desired_replicas - kept_ids.len()) as u64;
                    let padded = entry.size.div_ceil(block_size as u64) * block_size as u64;
                    bytes_to_migrate += padded * needed;
                    let other_on_diff_host = kept_ids.iter().any(|id| {
                        self.config
                            .disk_by_id(id)
                            .is_some_and(|d| d.host_key() != target_host)
                    });
                    if must_stay_on_target_host && other_on_diff_host {
                        bytes_same_host_needed += padded;
                    }
                }
            } else {
                for chunk in &entry.chunks {
                    if !chunk.replica_blocks.contains_key(&target_disk_id) {
                        continue;
                    }
                    let kept_ids: Vec<&String> = chunk
                        .replica_blocks
                        .keys()
                        .filter(|id| *id != &target_disk_id && remaining_set.contains(*id))
                        .collect();
                    if kept_ids.len() < desired_replicas {
                        let needed = (desired_replicas - kept_ids.len()) as u64;
                        let padded = chunk.size.div_ceil(block_size as u64) * block_size as u64;
                        bytes_to_migrate += padded * needed;
                        let other_on_diff_host = kept_ids.iter().any(|id| {
                            self.config
                                .disk_by_id(id)
                                .is_some_and(|d| d.host_key() != target_host)
                        });
                        if must_stay_on_target_host && other_on_diff_host {
                            bytes_same_host_needed += padded;
                        }
                    }
                }
            }
        }

        if bytes_to_migrate > 0 {
            let mut total_avail = 0u64;
            let mut same_host_avail = 0u64;
            let mut same_host_disk_count = 0usize;
            for rid in &remaining_active_ids {
                if let Some(d) = self.config.disk_by_id(rid) {
                    let avail = if let Some(ep) = d.endpoint() {
                        crate::worker::remote_health(ep)
                            .ok()
                            .and_then(|s| s.fs_avail)
                            .unwrap_or(0)
                    } else {
                        stat_fs_bytes(&d.path).1.unwrap_or(0)
                    };
                    total_avail += avail;
                    if d.host_key() == target_host {
                        same_host_avail += avail;
                        same_host_disk_count += 1;
                    }
                }
            }
            let headroom = (bytes_to_migrate / 20).min(64 * 1024 * 1024);
            if must_stay_on_target_host && bytes_same_host_needed > 0 && same_host_disk_count > 0 {
                let req_same = bytes_same_host_needed + headroom;
                if same_host_avail < req_same {
                    eprintln!(
                        "WARNING: Cannot safely decommission '{}' on host '{}':",
                        target_disk_id, target_host
                    );
                    eprintln!(
                        "  - Data to migrate on same host (cross-host replication): {}",
                        super::display::format_bytes(bytes_same_host_needed)
                    );
                    eprintln!(
                        "  - Available space on {} remaining disk(s) on '{}': {}",
                        same_host_disk_count,
                        target_host,
                        super::display::format_bytes(same_host_avail)
                    );
                    eprintln!(
                        "  - Action required: add a new disk to host '{}' first (or free space) before running `zilog-fs decom {}`.",
                        target_host, target_disk_id
                    );
                    return Err(ZilogError::InsufficientSpace(format!(
                        "need {} free on remaining disk(s) of host '{}', only {} available; add a new disk before decommissioning '{}'",
                        super::display::format_bytes(req_same),
                        target_host,
                        super::display::format_bytes(same_host_avail),
                        target_disk_id
                    )));
                }
            }
            let req_total = bytes_to_migrate + headroom;
            if total_avail < req_total {
                eprintln!(
                    "WARNING: Cannot safely decommission '{}': need {} free across remaining active disks, only {} available. Add a new disk first.",
                    target_disk_id,
                    super::display::format_bytes(req_total),
                    super::display::format_bytes(total_avail)
                );
                return Err(ZilogError::InsufficientSpace(format!(
                    "need {} free across remaining active disks, only {} available; add a new disk before decommissioning '{}'",
                    super::display::format_bytes(req_total),
                    super::display::format_bytes(total_avail),
                    target_disk_id
                )));
            }
        }

        let mut files_migrated = 0usize;
        let mut allocated_during_decom: Vec<(String, Vec<u64>)> = Vec::new();
        let vpaths: Vec<String> = self.metadata.files.keys().cloned().collect();

        let migrate_res: Result<()> = (|| {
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
                        match self.read_verified_from_map(
                            &entry.virtual_path,
                            &entry.replica_blocks,
                            entry.size,
                            &entry.sha256,
                            None,
                        ) {
                            Ok(data) => {
                                let needed = desired_replicas - kept.len();
                                let already_on: Vec<String> = kept.keys().cloned().collect();
                                let already_hosts: HashSet<String> = already_on
                                    .iter()
                                    .filter_map(|id| self.config.disk_by_id(id).map(|d| d.host_key()))
                                    .collect();
                                // Prefer migrating to another host in the cluster that does not yet
                                // hold a replica; only fall back to local disks on `target_host`
                                // when no other eligible host exists.
                                let remote_host_pool: Vec<String> = remaining_active_ids
                                    .iter()
                                    .filter(|id| {
                                        self.config.disk_by_id(id).is_some_and(|d| {
                                            let hk = d.host_key();
                                            hk != target_host && !already_hosts.contains(&hk)
                                        })
                                    })
                                    .cloned()
                                    .collect();
                                let mut candidates = if !remote_host_pool.is_empty() {
                                    self.select_target_disks_from(&remote_host_pool, &already_on, needed)
                                } else {
                                    Vec::new()
                                };
                                if candidates.len() < needed {
                                    let mut excl = already_on.clone();
                                    excl.extend(candidates.iter().cloned());
                                    let more = self.select_target_disks_from(
                                        &remaining_active_ids,
                                        &excl,
                                        needed - candidates.len(),
                                    );
                                    candidates.extend(more);
                                }
                                for cand_id in candidates {
                                    let cand_disk = self.config.disk_by_id(&cand_id).unwrap().clone();
                                    let block_ids = self.allocate_and_write_blocks(
                                        &cand_id, &cand_disk, &data, block_size,
                                    )?;
                                    allocated_during_decom.push((cand_id.clone(), block_ids.clone()));
                                    kept.insert(cand_id, block_ids);
                                    files_migrated += 1;
                                }
                            }
                            Err(e) => {
                                eprintln!(
                                    "Warning: skipping unrecoverable file '{}' during decom of '{}': {}",
                                    entry.virtual_path, target_disk_id, e
                                );
                            }
                        }
                    }
                    if kept.len() < self.config.min_replication && !kept.is_empty() {
                        return Err(ZilogError::CannotDecommissionBelowMin {
                            disk_id: target_disk_id.clone(),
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
                            match self.read_verified_from_map(
                                &entry.virtual_path,
                                &chunk.replica_blocks,
                                chunk.size,
                                &chunk.sha256,
                                None,
                            ) {
                                Ok(data) => {
                                    let needed = desired_replicas - kept.len();
                                    let already_on: Vec<String> = kept.keys().cloned().collect();
                                    let already_hosts: HashSet<String> = already_on
                                        .iter()
                                        .filter_map(|id| {
                                            self.config.disk_by_id(id).map(|d| d.host_key())
                                        })
                                        .collect();
                                    let remote_host_pool: Vec<String> = remaining_active_ids
                                        .iter()
                                        .filter(|id| {
                                            self.config.disk_by_id(id).is_some_and(|d| {
                                                let hk = d.host_key();
                                                hk != target_host && !already_hosts.contains(&hk)
                                            })
                                        })
                                        .cloned()
                                        .collect();
                                    let mut candidates = if !remote_host_pool.is_empty() {
                                        self.select_target_disks_from(
                                            &remote_host_pool,
                                            &already_on,
                                            needed,
                                        )
                                    } else {
                                        Vec::new()
                                    };
                                    if candidates.len() < needed {
                                        let mut excl = already_on.clone();
                                        excl.extend(candidates.iter().cloned());
                                        let more = self.select_target_disks_from(
                                            &remaining_active_ids,
                                            &excl,
                                            needed - candidates.len(),
                                        );
                                        candidates.extend(more);
                                    }
                                    for cand_id in candidates {
                                        let cand_disk =
                                            self.config.disk_by_id(&cand_id).unwrap().clone();
                                        let block_ids = self.allocate_and_write_blocks(
                                            &cand_id, &cand_disk, &data, block_size,
                                        )?;
                                        allocated_during_decom
                                            .push((cand_id.clone(), block_ids.clone()));
                                        kept.insert(cand_id, block_ids);
                                        files_migrated += 1;
                                    }
                                }
                                Err(e) => {
                                    eprintln!(
                                        "Warning: skipping unrecoverable chunk {} of '{}' during decom of '{}': {}",
                                        chunk.index, entry.virtual_path, target_disk_id, e
                                    );
                                }
                            }
                        }
                        if kept.len() < self.config.min_replication && !kept.is_empty() {
                            return Err(ZilogError::CannotDecommissionBelowMin {
                                disk_id: target_disk_id.clone(),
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
            Ok(())
        })();

        if let Err(e) = migrate_res {
            // Roll back any partially allocated blocks and truncate zilog.blk back to pre-decom size.
            if !allocated_during_decom.is_empty() {
                eprintln!(
                    "Decommission failed ({}); rolling back {} partially migrated block group(s)...",
                    e,
                    allocated_during_decom.len()
                );
                for (did, blks) in allocated_during_decom {
                    self.metadata
                        .allocators
                        .entry(did)
                        .or_default()
                        .free(&blks);
                }
                self.compact_all_active_disks();
            }
            return Err(e);
        }

        self.metadata.allocators.remove(&target_disk_id);
        self.config.disks[idx].state = DiskState::Decommissioned;
        self.config.save(&self.config_path)?;

        self.save_and_sync_peers()?;

        // Clean zilog.blk on the decommissioned disk now that all healthy replicas are safely migrated.
        let target_disk = self.config.disks[idx].clone();
        if let Some(ep) = target_disk.endpoint() {
            let _ = crate::worker::remote_truncate(ep, 0);
        } else {
            let blk_path = target_disk.path.join(BLOCK_FILE);
            if let Ok(f) = OpenOptions::new().write(true).open(&blk_path) {
                let _ = f.set_len(0);
            }
        }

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
        self.sync_under_replicated()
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
        self.sync_internal(false)
    }

    /// Fast background scrub: only checks and repairs files currently below target replication.
    pub fn sync_under_replicated(&mut self) -> Result<SyncReport> {
        self.sync_internal(true)
    }

    /// Removes metadata entries for unrecoverable files that have 0 surviving replicas on any disk.
    pub fn prune_lost_files(&mut self) -> Result<(usize, u64)> {
        let _ = self.sync_under_replicated();
        let lost: Vec<String> = self
            .metadata
            .files
            .iter()
            .filter(|(_, e)| {
                if e.size == 0 {
                    return false;
                }
                if !e.chunks.is_empty() {
                    e.chunks.iter().any(|c| c.replica_blocks.is_empty())
                } else {
                    e.replica_blocks.is_empty()
                }
            })
            .map(|(k, _)| k.clone())
            .collect();

        let mut removed_bytes = 0u64;
        for vpath in &lost {
            if let Some(entry) = self.metadata.files.remove(vpath) {
                removed_bytes += entry.size;
                self.free_entry_blocks(&entry);
            }
        }
        if !lost.is_empty() {
            self.reclaim_orphan_blocks();
            self.compact_all_active_disks();
            self.save_and_sync_peers()?;
        }
        Ok((lost.len(), removed_bytes))
    }

    fn sync_internal(&mut self, only_under_replicated: bool) -> Result<SyncReport> {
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

        let active_set: HashSet<String> = active_ids.iter().cloned().collect();
        let block_size_u64 = self.config.block_size as u64;
        let disk_blk_lens: HashMap<String, u64> = if only_under_replicated {
            let active_cfgs: Vec<DiskConfig> = active_ids
                .iter()
                .filter_map(|id| self.config.disk_by_id(id).cloned())
                .collect();
            std::thread::scope(|s| {
                let handles: Vec<_> = active_cfgs
                    .into_iter()
                    .map(|d| {
                        s.spawn(move || {
                            let len = if let Some(ep) = d.endpoint() {
                                crate::worker::remote_health(ep)
                                    .ok()
                                    .map(|st| st.blk_bytes)
                                    .unwrap_or(0)
                            } else {
                                fs::metadata(d.path.join(BLOCK_FILE))
                                    .map(|m| m.len())
                                    .unwrap_or(0)
                            };
                            (d.id, len)
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            })
        } else {
            HashMap::new()
        };

        let vpaths: Vec<String> = self.metadata.files.keys().cloned().collect();
        let total_files = vpaths.len();
        let mut last_progress = std::time::Instant::now();
        for (idx, vpath) in vpaths.into_iter().enumerate() {
            if last_progress.elapsed() >= std::time::Duration::from_secs(2) {
                let pct = if total_files > 0 {
                    (idx as f64 * 100.0) / total_files as f64
                } else {
                    100.0
                };
                eprintln!(
                    "Sync progress: {idx}/{total_files} ({pct:.1}%) | checked={files_checked} repaired={replicas_created} unrecoverable={} synced={}",
                    unrecoverable_files.len(),
                    super::display::format_bytes(bytes_synced)
                );
                last_progress = std::time::Instant::now();
            }
            let mut entry = self.metadata.files.get(&vpath).unwrap().clone();
            if entry.size == 0 {
                continue;
            }
            if only_under_replicated {
                let rep_ok = |(id, blocks): (&String, &Vec<u64>)| {
                    if !active_set.contains(id) {
                        return false;
                    }
                    let blk_len = disk_blk_lens.get(id).copied().unwrap_or(0);
                    blocks.iter().all(|&b| (b + 1) * block_size_u64 <= blk_len)
                };
                let is_ok = if entry.chunks.is_empty() {
                    entry.replica_blocks.iter().filter(|kv| rep_ok(*kv)).count() >= target_count
                } else {
                    entry.chunks.iter().all(|c| {
                        c.replica_blocks.iter().filter(|kv| rep_ok(*kv)).count() >= target_count
                    })
                };
                if is_ok {
                    continue;
                }
            }
            files_checked += 1;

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

        if !only_under_replicated
            || replicas_created > 0
            || bytes_synced > 0
            || !unrecoverable_files.is_empty()
        {
            self.reclaim_orphan_blocks();
            self.compact_all_active_disks();
            self.save_and_sync_peers()?;
        }

        if !only_under_replicated || files_checked > 0 {
            log_events.push(format!(
                "SUMMARY files_checked={files_checked} replicas_created={replicas_created} bytes_synced={bytes_synced} under_replicated={under_replicated_remaining} unrecoverable={}",
                unrecoverable_files.len()
            ));
            let _ = append_sync_log(&self.config_path, "SYNC", &log_events);
        }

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
        self.sync_under_replicated()?;
        self.reclaim_orphan_blocks();

        let active_ids: Vec<String> = self
            .config
            .active_disks()
            .into_iter()
            .map(|d| d.id.clone())
            .collect();
        eprintln!(
            "Rebalancing across {} active disk(s) ({} files)...",
            active_ids.len(),
            self.metadata.files.len()
        );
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
        let mut blocks_compacted = self.compact_all_active_disk_holes()?;
        let mut skipped: HashSet<(String, Option<usize>)> = HashSet::new();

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
                    if new_gap < cur_gap && !skipped.contains(&(vpath.clone(), chunk_idx)) {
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
            let data = match self.read_verified_from_map(&vpath, rep_map, sz, &sha, None) {
                Ok(d) => d,
                Err(e) => {
                    eprintln!("Warning: skipping unrecoverable '{vpath}' during rebalance: {e}");
                    skipped.insert((vpath, chunk_idx));
                    continue;
                }
            };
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

        blocks_compacted += self.compact_all_active_disk_holes()?;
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


    pub(super) fn select_target_disks(&self, exclude: &[String], count: usize) -> Vec<String> {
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

    pub(super) fn select_target_disks_with_load(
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

    pub(super) fn compact_all_active_disks(&mut self) {
        let block_size = self.config.block_size as u64;
        let active: Vec<DiskConfig> = self.config.active_disks().into_iter().cloned().collect();

        for disk in active {
            let Some(alloc) = self.metadata.allocators.get_mut(&disk.id) else {
                continue;
            };
            let old_blocks = alloc.next_block;
            let new_blocks = alloc.compact_tail();
            // Only truncate when trailing blocks were actually freed; never blindly shrink a
            // worker's zilog.blk using a potentially stale allocator snapshot.
            if new_blocks >= old_blocks {
                continue;
            }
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
            let (mut next_block, free_vec) = {
                let alloc = self.metadata.allocators.get_mut(&disk_id).unwrap();
                alloc.free_blocks.sort_unstable();
                alloc.free_blocks.dedup();
                (alloc.next_block, std::mem::take(&mut alloc.free_blocks))
            };
            let mut free_set: HashSet<u64> = free_vec.iter().copied().collect();
            let mut free_queue: std::collections::VecDeque<u64> = free_vec.into();

            loop {
                while next_block > 0 && free_set.remove(&(next_block - 1)) {
                    next_block -= 1;
                }
                if next_block == 0 {
                    break;
                }
                let mut dst_opt = None;
                while let Some(cand) = free_queue.pop_front() {
                    if cand < next_block && free_set.remove(&cand) {
                        dst_opt = Some(cand);
                        break;
                    }
                }
                let Some(dst_blk) = dst_opt else {
                    break;
                };
                let src_blk = next_block - 1;
                if dst_blk >= src_blk {
                    free_set.insert(dst_blk);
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

                next_block -= 1;
            }
            while next_block > 0 && free_set.remove(&(next_block - 1)) {
                next_block -= 1;
            }
            {
                let alloc = self.metadata.allocators.get_mut(&disk_id).unwrap();
                alloc.next_block = next_block;
                alloc.free_blocks = free_set.into_iter().filter(|&b| b < next_block).collect();
            }

            let final_len = next_block * block_size as u64;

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
