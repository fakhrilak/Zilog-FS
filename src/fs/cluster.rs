use super::io::{
    compute_sha256, ensure_disk_for_config, read_blocks_from_disk, verify_blocks_on_disk,
    write_blocks_to_disk,
};
use super::peer::append_sync_log;
use super::{BLOCK_FILE, ClusterStatus, DecomReport, DiskUsage, RebalanceReport, SyncReport, ZilogFs};
use crate::config::{DiskConfig, DiskState};
use crate::error::{Result, ZilogError};
use crate::metadata::BlockExtents;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

impl ZilogFs {
    /// Returns true if any non-empty file has at least 1 active replica but fewer than target replication.
    /// Fast HDFS-style health check (runs lock-free via `open_readonly` in the 60s background scrub):
    /// returns `true` if any active disk is unreachable (needs offline grace tracking/eviction),
    /// any previously-offline disk came back up, or any file/chunk is under-replicated (including
    /// wiped disks where `blk_bytes` is smaller than referenced block offsets).
    pub fn has_repairable_under_replicated(&self) -> bool {
        let active_disks: Vec<DiskConfig> = self
            .config
            .active_disks()
            .into_iter()
            .cloned()
            .collect();
        if active_disks.is_empty() {
            return false;
        }
        let disk_blk_lens: HashMap<String, Option<u64>> = std::thread::scope(|s| {
            let handles: Vec<_> = active_disks
                .into_iter()
                .map(|d| {
                    s.spawn(move || {
                        let len = if let Some(ep) = d.endpoint() {
                            crate::worker::remote_health(ep).ok().map(|st| st.blk_bytes)
                        } else if d.path.exists() {
                            Some(
                                fs::metadata(d.path.join(BLOCK_FILE))
                                    .map(|m| m.len())
                                    .unwrap_or(0),
                            )
                        } else {
                            None
                        };
                        (d.id, len)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        // Trigger sync if:
        // 1) An active disk just went unreachable (record offline_since), OR
        // 2) An unreachable disk has exceeded `offline_grace_secs` (auto-evict & re-replicate), OR
        // 3) A previously offline disk has recovered (clear offline_since).
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let grace = self.config.offline_grace_secs;
        for (id, len) in &disk_blk_lens {
            match (len, self.metadata.disk_offline_since.get(id)) {
                (None, None) => return true,
                (None, Some(&since)) if grace > 0 && now_secs.saturating_sub(since) >= grace => {
                    return true;
                }
                (Some(_), Some(_)) => return true,
                _ => {}
            }
        }

        let target = self.config.replication_factor.min(disk_blk_lens.len());
        if target <= 1 {
            return false;
        }
        let block_size = self.config.block_size as u64;
        let rep_ok = |(id, blocks): (&String, &BlockExtents)| match disk_blk_lens.get(id) {
            Some(Some(blk_len)) => blocks.iter().all(|b| (b + 1) * block_size <= *blk_len),
            // Still inside offline_grace_secs: hold off re-replication in case node is rebooting.
            Some(None) if self.metadata.disk_offline_since.contains_key(id) => true,
            _ => false,
        };
        self.metadata.files.values().any(|entry| {
            if entry.size == 0 {
                return false;
            }
            if entry.chunks.is_empty() {
                let n = entry.replica_blocks.iter().filter(|kv| rep_ok(*kv)).count();
                n >= 1 && n < target
            } else {
                entry.chunks.iter().any(|c| {
                    let n = c.replica_blocks.iter().filter(|kv| rep_ok(*kv)).count();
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
        let disk_stats: HashMap<&str, (Option<u64>, Option<u64>, Option<u64>)> =
            std::thread::scope(|s| {
                let handles: Vec<_> = active_disks
                    .iter()
                    .map(|d| {
                        s.spawn(move || {
                            let info = if let Some(ep) = d.endpoint() {
                                match crate::worker::remote_health(ep) {
                                    Ok(st) => (Some(st.blk_bytes), st.fs_total, st.fs_avail),
                                    Err(_) => (None, None, None),
                                }
                            } else if d.path.join(BLOCK_FILE).exists() {
                                let blk = fs::metadata(d.path.join(BLOCK_FILE))
                                    .ok()
                                    .map(|m| m.len());
                                let (tot, avail) = stat_fs_bytes(&d.path);
                                (blk, tot, avail)
                            } else {
                                (None, None, None)
                            };
                            (d.id.as_str(), info)
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            });

        let mut total_fs_bytes = 0u64;
        let mut avail_fs_bytes = 0u64;
        for (_, (_, tot, avail)) in &disk_stats {
            if let (Some(t), Some(a)) = (tot, avail) {
                total_fs_bytes += t;
                avail_fs_bytes += a;
            }
        }
        let used_fs_bytes = total_fs_bytes.saturating_sub(avail_fs_bytes);

        let mut under_replicated_files = 0usize;
        let mut missing_files = 0usize;
        let mut logical_data_bytes = 0u64;

        for entry in self.metadata.files.values() {
            if entry.symlink_target.is_some() {
                continue;
            }
            logical_data_bytes += entry.size;
            if entry.size == 0 {
                continue;
            }
            let healthy_count_for = |rep_map: &BTreeMap<String, BlockExtents>| {
                rep_map
                    .iter()
                    .filter(|(id, blocks)| {
                        let Some((Some(blk_len), _, _)) = disk_stats.get(id.as_str()) else {
                            return false;
                        };
                        blocks
                            .iter()
                            .all(|b| (b + 1) * block_size <= *blk_len)
                    })
                    .count()
            };
            let (is_missing, is_under) = if entry.chunks.is_empty() {
                let h = healthy_count_for(&entry.replica_blocks);
                (h == 0, h > 0 && h < self.config.replication_factor)
            } else {
                let mut miss = false;
                let mut under = false;
                for c in &entry.chunks {
                    let h = healthy_count_for(&c.replica_blocks);
                    if let Some(ec) = &c.ec {
                        if h < ec.data_shards {
                            miss = true;
                        } else if h < ec.data_shards + ec.parity_shards {
                            under = true;
                        }
                    } else if h == 0 {
                        miss = true;
                    } else if h < self.config.replication_factor {
                        under = true;
                    }
                }
                (miss, !miss && under)
            };
            if is_missing {
                missing_files += 1;
            } else if is_under {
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
            total_fs_bytes,
            used_fs_bytes,
            avail_fs_bytes,
            logical_data_bytes,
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
                                        blk_allocated_bytes: st.blk_allocated_bytes,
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
                                    blk_allocated_bytes: Some(0),
                                    meta_bytes: 0,
                                    fs_total_bytes: None,
                                    fs_avail_bytes: None,
                                },
                            }
                        } else {
                            let exists = d.path.exists();
                            let blk_meta = fs::metadata(d.path.join(BLOCK_FILE)).ok();
                            let blk_bytes = blk_meta.as_ref().map(|m| m.len()).unwrap_or(0);
                            let blk_allocated_bytes =
                                blk_meta.as_ref().map(crate::worker::file_allocated_bytes);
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
                                blk_allocated_bytes,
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
                                    kept.insert(cand_id, BlockExtents::from(block_ids));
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
                        let mut kept: BTreeMap<String, BlockExtents> = chunk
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
                                        kept.insert(cand_id, BlockExtents::from(block_ids));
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

    fn disk_matches_host(disk: &DiskConfig, host: &str) -> bool {
        let h = host.trim();
        if h.is_empty() {
            return false;
        }
        if disk.host_key() == h {
            return true;
        }
        if let Some(ref desc) = disk.description
            && desc.starts_with(&format!("{h}:"))
        {
            return true;
        }
        disk.path.to_string_lossy().contains(&format!("://{h}:"))
    }

    /// Decommissions all active disks belonging to `host` (IP or hostname prefix in description)
    /// in a single pass, migrating all healthy replicas directly onto surviving hosts.
    pub fn decom_host(&mut self, host: &str) -> Result<DecomReport> {
        let matched_indices: Vec<usize> = self
            .config
            .disks
            .iter()
            .enumerate()
            .filter(|(_, d)| Self::disk_matches_host(d, host))
            .map(|(i, _)| i)
            .collect();
        if matched_indices.is_empty() {
            return Err(ZilogError::DiskNotFound(format!("host '{host}'")));
        }

        let target_ids: Vec<String> = matched_indices
            .iter()
            .filter(|&&i| self.config.disks[i].state == DiskState::Active)
            .map(|&i| self.config.disks[i].id.clone())
            .collect();
        let target_set: HashSet<String> = target_ids.iter().cloned().collect();
        if target_ids.is_empty() {
            return Err(ZilogError::DiskAlreadyDecommissioned(format!(
                "host '{host}'"
            )));
        }

        let active_count = self.config.active_disks().len();
        let active_after = active_count.saturating_sub(target_ids.len());
        if active_after < self.config.min_replication {
            return Err(ZilogError::CannotDecommissionBelowMin {
                disk_id: host.to_string(),
                active_after,
                min_replication: self.config.min_replication,
            });
        }

        let remaining_active_ids: Vec<String> = self
            .config
            .disks
            .iter()
            .filter(|d| d.state == DiskState::Active && !target_set.contains(&d.id))
            .map(|d| d.id.clone())
            .collect();
        let remaining_set: HashSet<String> = remaining_active_ids.iter().cloned().collect();
        let desired_replicas = self.config.replication_factor.min(active_after);
        let block_size = self.config.block_size;

        // Pre-check free space across surviving hosts before writing any blocks.
        let mut bytes_to_migrate = 0u64;
        for entry in self.metadata.files.values() {
            if entry.chunks.is_empty() {
                if !entry.replica_blocks.keys().any(|id| target_set.contains(id)) {
                    continue;
                }
                let kept_cnt = entry
                    .replica_blocks
                    .keys()
                    .filter(|id| remaining_set.contains(*id))
                    .count();
                if kept_cnt < desired_replicas {
                    let needed = (desired_replicas - kept_cnt) as u64;
                    let padded = entry.size.div_ceil(block_size as u64) * block_size as u64;
                    bytes_to_migrate += padded * needed;
                }
            } else {
                for chunk in &entry.chunks {
                    if !chunk.replica_blocks.keys().any(|id| target_set.contains(id)) {
                        continue;
                    }
                    let kept_cnt = chunk
                        .replica_blocks
                        .keys()
                        .filter(|id| remaining_set.contains(*id))
                        .count();
                    if kept_cnt < desired_replicas {
                        let needed = (desired_replicas - kept_cnt) as u64;
                        let padded = chunk.size.div_ceil(block_size as u64) * block_size as u64;
                        bytes_to_migrate += padded * needed;
                    }
                }
            }
        }

        if bytes_to_migrate > 0 {
            let total_avail: u64 = std::thread::scope(|s| {
                let handles: Vec<_> = remaining_active_ids
                    .iter()
                    .filter_map(|rid| self.config.disk_by_id(rid).cloned())
                    .map(|d| {
                        s.spawn(move || {
                            if let Some(ep) = d.endpoint() {
                                crate::worker::remote_health(ep)
                                    .ok()
                                    .and_then(|st| st.fs_avail)
                                    .unwrap_or(0)
                            } else {
                                stat_fs_bytes(&d.path).1.unwrap_or(0)
                            }
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).sum()
            });
            let headroom = (bytes_to_migrate / 20).min(64 * 1024 * 1024);
            let req_total = bytes_to_migrate + headroom;
            if total_avail < req_total {
                eprintln!(
                    "WARNING: Cannot safely decommission host '{}' ({} disk(s)):",
                    host,
                    target_ids.len()
                );
                eprintln!(
                    "  - Data to migrate off host '{}': {}",
                    host,
                    super::display::format_bytes(bytes_to_migrate)
                );
                eprintln!(
                    "  - Available space on {} remaining disk(s): {}",
                    remaining_active_ids.len(),
                    super::display::format_bytes(total_avail)
                );
                eprintln!(
                    "  - Action required: add more disk capacity to surviving host(s) before running `zilog-fs decom-host {}`.",
                    host
                );
                return Err(ZilogError::InsufficientSpace(format!(
                    "need {} free across remaining active disks, only {} available; add disk capacity before decommissioning host '{}'",
                    super::display::format_bytes(req_total),
                    super::display::format_bytes(total_avail),
                    host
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
                    if !entry.replica_blocks.keys().any(|id| target_set.contains(id)) {
                        continue;
                    }
                    let mut kept: BTreeMap<String, BlockExtents> = entry
                        .replica_blocks
                        .iter()
                        .filter(|(id, _)| remaining_set.contains(*id))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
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
                                    allocated_during_decom.push((cand_id.clone(), block_ids.clone()));
                                    kept.insert(cand_id, BlockExtents::from(block_ids));
                                    files_migrated += 1;
                                }
                            }
                            Err(e) => {
                                eprintln!(
                                    "Warning: skipping unrecoverable file '{}' during decom-host '{}': {}",
                                    entry.virtual_path, host, e
                                );
                            }
                        }
                    }
                    if let Some(mut_entry) = self.metadata.files.get_mut(&vpath) {
                        mut_entry.replica_blocks = kept;
                    }
                } else {
                    let mut updated_chunks = entry.chunks.clone();
                    let mut changed = false;
                    for chunk in &mut updated_chunks {
                        if !chunk.replica_blocks.keys().any(|id| target_set.contains(id)) {
                            continue;
                        }
                        changed = true;
                        let mut kept: BTreeMap<String, BlockExtents> = chunk
                            .replica_blocks
                            .iter()
                            .filter(|(id, _)| remaining_set.contains(*id))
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
                                    let candidates = self.select_target_disks_from(
                                        &remaining_active_ids,
                                        &already_on,
                                        needed,
                                    );
                                    for cand_id in candidates {
                                        let cand_disk =
                                            self.config.disk_by_id(&cand_id).unwrap().clone();
                                        let block_ids = self.allocate_and_write_blocks(
                                            &cand_id, &cand_disk, &data, block_size,
                                        )?;
                                        allocated_during_decom
                                            .push((cand_id.clone(), block_ids.clone()));
                                        kept.insert(cand_id, BlockExtents::from(block_ids));
                                        files_migrated += 1;
                                    }
                                }
                                Err(e) => {
                                    eprintln!(
                                        "Warning: skipping unrecoverable chunk {} of '{}' during decom-host '{}': {}",
                                        chunk.index, entry.virtual_path, host, e
                                    );
                                }
                            }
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
            if !allocated_during_decom.is_empty() {
                eprintln!(
                    "decom-host failed ({}); rolling back {} partially migrated block group(s)...",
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

        let mut cleaned_disks = Vec::new();
        for &i in &matched_indices {
            if self.config.disks[i].state == DiskState::Active {
                self.metadata.allocators.remove(&self.config.disks[i].id);
                self.config.disks[i].state = DiskState::Decommissioned;
                cleaned_disks.push(self.config.disks[i].clone());
            }
        }
        self.config.save(&self.config_path)?;
        self.save_and_sync_peers()?;

        for d in cleaned_disks {
            if let Some(ep) = d.endpoint() {
                let _ = crate::worker::remote_truncate(ep, 0);
            } else {
                let blk_path = d.path.join(BLOCK_FILE);
                if let Ok(f) = OpenOptions::new().write(true).open(&blk_path) {
                    let _ = f.set_len(0);
                }
            }
        }

        Ok(DecomReport {
            disk_id: host.to_string(),
            files_migrated,
            active_disks_remaining: active_after,
        })
    }

    /// Permanently removes all disks (and matching peer entry) of `host` from cluster config.
    /// Requires all disks on `host` to be decommissioned first unless `force` is true.
    pub fn remove_host(&mut self, host: &str, force: bool) -> Result<usize> {
        let matched: Vec<DiskConfig> = self
            .config
            .disks
            .iter()
            .filter(|d| Self::disk_matches_host(d, host))
            .cloned()
            .collect();
        if matched.is_empty() {
            return Err(ZilogError::DiskNotFound(format!("host '{host}'")));
        }

        let active_on_host = matched
            .iter()
            .filter(|d| d.state == DiskState::Active)
            .count();
        if active_on_host > 0 && !force {
            return Err(ZilogError::InvalidPath(format!(
                "Host '{host}' still has {active_on_host} active disk(s); run `zilog-fs decom-host {host}` first (or pass --force)"
            )));
        }

        let active_after = self.config.active_disks().len().saturating_sub(active_on_host);
        if active_after < self.config.min_replication {
            return Err(ZilogError::CannotDecommissionBelowMin {
                disk_id: host.to_string(),
                active_after,
                min_replication: self.config.min_replication,
            });
        }

        let removed_ids: HashSet<String> = matched.iter().map(|d| d.id.clone()).collect();
        let removed_hosts: HashSet<String> = matched.iter().map(|d| d.host_key()).collect();

        // Clean disk block data on the evicted host before shutting it down
        // (acts as a fallback if the remote worker is an older binary).
        for d in &matched {
            if let Some(ep) = d.endpoint() {
                let _ = crate::worker::remote_truncate(ep, 0);
            } else {
                crate::worker::clean_worker_disk_dirs(std::slice::from_ref(&d.path));
            }
        }

        // Notify evicted worker(s) FIRST (so they clean their local disk dirs & worker.toml),
        // then notify evicted master(s) to release VIP, remove cluster config/token, and stop services.
        let token = self.config.cluster_token.clone();
        let mut worker_bases: HashSet<String> = HashSet::new();
        for d in &matched {
            if let Some(ep) = d.endpoint() {
                let base = ep.split("/disks/").next().unwrap_or(ep).trim_end_matches('/');
                if !base.is_empty() {
                    worker_bases.insert(base.to_string());
                }
            }
        }
        for base in worker_bases {
            let url = format!("{base}/evict-self");
            let mut req = ureq::post(&url).timeout(std::time::Duration::from_secs(2));
            if !token.is_empty() {
                req = req.set("X-Zilog-Token", &token);
            }
            let _ = req.call();
        }

        let mut evicted_master_urls: HashSet<String> = HashSet::new();
        for p in &self.config.peers {
            let p_host = p
                .trim_start_matches("http://")
                .trim_start_matches("https://")
                .split('/')
                .next()
                .unwrap_or(p)
                .split(':')
                .next()
                .unwrap_or(p);
            if removed_hosts.contains(p_host) || p_host == host.trim() {
                evicted_master_urls.insert(p.trim_end_matches('/').to_string());
            }
        }
        // Also target default master control port (:9001) on every removed host IP, even if
        // that host was already absent from `peers` (e.g. worker-rejoined or previously unpeered).
        for h in &removed_hosts {
            if h != "local" && !h.is_empty() {
                evicted_master_urls.insert(format!("http://{h}:9001"));
            }
        }
        for base in evicted_master_urls {
            let url = format!("{base}/cluster/evict-self");
            let mut req = ureq::post(&url).timeout(std::time::Duration::from_secs(2));
            if !token.is_empty() {
                req = req.set("X-Zilog-Token", &token);
            }
            let _ = req.call();
        }

        // Record removed host IP(s) as revoked so even if the host was offline during rm-host,
        // it will be rejected if it later tries to reconnect with the old token.
        for h in &removed_hosts {
            if h != "local" && !self.config.revoked_hosts.contains(h) {
                self.config.revoked_hosts.push(h.clone());
            }
        }
        let trimmed_host = host.trim();
        if !trimmed_host.is_empty()
            && trimmed_host != "local"
            && !self.config.revoked_hosts.iter().any(|r| r == trimmed_host)
        {
            self.config.revoked_hosts.push(trimmed_host.to_string());
        }

        self.config.disks.retain(|d| !removed_ids.contains(&d.id));
        self.config.peers.retain(|p| {
            let p_host = p
                .trim_start_matches("http://")
                .trim_start_matches("https://")
                .split('/')
                .next()
                .unwrap_or(p)
                .split(':')
                .next()
                .unwrap_or(p);
            !removed_hosts.contains(p_host) && p_host != host.trim()
        });

        for id in &removed_ids {
            self.metadata.allocators.remove(id);
            self.metadata.disk_offline_since.remove(id);
        }
        for entry in self.metadata.files.values_mut() {
            entry.replica_blocks.retain(|k, _| !removed_ids.contains(k));
            for chunk in &mut entry.chunks {
                chunk.replica_blocks.retain(|k, _| !removed_ids.contains(k));
            }
        }

        self.config.save(&self.config_path)?;
        self.save_and_sync_peers()?;
        Ok(removed_ids.len())
    }

    /// HDFS `DNA_INVALIDATE` equivalent: if no file or chunk in cluster metadata references `disk.id`
    /// anymore (e.g. after auto-eviction + re-replication), resets its allocator and truncates its
    /// `zilog.blk` to 0 bytes so stale orphan blocks don't waste space when the disk returns online.
    fn invalidate_unreferenced_disk(&mut self, disk: &DiskConfig) {
        let is_referenced = self.metadata.files.values().any(|entry| {
            if entry.chunks.is_empty() {
                entry.replica_blocks.contains_key(&disk.id)
            } else {
                entry
                    .chunks
                    .iter()
                    .any(|c| c.replica_blocks.contains_key(&disk.id))
            }
        });
        if is_referenced {
            return;
        }
        self.metadata.allocators.remove(&disk.id);
        if let Some(ep) = disk.endpoint() {
            let _ = crate::worker::remote_truncate(ep, 0);
        } else {
            let blk_path = disk.path.join(BLOCK_FILE);
            if let Ok(f) = OpenOptions::new().write(true).open(&blk_path) {
                let _ = f.set_len(0);
            }
        }
    }

    /// Recommissions all decommissioned disks belonging to `host` (IP or hostname prefix)
    /// and automatically syncs under-replicated blocks.
    pub fn recom_host(&mut self, host: &str) -> Result<SyncReport> {
        let matched_indices: Vec<usize> = self
            .config
            .disks
            .iter()
            .enumerate()
            .filter(|(_, d)| Self::disk_matches_host(d, host))
            .map(|(i, _)| i)
            .collect();
        if matched_indices.is_empty() {
            return Err(ZilogError::DiskNotFound(format!("host '{host}'")));
        }

        let mut reactivated = 0usize;
        for &i in &matched_indices {
            if self.config.disks[i].state == DiskState::Decommissioned {
                let disk_cfg = self.config.disks[i].clone();
                ensure_disk_for_config(&disk_cfg)?;
                self.invalidate_unreferenced_disk(&disk_cfg);
                self.config.disks[i].state = DiskState::Active;
                self.metadata
                    .disk_offline_since
                    .remove(&self.config.disks[i].id);
                reactivated += 1;
            }
        }
        if reactivated == 0 {
            return self.sync_under_replicated();
        }
        self.config.save(&self.config_path)?;
        self.sync_under_replicated()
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
            let was_decom = self.config.disks[idx].state == DiskState::Decommissioned;
            if let Some(new_path) = path {
                self.config.disks[idx].path = new_path;
            }
            let disk_cfg = self.config.disks[idx].clone();
            ensure_disk_for_config(&disk_cfg)?;
            if was_decom {
                self.invalidate_unreferenced_disk(&disk_cfg);
            }
            self.config.disks[idx].state = DiskState::Active;
            self.metadata.disk_offline_since.remove(disk_id);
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

    /// Cooperative HDFS-style sync that performs candidate discovery lock-free and repairs files
    /// in short micro-batches (<=16 files / <=32 MiB / <=500ms per lock hold), committing each
    /// file incrementally to `<config>.edits` and yielding the cluster lock between batches.
    ///
    /// This allows `rm-host`, `decom`, NFS writes, and S3 PUTs to interleave with sub-second
    /// latency while `sync` is running, and checkpoints progress continuously.
    pub fn sync_cooperative(
        config_path: impl AsRef<Path>,
        only_under_replicated: bool,
    ) -> Result<SyncReport> {
        Self::sync_cooperative_with_options(config_path, only_under_replicated, None)
    }

    pub fn sync_cooperative_with_options(
        config_path: impl AsRef<Path>,
        only_under_replicated: bool,
        on_progress: Option<&(dyn Fn(usize, usize, u64, &str) + Sync)>,
    ) -> Result<SyncReport> {
        const BATCH_MAX_FILES: usize = 16;
        const YIELD_MS: u64 = 5;

        let cfg_path = config_path.as_ref();
        let mut log_events = Vec::new();

        // Phase 0: Lock-free disk reachability probe + brief lock only if offline state changes
        // (HDFS ReplicationMonitor: track dead disks and auto-evict after `offline_grace_secs`).
        let probed_disks: HashMap<String, Option<u64>> = {
            let active_cfgs: Vec<DiskConfig> = Self::with_cached_readonly(cfg_path, |ro| {
                Ok(ro.config.active_disks().into_iter().cloned().collect())
            })?;
            if active_cfgs.is_empty() {
                return Err(ZilogError::NoActiveDisks);
            }
            std::thread::scope(|s| {
                let handles: Vec<_> = active_cfgs
                    .into_iter()
                    .map(|d| {
                        s.spawn(move || {
                            let len = if let Some(ep) = d.endpoint() {
                                crate::worker::remote_health(ep).ok().map(|st| st.blk_bytes)
                            } else if d.path.exists() {
                                Some(
                                    fs::metadata(d.path.join(BLOCK_FILE))
                                        .map(|m| m.len())
                                        .unwrap_or(0),
                                )
                            } else {
                                None
                            };
                            (d.id, len)
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            })
        };

        let any_offline_or_wiped = Self::with_cached_readonly(cfg_path, |ro| {
            Ok(probed_disks.iter().any(|(id, len)| match len {
                None => true,
                Some(0) => {
                    ro.metadata
                        .allocators
                        .get(id)
                        .is_some_and(|a| a.next_block > 0)
                        || ro.metadata.files.values().any(|e| {
                            if e.chunks.is_empty() {
                                e.replica_blocks.contains_key(id)
                            } else {
                                e.chunks.iter().any(|c| c.replica_blocks.contains_key(id))
                            }
                        })
                }
                Some(_) => ro.metadata.disk_offline_since.contains_key(id),
            }))
        })?;
        if any_offline_or_wiped {
            let mut zfs = Self::open(cfg_path)?;
            let now_secs = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let grace = zfs.config.offline_grace_secs;
            let mut reachable_count = 0usize;
            let mut newly_evicted = Vec::new();
            let mut meta_changed = false;

            for (id, len) in &probed_disks {
                if let Some(blk_len) = len {
                    reachable_count += 1;
                    if zfs.metadata.disk_offline_since.remove(id).is_some() {
                        meta_changed = true;
                    }
                    if *blk_len == 0 {
                        let has_stale = zfs
                            .metadata
                            .allocators
                            .get(id)
                            .is_some_and(|a| a.next_block > 0)
                            || zfs.metadata.files.values().any(|e| {
                                if e.chunks.is_empty() {
                                    e.replica_blocks.contains_key(id)
                                } else {
                                    e.chunks.iter().any(|c| c.replica_blocks.contains_key(id))
                                }
                            });
                        if has_stale {
                            zfs.reset_disk_for_clean_rejoin(id);
                            log_events.push(format!(
                                "WIPED {id} (zilog.blk=0 B; reset allocator & rebuilding replicas)"
                            ));
                            meta_changed = true;
                        }
                    }
                } else {
                    let existed = zfs.metadata.disk_offline_since.contains_key(id);
                    let since = *zfs
                        .metadata
                        .disk_offline_since
                        .entry(id.clone())
                        .or_insert(now_secs);
                    if !existed {
                        meta_changed = true;
                    }
                    if grace > 0 && now_secs.saturating_sub(since) >= grace {
                        newly_evicted.push(id.clone());
                    }
                }
            }

            if !newly_evicted.is_empty() && reachable_count >= zfs.config.min_replication {
                for dead_id in newly_evicted {
                    if let Some(idx) = zfs.config.find_disk_index(&dead_id) {
                        zfs.config.disks[idx].state = DiskState::Decommissioned;
                        zfs.metadata.disk_offline_since.remove(&dead_id);
                        log_events.push(format!(
                            "EVICTED {dead_id} (offline >= {grace}s; relocating replicas)"
                        ));
                    }
                }
                let _ = zfs.config.save(&zfs.config_path);
                meta_changed = true;
            }
            if meta_changed {
                let _ = zfs.save_and_sync_peers();
            }
        }

        // Phase 1: Lock-free planning (`with_cached_readonly` — zero reload & zero blocking of NFS/S3/status).
        let candidates: Vec<String> = Self::with_cached_readonly(cfg_path, |ro| {
            let active_ids: Vec<String> = ro
                .config
                .active_disks()
                .into_iter()
                .filter(|d| !ro.metadata.disk_offline_since.contains_key(&d.id))
                .map(|d| d.id.clone())
                .collect();
            if active_ids.is_empty() {
                return Err(ZilogError::NoActiveDisks);
            }
            let target_count = ro.config.replication_factor.min(active_ids.len());
            let active_set: HashSet<String> = active_ids.iter().cloned().collect();
            let block_size_u64 = ro.config.block_size as u64;

            let mut list = Vec::new();
            for (vpath, entry) in &ro.metadata.files {
                if entry.symlink_target.is_some() || entry.size == 0 {
                    continue;
                }
                if only_under_replicated {
                    let rep_ok = |(id, blocks): (&String, &BlockExtents)| {
                        if !active_set.contains(id) {
                            // If disk is still active & within offline_grace_secs, hold off
                            // re-replication until grace period expires and Phase 0 evicts it.
                            return ro.metadata.disk_offline_since.contains_key(id)
                                && ro
                                    .config
                                    .disk_by_id(id)
                                    .is_some_and(|d| d.state == DiskState::Active);
                        }
                        let blk_len = probed_disks
                            .get(id)
                            .and_then(|v| *v)
                            .unwrap_or(0);
                        blocks.iter().all(|b| (b + 1) * block_size_u64 <= blk_len)
                    };
                    let is_ok = if entry.chunks.is_empty() {
                        entry.replica_blocks.iter().filter(|kv| rep_ok(*kv)).count() >= target_count
                    } else {
                        entry.chunks.iter().all(|c| {
                            if let Some(ec) = &c.ec {
                                c.replica_blocks.iter().filter(|kv| rep_ok(*kv)).count()
                                    >= ec.data_shards + ec.parity_shards
                            } else {
                                c.replica_blocks.iter().filter(|kv| rep_ok(*kv)).count()
                                    >= target_count
                            }
                        })
                    };
                    if is_ok {
                        continue;
                    }
                }
                list.push(vpath.clone());
            }
            Ok(list)
        })?;

        let total_candidates = candidates.len();
        if total_candidates == 0 && only_under_replicated {
            if !log_events.is_empty() {
                let _ = append_sync_log(cfg_path, "SYNC", &log_events);
            }
            return Ok(SyncReport {
                files_checked: 0,
                replicas_created: 0,
                bytes_synced: 0,
                under_replicated_remaining: 0,
                unrecoverable_files: Vec::new(),
            });
        }

        let mut files_checked = 0usize;
        let mut replicas_created = 0usize;
        let mut bytes_synced = 0u64;
        let mut under_replicated_remaining = 0usize;
        let mut unrecoverable_files = Vec::new();
        let mut last_progress = std::time::Instant::now();
        let mut pos = 0usize;

        // Phase 2: Lock-free I/O repair using `with_cached_readonly` / short `with_cached_mut`.
        // Block reads, SHA-256 verification, and replica writes NEVER hold the cluster lock or
        // the metadata cache write lock, so `zilog-fs status`, `ls`, NFS, and S3 stay fast.
        while pos < total_candidates {
            if crate::jobs::is_cancel_requested() {
                if !log_events.is_empty() {
                    let _ = append_sync_log(cfg_path, "SYNC", &log_events);
                }
                return Err(ZilogError::Cancelled(format!(
                    "sync cancelled cleanly at {pos}/{total_candidates} (checked={files_checked}, repaired={replicas_created}, synced={})",
                    super::display::format_bytes(bytes_synced)
                )));
            }
            if last_progress.elapsed() >= std::time::Duration::from_secs(2) {
                let pct = (pos as f64 * 100.0) / total_candidates as f64;
                let line = format!(
                    "Sync progress: {pos}/{total_candidates} ({pct:.1}%) | checked={files_checked} repaired={replicas_created} unrecoverable={} synced={}",
                    unrecoverable_files.len(),
                    super::display::format_bytes(bytes_synced)
                );
                eprintln!("{line}");
                if let Some(cb) = on_progress {
                    cb(files_checked, replicas_created, bytes_synced, &line);
                }
                last_progress = std::time::Instant::now();
            }

            let vpath = &candidates[pos];
            pos += 1;

            let snap = Self::with_cached_readonly(cfg_path, |ro| {
                let active_ids: Vec<String> = ro
                    .config
                    .active_disks()
                    .into_iter()
                    .filter(|d| !ro.metadata.disk_offline_since.contains_key(&d.id))
                    .map(|d| d.id.clone())
                    .collect();
                if active_ids.is_empty() {
                    return Err(ZilogError::NoActiveDisks);
                }
                let target_count = ro.config.replication_factor.min(active_ids.len());
                let block_size = ro.config.block_size;
                let disks_by_id: HashMap<String, DiskConfig> = ro
                    .config
                    .disks
                    .iter()
                    .map(|d| (d.id.clone(), d.clone()))
                    .collect();
                let entry = ro.metadata.files.get(vpath).cloned();
                Ok((
                    entry,
                    active_ids,
                    target_count,
                    ro.config.replication_factor,
                    block_size,
                    disks_by_id,
                ))
            })?;
            let (Some(entry), active_ids, target_count, replication_factor, block_size, disks_by_id) =
                snap
            else {
                continue;
            };
            if entry.size == 0 {
                continue;
            }
            files_checked += 1;

            let mut any_under = false;
            let mut any_unrec = false;
            let mut entry_changed = false;
            let mut new_entry = entry.clone();

            let chunk_targets: Vec<(Option<usize>, u64, String, BTreeMap<String, BlockExtents>)> =
                if entry.chunks.is_empty() {
                    vec![(None, entry.size, entry.sha256.clone(), entry.replica_blocks.clone())]
                } else {
                    entry
                        .chunks
                        .iter()
                        .enumerate()
                        .filter(|(_, c)| c.ec.is_none())
                        .map(|(i, c)| (Some(i), c.size, c.sha256.clone(), c.replica_blocks.clone()))
                        .collect()
                };

            for (chunk_idx, sz, sha, orig_map) in chunk_targets {
                if crate::jobs::is_cancel_requested() {
                    break;
                }
                let mut healthy_blocks: BTreeMap<String, BlockExtents> = BTreeMap::new();
                let mut bad_replicas: Vec<(String, BlockExtents)> = Vec::new();
                let mut healthy_data: Option<Vec<u8>> = None;

                // 1) Verify replicas completely lock-free.
                for (rep_id, block_ids) in &orig_map {
                    let expanded = block_ids.to_ids();
                    let read_ok = if let Some(disk) = disks_by_id.get(rep_id)
                        && disk.state == DiskState::Active
                    {
                        if let Some(ep) = disk.endpoint() {
                            crate::worker::remote_read_blocks(ep, &expanded, sz, block_size)
                                .ok()
                                .filter(|b| compute_sha256(b) == sha)
                        } else {
                            read_blocks_from_disk(&disk.path, &expanded, sz, block_size)
                                .ok()
                                .filter(|b| compute_sha256(b) == sha)
                        }
                    } else {
                        None
                    };
                    if let Some(bytes) = read_ok {
                        if healthy_data.is_none() {
                            healthy_data = Some(bytes);
                        }
                        healthy_blocks.insert(rep_id.clone(), block_ids.clone());
                    } else {
                        bad_replicas.push((rep_id.clone(), block_ids.clone()));
                    }
                }

                if healthy_blocks.is_empty() {
                    // Never wipe replica pointers or free blocks when zero healthy replicas are seen.
                    log_events.push(format!(
                        "UNRECOVERABLE {vpath} (0 healthy replicas; pointers preserved)"
                    ));
                    any_under = true;
                    any_unrec = true;
                    continue;
                }

                let mut added_blocks: Vec<(String, Vec<u64>)> = Vec::new();
                if healthy_blocks.len() < target_count {
                    if let Some(data) = healthy_data {
                        let needed = target_count - healthy_blocks.len();
                        let already_on: Vec<String> = healthy_blocks.keys().cloned().collect();
                        let num_blocks = if sz == 0 {
                            0
                        } else {
                            (sz as usize).div_ceil(block_size)
                        };

                        struct InFlightGuard;
                        impl Drop for InFlightGuard {
                            fn drop(&mut self) {
                                super::io::IN_FLIGHT_UPLOADS
                                    .fetch_sub(1, std::sync::atomic::Ordering::Release);
                            }
                        }
                        super::io::IN_FLIGHT_UPLOADS
                            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        let _in_flight = InFlightGuard;

                        // 2) Short lock: pick targets & allocate block IDs.
                        let planned: Vec<(String, DiskConfig, Vec<u64>)> = {
                            let _lock = Self::lock_cluster(cfg_path)?;
                            Self::with_cached_mut(cfg_path, |zfs| {
                                let cands =
                                    zfs.select_target_disks_from(&active_ids, &already_on, needed);
                                let mut out = Vec::with_capacity(cands.len());
                                for cid in cands {
                                    if let Some(d) = zfs.config.disk_by_id(&cid).cloned() {
                                        let ids = zfs
                                            .metadata
                                            .allocators
                                            .entry(cid.clone())
                                            .or_default()
                                            .allocate(num_blocks);
                                        out.push((cid, d, ids));
                                    }
                                }
                                Ok(out)
                            })?
                        };

                        // 3) Parallel writes completely lock-free.
                        let results: Vec<(String, Vec<u64>, bool)> = std::thread::scope(|s| {
                            let data_ref = &data;
                            let hs: Vec<_> = planned
                                .into_iter()
                                .map(|(cid, disk, ids)| {
                                    s.spawn(move || {
                                        let ok = if let Some(ep) = disk.endpoint() {
                                            crate::worker::remote_write_blocks(
                                                ep, &ids, data_ref, block_size,
                                            )
                                            .is_ok()
                                        } else {
                                            write_blocks_to_disk(
                                                &disk.path, &ids, data_ref, block_size,
                                            )
                                            .is_ok()
                                        };
                                        (cid, ids, ok)
                                    })
                                })
                                .collect();
                            hs.into_iter().map(|h| h.join().unwrap()).collect()
                        });

                        let mut failed_allocs: Vec<(String, Vec<u64>)> = Vec::new();
                        for (cid, ids, ok) in results {
                            if ok {
                                healthy_blocks.insert(cid.clone(), BlockExtents::from(ids.clone()));
                                added_blocks.push((cid.clone(), ids));
                                replicas_created += 1;
                                bytes_synced += sz;
                                log_events.push(format!("REPAIRED {vpath} -> {cid} ({sz}B)"));
                            } else {
                                failed_allocs.push((cid, ids));
                            }
                        }

                        if !failed_allocs.is_empty() {
                            let _lock = Self::lock_cluster(cfg_path)?;
                            Self::with_cached_mut(cfg_path, |zfs| {
                                for (did, ids) in &failed_allocs {
                                    zfs.metadata
                                        .allocators
                                        .entry(did.clone())
                                        .or_default()
                                        .free(ids);
                                }
                                Ok(())
                            })?;
                        }
                    } else {
                        any_under = true;
                        any_unrec = true;
                        log_events.push(format!(
                            "UNRECOVERABLE {vpath} (read failed; pointers preserved)"
                        ));
                        continue;
                    }
                }

                if healthy_blocks.len() < replication_factor {
                    any_under = true;
                }

                if !added_blocks.is_empty() || !bad_replicas.is_empty() || healthy_blocks != orig_map
                {
                    // 4) Short lock: commit updated replica map & free bad replicas.
                    let _lock = Self::lock_cluster(cfg_path)?;
                    let committed = Self::with_cached_mut(cfg_path, |zfs| {
                        let Some(cur) = zfs.metadata.files.get_mut(vpath) else {
                            // File was deleted concurrently; release newly allocated blocks.
                            for (did, ids) in &added_blocks {
                                zfs.metadata
                                    .allocators
                                    .entry(did.clone())
                                    .or_default()
                                    .free(ids);
                            }
                            return Ok(false);
                        };
                        let target_map = match chunk_idx {
                            None => &mut cur.replica_blocks,
                            Some(ci) => match cur.chunks.get_mut(ci) {
                                Some(c) => &mut c.replica_blocks,
                                None => return Ok(false),
                            },
                        };
                        // If file was overwritten concurrently, don't clobber the new version.
                        if *target_map != orig_map {
                            for (did, ids) in &added_blocks {
                                zfs.metadata
                                    .allocators
                                    .entry(did.clone())
                                    .or_default()
                                    .free(ids);
                            }
                            return Ok(false);
                        }
                        for (bad_id, bad_blocks) in &bad_replicas {
                            zfs.metadata
                                .allocators
                                .entry(bad_id.clone())
                                .or_default()
                                .free_extents(bad_blocks);
                        }
                        *target_map = healthy_blocks.clone();
                        match chunk_idx {
                            None => new_entry.replica_blocks = healthy_blocks.clone(),
                            Some(ci) => {
                                if let Some(c) = new_entry.chunks.get_mut(ci) {
                                    c.replica_blocks = healthy_blocks.clone();
                                }
                            }
                        }
                        zfs.save_file_and_sync_peers(vpath, true)?;
                        Ok(true)
                    })?;
                    if committed {
                        entry_changed = true;
                    }
                }
            }

            let ec_targets: Vec<(
                usize,
                u64,
                String,
                crate::ec::EcStripe,
                BTreeMap<String, BlockExtents>,
                BTreeMap<String, usize>,
            )> = if entry.chunks.is_empty() {
                Vec::new()
            } else {
                entry
                    .chunks
                    .iter()
                    .enumerate()
                    .filter_map(|(i, c)| {
                        c.ec.clone().map(|stripe| {
                            (
                                i,
                                c.size,
                                c.sha256.clone(),
                                stripe,
                                c.replica_blocks.clone(),
                                c.ec_shard_index.clone(),
                            )
                        })
                    })
                    .collect()
            };

            // Auto-repair missing/corrupt shards on EC chunks lock-free.
            for (ci, _sz, sha, stripe, orig_map, orig_idx_map) in ec_targets {
                if crate::jobs::is_cancel_requested() {
                    break;
                }
                let total_shards = stripe.data_shards + stripe.parity_shards;
                let mut opt_shards: Vec<Option<Vec<u8>>> = vec![None; total_shards];
                let mut healthy_disks: BTreeMap<String, (usize, BlockExtents)> = BTreeMap::new();
                let mut bad_entries: Vec<(String, BlockExtents)> = Vec::new();
                let mut shard_disk_by_idx: HashMap<usize, String> = HashMap::new();

                for (rep_id, block_ids) in &orig_map {
                    let Some(&s_idx) = orig_idx_map.get(rep_id) else {
                        bad_entries.push((rep_id.clone(), block_ids.clone()));
                        continue;
                    };
                    if s_idx >= total_shards {
                        bad_entries.push((rep_id.clone(), block_ids.clone()));
                        continue;
                    }
                    shard_disk_by_idx.insert(s_idx, rep_id.clone());
                    let expanded = block_ids.to_ids();
                    let read_ok = if let Some(disk) = disks_by_id.get(rep_id)
                        && disk.state == DiskState::Active
                    {
                        if let Some(ep) = disk.endpoint() {
                            crate::worker::remote_read_blocks(
                                ep,
                                &expanded,
                                stripe.shard_size as u64,
                                block_size,
                            )
                            .ok()
                        } else {
                            read_blocks_from_disk(
                                &disk.path,
                                &expanded,
                                stripe.shard_size as u64,
                                block_size,
                            )
                            .ok()
                        }
                    } else {
                        None
                    };
                    if let Some(bytes) = read_ok {
                        if opt_shards[s_idx].is_none() {
                            opt_shards[s_idx] = Some(bytes);
                            healthy_disks.insert(rep_id.clone(), (s_idx, block_ids.clone()));
                        }
                    } else {
                        bad_entries.push((rep_id.clone(), block_ids.clone()));
                    }
                }

                let present = opt_shards.iter().filter(|s| s.is_some()).count();
                if present >= total_shards {
                    continue;
                }
                if present < stripe.data_shards {
                    any_under = true;
                    any_unrec = true;
                    log_events.push(format!(
                        "UNRECOVERABLE_EC {vpath} chunk[{ci}] ({present}/{total_shards} shards; pointers preserved)"
                    ));
                    continue;
                }

                let full_shards = match crate::ec::reconstruct_shards(&stripe, opt_shards) {
                    Ok(s) => s,
                    Err(_) => {
                        any_under = true;
                        any_unrec = true;
                        continue;
                    }
                };
                // Verify reconstructed payload matches stored chunk SHA-256 before writing repairs.
                let orig_len = stripe.original_size as usize;
                let mut payload = Vec::with_capacity(orig_len);
                for sh in full_shards.iter().take(stripe.data_shards) {
                    let rem = orig_len.saturating_sub(payload.len());
                    if rem == 0 {
                        break;
                    }
                    payload.extend_from_slice(&sh[..sh.len().min(rem)]);
                }
                if compute_sha256(&payload) != sha {
                    any_under = true;
                    any_unrec = true;
                    log_events.push(format!(
                        "UNRECOVERABLE_EC {vpath} chunk[{ci}] (reconstructed SHA-256 mismatch; pointers preserved)"
                    ));
                    continue;
                }

                let covered_idx: HashSet<usize> = healthy_disks.values().map(|(i, _)| *i).collect();
                let missing_idxs: Vec<usize> = (0..total_shards)
                    .filter(|i| !covered_idx.contains(i))
                    .collect();
                let mut already_on: Vec<String> = healthy_disks.keys().cloned().collect();
                let shard_blocks = stripe.shard_size.div_ceil(block_size);

                struct InFlightGuard;
                impl Drop for InFlightGuard {
                    fn drop(&mut self) {
                        super::io::IN_FLIGHT_UPLOADS
                            .fetch_sub(1, std::sync::atomic::Ordering::Release);
                    }
                }
                super::io::IN_FLIGHT_UPLOADS.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                let _in_flight = InFlightGuard;

                let planned: Vec<(usize, String, DiskConfig, Vec<u64>)> = {
                    let _lock = Self::lock_cluster(cfg_path)?;
                    Self::with_cached_mut(cfg_path, |zfs| {
                        let mut out = Vec::with_capacity(missing_idxs.len());
                        for m_idx in &missing_idxs {
                            // Prefer reusing the original active disk if available, else pick another active disk.
                            let picked = shard_disk_by_idx
                                .get(m_idx)
                                .filter(|id| {
                                    active_ids.contains(id) && !already_on.contains(id)
                                })
                                .cloned()
                                .or_else(|| {
                                    zfs.select_target_disks_from(&active_ids, &already_on, 1)
                                        .into_iter()
                                        .next()
                                });
                            if let Some(cid) = picked
                                && let Some(d) = zfs.config.disk_by_id(&cid).cloned()
                            {
                                let ids = zfs
                                    .metadata
                                    .allocators
                                    .entry(cid.clone())
                                    .or_default()
                                    .allocate(shard_blocks);
                                already_on.push(cid.clone());
                                out.push((*m_idx, cid, d, ids));
                            }
                        }
                        Ok(out)
                    })?
                };

                let results: Vec<(usize, String, Vec<u64>, bool)> = std::thread::scope(|s| {
                    let shards_ref = &full_shards;
                    let hs: Vec<_> = planned
                        .into_iter()
                        .map(|(m_idx, cid, disk, ids)| {
                            s.spawn(move || {
                                let payload_sh = &shards_ref[m_idx];
                                let ok = if let Some(ep) = disk.endpoint() {
                                    crate::worker::remote_write_blocks(
                                        ep, &ids, payload_sh, block_size,
                                    )
                                    .is_ok()
                                } else {
                                    write_blocks_to_disk(&disk.path, &ids, payload_sh, block_size)
                                        .is_ok()
                                };
                                (m_idx, cid, ids, ok)
                            })
                        })
                        .collect();
                    hs.into_iter().map(|h| h.join().unwrap()).collect()
                });

                let mut added: Vec<(usize, String, Vec<u64>)> = Vec::new();
                let mut failed: Vec<(String, Vec<u64>)> = Vec::new();
                for (m_idx, cid, ids, ok) in results {
                    if ok {
                        added.push((m_idx, cid.clone(), ids));
                        replicas_created += 1;
                        bytes_synced += stripe.shard_size as u64;
                        log_events.push(format!(
                            "REPAIRED_EC {vpath} chunk[{ci}] s{m_idx} -> {cid} ({}B)",
                            stripe.shard_size
                        ));
                    } else {
                        failed.push((cid, ids));
                    }
                }
                if !failed.is_empty() {
                    let _lock = Self::lock_cluster(cfg_path)?;
                    Self::with_cached_mut(cfg_path, |zfs| {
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
                if !added.is_empty() {
                    let _lock = Self::lock_cluster(cfg_path)?;
                    Self::with_cached_mut(cfg_path, |zfs| {
                        let Some(cur) = zfs.metadata.files.get_mut(vpath) else {
                            for (_, did, ids) in &added {
                                zfs.metadata
                                    .allocators
                                    .entry(did.clone())
                                    .or_default()
                                    .free(ids);
                            }
                            return Ok(());
                        };
                        let Some(cur_chunk) = cur.chunks.get_mut(ci) else {
                            return Ok(());
                        };
                        if cur_chunk.replica_blocks != orig_map {
                            for (_, did, ids) in &added {
                                zfs.metadata
                                    .allocators
                                    .entry(did.clone())
                                    .or_default()
                                    .free(ids);
                            }
                            return Ok(());
                        }
                        let mut new_rb = BTreeMap::new();
                        let mut new_idx = BTreeMap::new();
                        for (did, (s_idx, blks)) in &healthy_disks {
                            new_rb.insert(did.clone(), blks.clone());
                            new_idx.insert(did.clone(), *s_idx);
                        }
                        for (m_idx, did, ids) in &added {
                            new_rb.insert(did.clone(), BlockExtents::from(ids.clone()));
                            new_idx.insert(did.clone(), *m_idx);
                        }
                        for (bad_id, bad_blocks) in &bad_entries {
                            zfs.metadata
                                .allocators
                                .entry(bad_id.clone())
                                .or_default()
                                .free_extents(bad_blocks);
                        }
                        cur_chunk.replica_blocks = new_rb;
                        cur_chunk.ec_shard_index = new_idx;
                        zfs.save_file_and_sync_peers(vpath, true)?;
                        Ok(())
                    })?;
                }
                if healthy_disks.len() + added.len() < total_shards {
                    any_under = true;
                }
            }

            if any_under {
                under_replicated_remaining += 1;
            }
            if any_unrec {
                unrecoverable_files.push(vpath.clone());
            }

            let _ = entry_changed;
            if pos % BATCH_MAX_FILES == 0 && pos < total_candidates {
                std::thread::sleep(std::time::Duration::from_millis(YIELD_MS));
            }
        }

        // Phase 3: Final compaction + synchronous peer snapshot push.
        if !only_under_replicated
            || replicas_created > 0
            || bytes_synced > 0
            || !unrecoverable_files.is_empty()
        {
            let _lock = Self::lock_cluster(cfg_path)?;
            Self::with_cached_mut(cfg_path, |zfs| {
                zfs.reclaim_orphan_blocks();
                zfs.compact_all_active_disks();
                zfs.save_and_sync_peers()
            })?;
        }

        if !only_under_replicated || files_checked > 0 {
            log_events.push(format!(
                "SUMMARY files_checked={files_checked} replicas_created={replicas_created} bytes_synced={bytes_synced} under_replicated={under_replicated_remaining} unrecoverable={}",
                unrecoverable_files.len()
            ));
            let _ = append_sync_log(cfg_path, "SYNC", &log_events);
        }

        Ok(SyncReport {
            files_checked,
            replicas_created,
            bytes_synced,
            under_replicated_remaining,
            unrecoverable_files,
        })
    }

    /// Finds unrecoverable files with 0 surviving replicas on active disks.
    /// When `include_corrupt` is true, also verifies under-replicated non-EC files and EC chunks
    /// by reading/reconstructing and checking SHA-256 across active disks, flagging any that fail
    /// as `"corrupt"`.
    pub fn find_lost_files(&self, include_corrupt: bool) -> Vec<(String, u64, &'static str)> {
        let block_size = self.config.block_size as u64;
        let block_size_usize = self.config.block_size;
        let active_disks: Vec<DiskConfig> = self
            .config
            .active_disks()
            .into_iter()
            .cloned()
            .collect();
        let disk_blk_lens: HashMap<String, Option<u64>> = std::thread::scope(|s| {
            let handles: Vec<_> = active_disks
                .iter()
                .cloned()
                .map(|d| {
                    s.spawn(move || {
                        let len = if let Some(ep) = d.endpoint() {
                            crate::worker::remote_health(ep).ok().map(|st| st.blk_bytes)
                        } else if d.path.join(BLOCK_FILE).exists() {
                            fs::metadata(d.path.join(BLOCK_FILE))
                                .ok()
                                .map(|m| m.len())
                        } else {
                            None
                        };
                        (d.id, len)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        let disks_by_id: HashMap<&str, &DiskConfig> = active_disks
            .iter()
            .map(|d| (d.id.as_str(), d))
            .collect();

        let in_bounds_count_for = |rep_map: &BTreeMap<String, BlockExtents>| {
            rep_map
                .iter()
                .filter(|(id, blocks)| {
                    let Some(Some(blk_len)) = disk_blk_lens.get(id.as_str()) else {
                        return false;
                    };
                    blocks.iter().all(|b| (b + 1) * block_size <= *blk_len)
                })
                .count()
        };

        let has_verified_replica =
            |rep_map: &BTreeMap<String, BlockExtents>, sz: u64, sha: &str| {
                rep_map.iter().any(|(rep_id, block_ids)| {
                    let Some(disk) = disks_by_id.get(rep_id.as_str()) else {
                        return false;
                    };
                    let expanded = block_ids.to_ids();
                    if let Some(ep) = disk.endpoint() {
                        crate::worker::remote_read_blocks(ep, &expanded, sz, block_size_usize)
                            .map(|b| compute_sha256(&b) == sha)
                            .unwrap_or(false)
                    } else {
                        verify_blocks_on_disk(&disk.path, &expanded, sz, block_size_usize, sha)
                    }
                })
            };

        let target_rep = self.config.replication_factor.min(active_disks.len());
        let mut lost = Vec::new();
        for (vpath, e) in &self.metadata.files {
            if e.size == 0 {
                continue;
            }
            if e.chunks.is_empty() {
                let h = in_bounds_count_for(&e.replica_blocks);
                if h == 0 {
                    lost.push((vpath.clone(), e.size, "0-replica"));
                } else if include_corrupt
                    && h < target_rep
                    && !has_verified_replica(&e.replica_blocks, e.size, &e.sha256)
                {
                    lost.push((vpath.clone(), e.size, "corrupt"));
                }
            } else {
                let mut is_missing = false;
                let mut is_corrupt = false;
                for c in &e.chunks {
                    let h = in_bounds_count_for(&c.replica_blocks);
                    if let Some(ec) = &c.ec {
                        if h < ec.data_shards {
                            is_missing = true;
                            break;
                        } else if include_corrupt && self.read_ec_chunk(vpath, c).is_err() {
                            is_corrupt = true;
                            break;
                        }
                    } else if h == 0 {
                        is_missing = true;
                        break;
                    } else if include_corrupt
                        && h < target_rep
                        && !has_verified_replica(&c.replica_blocks, c.size, &c.sha256)
                    {
                        is_corrupt = true;
                    }
                }
                if is_missing {
                    lost.push((vpath.clone(), e.size, "0-replica"));
                } else if is_corrupt {
                    lost.push((vpath.clone(), e.size, "corrupt"));
                }
            }
        }
        lost
    }

    /// Removes metadata entries for unrecoverable files that have 0 surviving replicas on any active disk.
    pub fn prune_lost_files(&mut self, include_corrupt: bool) -> Result<(usize, u64)> {
        let lost: Vec<String> = self
            .find_lost_files(include_corrupt)
            .into_iter()
            .map(|(k, _, _)| k)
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
            let blk_len = if let Some(ep) = d.endpoint() {
                crate::worker::remote_health(ep).ok().map(|st| st.blk_bytes)
            } else if d.path.exists() {
                Some(
                    fs::metadata(d.path.join(BLOCK_FILE))
                        .map(|m| m.len())
                        .unwrap_or(0),
                )
            } else {
                None
            };
            if let Some(len) = blk_len {
                self.metadata.disk_offline_since.remove(&d.id);
                reachable_count += 1;
                if len == 0 {
                    let has_stale = self
                        .metadata
                        .allocators
                        .get(&d.id)
                        .is_some_and(|a| a.next_block > 0)
                        || self.metadata.files.values().any(|e| {
                            if e.chunks.is_empty() {
                                e.replica_blocks.contains_key(&d.id)
                            } else {
                                e.chunks.iter().any(|c| c.replica_blocks.contains_key(&d.id))
                            }
                        });
                    if has_stale {
                        self.reset_disk_for_clean_rejoin(&d.id);
                        log_events.push(format!(
                            "WIPED {} (zilog.blk=0 B; reset allocator & rebuilding replicas)",
                            d.id
                        ));
                    }
                }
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
                let rep_ok = |(id, blocks): (&String, &BlockExtents)| {
                    if !active_set.contains(id) {
                        return false;
                    }
                    let blk_len = disk_blk_lens.get(id).copied().unwrap_or(0);
                    blocks.iter().all(|b| (b + 1) * block_size_u64 <= blk_len)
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
        replica_map: &mut BTreeMap<String, BlockExtents>,
        size: u64,
        sha256: &str,
        active_ids: &[String],
        target_count: usize,
        log_events: &mut Vec<String>,
    ) -> Result<(usize, u64, bool, bool)> {
        let block_size = self.config.block_size;
        let mut healthy_blocks: BTreeMap<String, BlockExtents> = BTreeMap::new();
        let mut replicas_created = 0usize;
        let mut bytes_synced = 0u64;

        let mut bad_replicas: Vec<(String, BlockExtents)> = Vec::new();
        for (rep_id, block_ids) in replica_map.iter() {
            let expanded = block_ids.to_ids();
            let is_healthy = if let Some(disk) = self.config.disk_by_id(rep_id)
                && disk.state == DiskState::Active
            {
                if let Some(ep) = disk.endpoint() {
                    crate::worker::remote_read_blocks(ep, &expanded, size, block_size)
                        .map(|b| compute_sha256(&b) == sha256)
                        .unwrap_or(false)
                } else {
                    verify_blocks_on_disk(&disk.path, &expanded, size, block_size, sha256)
                }
            } else {
                false
            };
            if is_healthy {
                healthy_blocks.insert(rep_id.clone(), block_ids.clone());
            } else {
                bad_replicas.push((rep_id.clone(), block_ids.clone()));
            }
        }

        if healthy_blocks.is_empty() {
            // Never wipe replica pointers or free blocks when zero healthy replicas are seen
            // during a transient read/compaction race; preserve metadata for inspection/recovery.
            log_events.push(format!("UNRECOVERABLE {vpath} (0 healthy replicas; pointers preserved)"));
            return Ok((0, 0, true, true));
        }

        // Only free bad replica blocks once we have at least one verified healthy replica.
        for (bad_id, bad_blocks) in bad_replicas {
            self.metadata
                .allocators
                .entry(bad_id)
                .or_default()
                .free_extents(&bad_blocks);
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
                        healthy_blocks.insert(cand_id.clone(), BlockExtents::from(block_ids));
                        replicas_created += 1;
                        bytes_synced += size;
                        log_events.push(format!("REPAIRED {vpath} -> {cand_id} ({size}B)"));
                    }
                }
                Err(_) => {
                    // Preserve existing replica pointers on transient read failure instead of
                    // turning a temporary error into permanent 0-replica loss.
                    unrecoverable = true;
                    log_events.push(format!("UNRECOVERABLE {vpath} (read failed; pointers preserved)"));
                    return Ok((replicas_created, bytes_synced, true, unrecoverable));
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
        eprintln!("Compacting existing disk holes...");
        let mut blocks_compacted = self.compact_all_active_disk_holes()?;
        let mut skipped: HashSet<(String, Option<usize>)> = HashSet::new();

        let disk_host: HashMap<String, String> = active_ids
            .iter()
            .filter_map(|id| self.config.disk_by_id(id).map(|d| (id.clone(), d.host_key())))
            .collect();
        let mut last_progress = std::time::Instant::now();

        loop {
            // Build candidate (gap, max_id, min_id) pairs ordered by largest imbalance first.
            // If cross-host (max_id, min_id) is blocked by multi-host anti-affinity, this
            // automatically falls through to balancing disks within each host.
            let mut pairs: Vec<(usize, String, String)> = Vec::new();
            for (i, a) in active_ids.iter().enumerate() {
                for b in &active_ids[i + 1..] {
                    let la = load[a];
                    let lb = load[b];
                    if la > lb + 1 {
                        pairs.push((la - lb, a.clone(), b.clone()));
                    } else if lb > la + 1 {
                        pairs.push((lb - la, b.clone(), a.clone()));
                    }
                }
            }
            pairs.sort_by(|x, y| y.0.cmp(&x.0).then_with(|| x.1.cmp(&y.1)).then_with(|| x.2.cmp(&y.2)));

            let mut chosen_move: Option<(String, String, String, Option<usize>, u64, String, usize)> =
                None;

            for (cur_gap, max_id, min_id) in pairs {
                let max_load = load[&max_id];
                let min_load = load[&min_id];
                let min_host = disk_host.get(&min_id).map(String::as_str).unwrap_or("");

                let mut best: Option<(usize, &str, Option<usize>, u64, &str, usize)> = None;
                for entry in self.metadata.files.values() {
                    if entry.chunks.is_empty() {
                        let rep_map = &entry.replica_blocks;
                        let Some(blocks) = rep_map.get(&max_id) else {
                            continue;
                        };
                        if rep_map.contains_key(&min_id) || blocks.is_empty() {
                            continue;
                        }
                        if multi_host
                            && rep_map.keys().any(|rid| {
                                rid != &max_id
                                    && disk_host.get(rid).map(String::as_str) == Some(min_host)
                            })
                        {
                            continue;
                        }
                        let b = blocks.len();
                        let new_gap = (max_load - b).abs_diff(min_load + b);
                        if new_gap < cur_gap
                            && best.is_none_or(|(bg, _, _, _, _, _)| new_gap < bg)
                            && !skipped.contains(&(entry.virtual_path.clone(), None))
                        {
                            best = Some((
                                new_gap,
                                entry.virtual_path.as_str(),
                                None,
                                entry.size,
                                entry.sha256.as_str(),
                                b,
                            ));
                        }
                    } else {
                        for (c_idx, c) in entry.chunks.iter().enumerate() {
                            let rep_map = &c.replica_blocks;
                            let Some(blocks) = rep_map.get(&max_id) else {
                                continue;
                            };
                            if rep_map.contains_key(&min_id) || blocks.is_empty() {
                                continue;
                            }
                            if multi_host
                                && rep_map.keys().any(|rid| {
                                    rid != &max_id
                                        && disk_host.get(rid).map(String::as_str) == Some(min_host)
                                })
                            {
                                continue;
                            }
                            let b = blocks.len();
                            let new_gap = (max_load - b).abs_diff(min_load + b);
                            if new_gap < cur_gap
                                && best.is_none_or(|(bg, _, _, _, _, _)| new_gap < bg)
                                && !skipped.contains(&(entry.virtual_path.clone(), Some(c_idx)))
                            {
                                best = Some((
                                    new_gap,
                                    entry.virtual_path.as_str(),
                                    Some(c_idx),
                                    c.size,
                                    c.sha256.as_str(),
                                    b,
                                ));
                            }
                        }
                    }
                }

                if let Some((_, vp, c_idx, sz, sha, b)) = best {
                    chosen_move = Some((
                        max_id,
                        min_id,
                        vp.to_string(),
                        c_idx,
                        sz,
                        sha.to_string(),
                        b,
                    ));
                    break;
                }
            }

            let Some((max_id, min_id, vpath, chunk_idx, sz, sha, b)) = chosen_move else {
                break;
            };

            if last_progress.elapsed() >= std::time::Duration::from_secs(2) {
                eprintln!(
                    "Rebalance progress: moved={replicas_moved} ({}) | {max_id} ({}) -> {min_id} ({})",
                    super::display::format_bytes(bytes_moved),
                    super::display::format_bytes(load[&max_id] as u64 * block_size as u64),
                    super::display::format_bytes(load[&min_id] as u64 * block_size as u64),
                );
                last_progress = std::time::Instant::now();
            }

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

            let new_ext = BlockExtents::from(new_blocks);
            let target_paths: Vec<String> = if let Some(hid) = entry.hardlink_id {
                self.metadata
                    .files
                    .iter()
                    .filter(|(_, e)| e.hardlink_id == Some(hid))
                    .map(|(p, _)| p.clone())
                    .collect()
            } else {
                vec![vpath.clone()]
            };
            let mut freed_old: Option<BlockExtents> = None;
            for p in &target_paths {
                if let Some(mut_entry) = self.metadata.files.get_mut(p) {
                    let target_map = match chunk_idx {
                        None => &mut mut_entry.replica_blocks,
                        Some(idx) => &mut mut_entry.chunks[idx].replica_blocks,
                    };
                    if let Some(old_blocks) = target_map.remove(&max_id)
                        && freed_old.is_none()
                    {
                        freed_old = Some(old_blocks);
                    }
                    target_map.insert(min_id.clone(), new_ext.clone());
                }
            }
            if let Some(old_blocks) = freed_old {
                self.metadata
                    .allocators
                    .entry(max_id.clone())
                    .or_default()
                    .free_extents(&old_blocks);
            }

            *load.get_mut(&max_id).unwrap() -= b;
            *load.get_mut(&min_id).unwrap() += b;
            replicas_moved += 1;
            bytes_moved += sz;

            if replicas_moved.is_multiple_of(200) {
                self.save_and_sync_peers()?;
            }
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

    /// Streams a replica from a healthy active source disk to `dst_disk_id` in bounded 4 MiB
    /// slices while computing SHA-256 incrementally (O(4 MiB) RAM instead of O(file_size)).
    /// Frees any newly allocated destination blocks if a read/write error or checksum mismatch occurs.
    fn stream_relocate_replica(
        &mut self,
        vpath: &str,
        replica_blocks: &BTreeMap<String, BlockExtents>,
        expected_size: u64,
        expected_sha256: &str,
        dst_disk_id: &str,
    ) -> Result<Vec<u64>> {
        use sha2::{Digest, Sha256};

        const STREAM_BYTES: usize = 16 * 1024 * 1024;

        let dst_disk = self.config.disk_by_id(dst_disk_id).unwrap().clone();
        let block_size = self.config.block_size;
        let slice_blocks = (STREAM_BYTES / block_size.max(1)).max(1);

        if expected_size == 0 {
            return Ok(Vec::new());
        }

        let mut last_err = None;
        for (src_disk_id, src_extents) in replica_blocks {
            if src_disk_id == dst_disk_id {
                continue;
            }
            let Some(src_disk) = self.config.disk_by_id(src_disk_id).cloned() else {
                continue;
            };
            if src_disk.state != DiskState::Active {
                continue;
            }

            let total_blocks = src_extents.len();
            if total_blocks == 0 {
                continue;
            }

            let mut new_blocks: Vec<u64> = Vec::with_capacity(total_blocks);
            let mut hasher = Sha256::new();
            let mut remaining = expected_size;
            let mut idx = 0usize;
            let mut copy_err: Option<ZilogError> = None;

            while idx < total_blocks && remaining > 0 {
                if crate::jobs::is_cancel_requested() {
                    copy_err = Some(ZilogError::Cancelled(format!(
                        "rebalance cancelled mid-copy on '{vpath}'"
                    )));
                    break;
                }
                let end_idx = (idx + slice_blocks).min(total_blocks);
                let src_ids = src_extents.slice_ids(idx, end_idx);
                let chunk_bytes = remaining.min((src_ids.len() * block_size) as u64);

                let data = match if let Some(ep) = src_disk.endpoint() {
                    crate::worker::remote_read_blocks(ep, &src_ids, chunk_bytes, block_size)
                } else {
                    super::io::read_blocks_from_disk(&src_disk.path, &src_ids, chunk_bytes, block_size)
                        .map_err(ZilogError::Io)
                } {
                    Ok(d) => d,
                    Err(e) => {
                        copy_err = Some(e);
                        break;
                    }
                };

                hasher.update(&data);
                match self.allocate_and_write_blocks(dst_disk_id, &dst_disk, &data, block_size) {
                    Ok(mut allocated) => new_blocks.append(&mut allocated),
                    Err(e) => {
                        copy_err = Some(e);
                        break;
                    }
                }

                remaining = remaining.saturating_sub(data.len() as u64);
                idx = end_idx;
            }

            if let Some(e) = copy_err {
                if !new_blocks.is_empty() {
                    let ext = BlockExtents::from(new_blocks);
                    self.metadata
                        .allocators
                        .entry(dst_disk_id.to_string())
                        .or_default()
                        .free_extents(&ext);
                }
                if matches!(e, ZilogError::Cancelled(_)) {
                    return Err(e);
                }
                last_err = Some(e);
                continue;
            }

            let actual = format!("{:x}", hasher.finalize());
            if actual == expected_sha256 {
                return Ok(new_blocks);
            }

            if !new_blocks.is_empty() {
                let ext = BlockExtents::from(new_blocks);
                self.metadata
                    .allocators
                    .entry(dst_disk_id.to_string())
                    .or_default()
                    .free_extents(&ext);
            }
            last_err = Some(ZilogError::ChecksumMismatch {
                path: vpath.to_string(),
                disk_id: src_disk_id.clone(),
                expected: expected_sha256.to_string(),
                actual,
            });
        }

        Err(last_err.unwrap_or_else(|| ZilogError::NoHealthyReplica(vpath.to_string())))
    }

    /// Cooperative HDFS-style rebalance that syncs and relocates replicas in short micro-batches
    /// Cooperative HDFS-style online rebalance that relocates replicas using a **2-phase
    /// lock-free copy-then-commit** protocol:
    /// 1. Plan & reserve target blocks under a short lock (`< 5 ms`, cached in RAM).
    /// 2. Stream-copy & SHA-256 verify in 4 MiB slices **completely lock-free**, with optional
    ///    bandwidth throttling (`rebalance_max_mb_per_sec` in `zilog-fs.toml`, live-reloaded).
    /// 3. Re-acquire lock briefly (`< 5 ms`) to verify the file was not modified/deleted
    ///    concurrently, atomically swap replica pointers (including all hardlink siblings),
    ///    and free old blocks.
    pub fn rebalance_cooperative(config_path: impl AsRef<Path>) -> Result<RebalanceReport> {
        Self::rebalance_cooperative_with_options(config_path, false)
    }

    /// Same as [`rebalance_cooperative`], optionally skipping the final internal hole compaction
    /// phase (`--no-compact`) when the cluster is under heavy write traffic.
    pub fn rebalance_cooperative_with_options(
        config_path: impl AsRef<Path>,
        skip_compact: bool,
    ) -> Result<RebalanceReport> {
        Self::rebalance_online_with_options(config_path, skip_compact, None, true, None)
    }

    /// Online lock-free rebalance with explicit optional bandwidth cap (MiB/s), signal-handler
    /// toggle (`false` when invoked inside the Master process), and optional live progress hook.
    pub fn rebalance_online_with_options(
        config_path: impl AsRef<Path>,
        skip_compact: bool,
        max_mb_per_sec: Option<u64>,
        install_signal_handler: bool,
        on_progress: Option<&(dyn Fn(usize, u64, &str) + Sync)>,
    ) -> Result<RebalanceReport> {
        use sha2::{Digest, Sha256};

        const STREAM_BYTES: usize = 4 * 1024 * 1024;
        const YIELD_MS: u64 = 1;
        const PLAN_BATCH_MAX_MOVES: usize = 256;
        const PLAN_BATCH_MAX_BYTES: u64 = 256 * 1024 * 1024;
        const PARALLEL_MOVES: usize = 4;
        const CFG_RELOAD_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);

        struct InFlightGuard;
        impl Drop for InFlightGuard {
            fn drop(&mut self) {
                super::io::IN_FLIGHT_UPLOADS.fetch_sub(1, std::sync::atomic::Ordering::Release);
            }
        }

        fn effective_mb_per_sec(cfg_path: &Path, explicit: Option<u64>) -> u64 {
            if let Some(v) = explicit {
                return v;
            }
            if let Ok(raw) = std::env::var("ZILOG_REBALANCE_MAX_MB_PER_SEC")
                && let Ok(v) = raw.trim().parse::<u64>()
            {
                return v;
            }
            crate::config::ZilogConfig::load(cfg_path)
                .ok()
                .and_then(|c| c.rebalance_max_mb_per_sec)
                .unwrap_or(0)
        }

        let cfg_path = config_path.as_ref();
        crate::jobs::clear_cancel();
        if install_signal_handler {
            crate::jobs::install_cancel_handler();
        }

        if let Ok(Some(backup_path)) =
            crate::jobs::backup_metadata_snapshot(cfg_path, "pre-rebalance")
        {
            eprintln!("Metadata snapshot saved: {}", backup_path.display());
        }

        Self::sync_cooperative(cfg_path, true)?;

        if crate::jobs::is_cancel_requested() {
            return Err(ZilogError::Cancelled(
                "rebalance cancelled cleanly before moving replicas".into(),
            ));
        }

        let active_count = Self::with_cached_readonly(cfg_path, |zfs| {
            let cnt = zfs.config.active_disks().len();
            eprintln!(
                "Rebalancing across {} active disk(s) ({} files)...",
                cnt,
                zfs.metadata.files.len()
            );
            Ok(cnt)
        })?;
        if active_count < 2 {
            let c = if skip_compact {
                eprintln!("Skipping hole compaction (--no-compact).");
                0
            } else {
                Self::compact_all_active_disk_holes_cooperative(cfg_path)?
            };
            return Ok(RebalanceReport {
                replicas_moved: 0,
                bytes_moved: 0,
                blocks_compacted: c,
            });
        }
        let mut replicas_moved = 0usize;
        let mut bytes_moved = 0u64;
        let mut blocks_compacted = 0usize;

        struct RebalancePlanItem {
            max_id: String,
            min_id: String,
            vpath: String,
            chunk_idx: Option<usize>,
            chunk_size: u64,
            copy_bytes: u64,
            sha: String,
            ec_stripe: Option<crate::ec::EcStripe>,
            ec_shard_idx: Option<usize>,
            max_load: usize,
            min_load: usize,
            block_size: usize,
            src_rep_map: BTreeMap<String, BlockExtents>,
            dst_disk: DiskConfig,
            src_disks: HashMap<String, DiskConfig>,
        }

        let mut skipped: HashSet<(String, Option<usize>)> = HashSet::new();
        let mut last_progress = std::time::Instant::now();
        let mut last_cfg_check = std::time::Instant::now();
        let mut cached_mb_per_sec = effective_mb_per_sec(cfg_path, max_mb_per_sec);
        let throttle_clock = std::sync::Mutex::new(std::time::Instant::now());
        let mut cancelled = false;

        loop {
            if crate::jobs::is_cancel_requested() {
                cancelled = true;
                break;
            }
            if last_cfg_check.elapsed() >= CFG_RELOAD_INTERVAL {
                cached_mb_per_sec = effective_mb_per_sec(cfg_path, max_mb_per_sec);
                last_cfg_check = std::time::Instant::now();
            }

            // Phase 1: Lock-free batch planning (`with_cached_readonly` — 1 scan yields up to
            // 128 moves / 256 MiB, avoiding O(N_files) metadata scans per small file).
            let plan_batch = Self::with_cached_readonly(cfg_path, |ro| {
                let active_ids: Vec<String> = ro
                    .config
                    .active_disks()
                    .into_iter()
                    .map(|d| d.id.clone())
                    .collect();
                if active_ids.len() < 2 {
                    return Ok(Vec::new());
                }
                let block_size = ro.config.block_size;
                let mut load: HashMap<String, usize> =
                    active_ids.iter().map(|id| (id.clone(), 0usize)).collect();
                let mut seen_hl_load: HashSet<u64> = HashSet::new();
                for entry in ro.metadata.files.values() {
                    if entry.symlink_target.is_some() || entry.size == 0 {
                        continue;
                    }
                    if let Some(hid) = entry.hardlink_id
                        && !seen_hl_load.insert(hid)
                    {
                        continue;
                    }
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
                let disk_host: HashMap<String, String> = active_ids
                    .iter()
                    .filter_map(|id| ro.config.disk_by_id(id).map(|d| (id.clone(), d.host_key())))
                    .collect();
                let multi_host = {
                    let hosts: HashSet<&String> = disk_host.values().collect();
                    hosts.len() > 1
                };

                let mut pairs: Vec<(usize, String, String)> = Vec::new();
                for (i, a) in active_ids.iter().enumerate() {
                    for b in &active_ids[i + 1..] {
                        let la = load[a];
                        let lb = load[b];
                        if la > lb + 1 {
                            pairs.push((la - lb, a.clone(), b.clone()));
                        } else if lb > la + 1 {
                            pairs.push((lb - la, b.clone(), a.clone()));
                        }
                    }
                }
                pairs.sort_by(|x, y| {
                    y.0.cmp(&x.0)
                        .then_with(|| x.1.cmp(&y.1))
                        .then_with(|| x.2.cmp(&y.2))
                });

                for (cur_gap, max_id, min_id) in pairs {
                    let Some(dst_disk) = ro.config.disk_by_id(&min_id).cloned() else {
                        continue;
                    };
                    let mut cur_max = load[&max_id];
                    let mut cur_min = load[&min_id];
                    let min_host = disk_host.get(&min_id).map(String::as_str).unwrap_or("");
                    let mut seen_hl_scan: HashSet<u64> = HashSet::new();
                    let mut cands: Vec<(
                        usize,
                        &str,
                        Option<usize>,
                        u64,
                        u64,
                        &str,
                        Option<crate::ec::EcStripe>,
                        Option<usize>,
                    )> = Vec::new();

                    for entry in ro.metadata.files.values() {
                        if entry.symlink_target.is_some() || entry.size == 0 {
                            continue;
                        }
                        if let Some(hid) = entry.hardlink_id
                            && !seen_hl_scan.insert(hid)
                        {
                            continue;
                        }
                        if entry.chunks.is_empty() {
                            let rep_map = &entry.replica_blocks;
                            let Some(blocks) = rep_map.get(&max_id) else {
                                continue;
                            };
                            if rep_map.contains_key(&min_id) || blocks.is_empty() {
                                continue;
                            }
                            if multi_host
                                && rep_map.keys().any(|rid| {
                                    rid != &max_id
                                        && disk_host.get(rid).map(String::as_str) == Some(min_host)
                                })
                            {
                                continue;
                            }
                            let b = blocks.len();
                            if b < cur_gap && !skipped.contains(&(entry.virtual_path.clone(), None))
                            {
                                cands.push((
                                    b,
                                    entry.virtual_path.as_str(),
                                    None,
                                    entry.size,
                                    entry.size,
                                    entry.sha256.as_str(),
                                    None,
                                    None,
                                ));
                            }
                        } else {
                            for (c_idx, c) in entry.chunks.iter().enumerate() {
                                let rep_map = &c.replica_blocks;
                                let Some(blocks) = rep_map.get(&max_id) else {
                                    continue;
                                };
                                if rep_map.contains_key(&min_id) || blocks.is_empty() {
                                    continue;
                                }
                                if multi_host
                                    && rep_map.keys().any(|rid| {
                                        rid != &max_id
                                            && disk_host.get(rid).map(String::as_str)
                                                == Some(min_host)
                                    })
                                {
                                    continue;
                                }
                                let b = blocks.len();
                                if b >= cur_gap
                                    || skipped.contains(&(entry.virtual_path.clone(), Some(c_idx)))
                                {
                                    continue;
                                }
                                if let Some(ref stripe) = c.ec {
                                    let Some(&shard_idx) = c.ec_shard_index.get(&max_id) else {
                                        continue;
                                    };
                                    if c.ec_shard_index.contains_key(&min_id) {
                                        continue;
                                    }
                                    let expected_blocks =
                                        stripe.shard_size.div_ceil(block_size.max(1));
                                    if b != expected_blocks {
                                        continue;
                                    }
                                    cands.push((
                                        b,
                                        entry.virtual_path.as_str(),
                                        Some(c_idx),
                                        c.size,
                                        stripe.shard_size as u64,
                                        c.sha256.as_str(),
                                        Some(stripe.clone()),
                                        Some(shard_idx),
                                    ));
                                } else {
                                    cands.push((
                                        b,
                                        entry.virtual_path.as_str(),
                                        Some(c_idx),
                                        c.size,
                                        c.size,
                                        c.sha256.as_str(),
                                        None,
                                        None,
                                    ));
                                }
                            }
                        }
                    }

                    if cands.is_empty() {
                        continue;
                    }
                    // Largest eligible replicas/shards first to converge balance in minimum moves.
                    cands.sort_unstable_by(|a, b| b.0.cmp(&a.0));

                    let mut batch = Vec::new();
                    let mut batch_bytes = 0u64;
                    for (b, vp, c_idx, chunk_size, copy_bytes, sha, ec_stripe, ec_shard_idx) in
                        cands
                    {
                        if cur_max < b {
                            continue;
                        }
                        let gap_before = cur_max.abs_diff(cur_min);
                        let gap_after = (cur_max - b).abs_diff(cur_min + b);
                        if gap_after >= gap_before {
                            continue;
                        }
                        let entry = ro.metadata.files.get(vp).unwrap();
                        let rep_map = match c_idx {
                            None => entry.replica_blocks.clone(),
                            Some(idx) => entry.chunks[idx].replica_blocks.clone(),
                        };
                        let src_disks: HashMap<String, DiskConfig> = rep_map
                            .keys()
                            .filter_map(|id| {
                                ro.config
                                    .disk_by_id(id)
                                    .filter(|d| d.state == DiskState::Active)
                                    .map(|d| (id.clone(), d.clone()))
                            })
                            .collect();
                        let snap_max = cur_max;
                        let snap_min = cur_min;
                        cur_max -= b;
                        cur_min += b;
                        batch_bytes = batch_bytes.saturating_add(copy_bytes);
                        batch.push(RebalancePlanItem {
                            max_id: max_id.clone(),
                            min_id: min_id.clone(),
                            vpath: vp.to_string(),
                            chunk_idx: c_idx,
                            chunk_size,
                            copy_bytes,
                            sha: sha.to_string(),
                            ec_stripe,
                            ec_shard_idx,
                            max_load: snap_max,
                            min_load: snap_min,
                            block_size,
                            src_rep_map: rep_map,
                            dst_disk: dst_disk.clone(),
                            src_disks,
                        });
                        if batch.len() >= PLAN_BATCH_MAX_MOVES
                            || batch_bytes >= PLAN_BATCH_MAX_BYTES
                            || cur_max <= cur_min + 1
                        {
                            break;
                        }
                    }

                    if !batch.is_empty() {
                        return Ok(batch);
                    }
                }
                Ok(Vec::new())
            })?;

            if plan_batch.is_empty() {
                break;
            }

            let mut batch_iter = plan_batch.into_iter();
            loop {
                if crate::jobs::is_cancel_requested() {
                    cancelled = true;
                    break;
                }
                let sub_batch: Vec<RebalancePlanItem> =
                    batch_iter.by_ref().take(PARALLEL_MOVES).collect();
                if sub_batch.is_empty() {
                    break;
                }

                if last_cfg_check.elapsed() >= CFG_RELOAD_INTERVAL {
                    cached_mb_per_sec = effective_mb_per_sec(cfg_path, max_mb_per_sec);
                    last_cfg_check = std::time::Instant::now();
                }

                if last_progress.elapsed() >= std::time::Duration::from_secs(2)
                    && let Some(first) = sub_batch.first()
                {
                    let kind_tag = if let Some(sidx) = first.ec_shard_idx {
                        format!("EC shard#{sidx} ")
                    } else {
                        String::new()
                    };
                    let line = format!(
                        "Rebalance progress: moved={replicas_moved} ({}) | {} ({}) -> {} ({}) | moving {kind_tag}{}{}",
                        super::display::format_bytes(bytes_moved),
                        first.max_id,
                        super::display::format_bytes(
                            first.max_load as u64 * first.block_size as u64
                        ),
                        first.min_id,
                        super::display::format_bytes(
                            first.min_load as u64 * first.block_size as u64
                        ),
                        super::display::format_bytes(first.copy_bytes),
                        if cached_mb_per_sec > 0 {
                            format!(" [throttle={} MiB/s]", cached_mb_per_sec)
                        } else {
                            String::new()
                        }
                    );
                    eprintln!("{line}");
                    if let Some(cb) = on_progress {
                        cb(replicas_moved, bytes_moved, &line);
                    }
                    last_progress = std::time::Instant::now();
                }

                // Phase 2a: Single short lock (< 2 ms) — reserve destination blocks for the whole
                // sub-batch under IN_FLIGHT_UPLOADS.
                super::io::IN_FLIGHT_UPLOADS.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                let _in_flight = InFlightGuard;

                let reserved_batch: Vec<(RebalancePlanItem, Vec<u64>)> = {
                    let _lock = Self::lock_cluster(cfg_path)?;
                    Self::with_cached_mut(cfg_path, |zfs| {
                        let mut out = Vec::with_capacity(sub_batch.len());
                        for item in sub_batch {
                            let num_blocks =
                                (item.copy_bytes as usize).div_ceil(item.block_size.max(1));
                            let ids = zfs
                                .metadata
                                .allocators
                                .entry(item.min_id.clone())
                                .or_default()
                                .allocate(num_blocks);
                            out.push((item, ids));
                        }
                        Ok(out)
                    })?
                };

                // Phase 2b: 100% LOCK-FREE parallel streaming read -> verify -> write with shared
                // global bandwidth pacing.
                let cur_mb_per_sec = cached_mb_per_sec;
                let throttle_ref = &throttle_clock;
                let copy_results: Vec<(RebalancePlanItem, Vec<u64>, bool, Option<ZilogError>)> =
                    std::thread::scope(|s| {
                        let handles: Vec<_> = reserved_batch
                            .into_iter()
                            .map(|(item, reserved_blocks)| {
                                s.spawn(move || {
                                    let slice_blocks =
                                        (STREAM_BYTES / item.block_size.max(1)).max(1);
                                    let mut copy_ok = false;
                                    let mut last_err: Option<ZilogError> = None;

                                    for (src_disk_id, src_extents) in &item.src_rep_map {
                                        if src_disk_id == &item.min_id {
                                            continue;
                                        }
                                        if item.ec_shard_idx.is_some()
                                            && src_disk_id != &item.max_id
                                        {
                                            continue;
                                        }
                                        let Some(src_disk) = item.src_disks.get(src_disk_id) else {
                                            continue;
                                        };
                                        let total_blocks = src_extents.len();
                                        if total_blocks == 0
                                            || total_blocks != reserved_blocks.len()
                                        {
                                            continue;
                                        }

                                        let mut hasher = Sha256::new();
                                        let mut remaining = item.copy_bytes;
                                        let mut idx = 0usize;
                                        let mut slice_err: Option<ZilogError> = None;

                                        while idx < total_blocks && remaining > 0 {
                                            if crate::jobs::is_cancel_requested() {
                                                slice_err = Some(ZilogError::Cancelled(format!(
                                                    "rebalance cancelled mid-copy on '{}'",
                                                    item.vpath
                                                )));
                                                break;
                                            }
                                            let end_idx = (idx + slice_blocks).min(total_blocks);
                                            let src_ids = src_extents.slice_ids(idx, end_idx);
                                            let dst_ids = &reserved_blocks[idx..end_idx];
                                            let chunk_bytes = remaining
                                                .min((src_ids.len() * item.block_size) as u64);

                                            let data = match if let Some(ep) = src_disk.endpoint()
                                            {
                                                crate::worker::remote_read_blocks(
                                                    ep,
                                                    &src_ids,
                                                    chunk_bytes,
                                                    item.block_size,
                                                )
                                            } else {
                                                super::io::read_blocks_from_disk(
                                                    &src_disk.path,
                                                    &src_ids,
                                                    chunk_bytes,
                                                    item.block_size,
                                                )
                                                .map_err(ZilogError::Io)
                                            } {
                                                Ok(d) => d,
                                                Err(e) => {
                                                    slice_err = Some(e);
                                                    break;
                                                }
                                            };

                                            if data.len() as u64 != chunk_bytes {
                                                slice_err = Some(ZilogError::Io(
                                                    std::io::Error::new(
                                                        std::io::ErrorKind::UnexpectedEof,
                                                        format!(
                                                            "short read during rebalance on '{}' from {src_disk_id}: got {} of {chunk_bytes} bytes",
                                                            item.vpath,
                                                            data.len()
                                                        ),
                                                    ),
                                                ));
                                                break;
                                            }

                                            if item.ec_shard_idx.is_none() {
                                                hasher.update(&data);
                                            }
                                            let write_res =
                                                if let Some(ep) = item.dst_disk.endpoint() {
                                                    crate::worker::remote_write_blocks(
                                                        ep,
                                                        dst_ids,
                                                        &data,
                                                        item.block_size,
                                                    )
                                                } else {
                                                    super::io::write_blocks_to_disk(
                                                        &item.dst_disk.path,
                                                        dst_ids,
                                                        &data,
                                                        item.block_size,
                                                    )
                                                };
                                            if let Err(e) = write_res {
                                                slice_err = Some(e);
                                                break;
                                            }

                                            remaining =
                                                remaining.saturating_sub(data.len() as u64);
                                            idx = end_idx;

                                            // Global bandwidth pacer shared across parallel workers.
                                            if cur_mb_per_sec > 0 && !data.is_empty() {
                                                let expected_us = (data.len() as u128 * 1_000_000)
                                                    / (cur_mb_per_sec as u128 * 1024 * 1024);
                                                let dur =
                                                    std::time::Duration::from_micros(expected_us as u64);
                                                let target = {
                                                    let mut clk = throttle_ref
                                                        .lock()
                                                        .unwrap_or_else(|e| e.into_inner());
                                                    let now = std::time::Instant::now();
                                                    let next = (*clk).max(now) + dur;
                                                    *clk = next;
                                                    next
                                                };
                                                while let Some(rem) =
                                                    target.checked_duration_since(
                                                        std::time::Instant::now(),
                                                    )
                                                {
                                                    if rem.is_zero()
                                                        || crate::jobs::is_cancel_requested()
                                                    {
                                                        break;
                                                    }
                                                    std::thread::sleep(rem.min(
                                                        std::time::Duration::from_millis(50),
                                                    ));
                                                }
                                            }
                                        }

                                        if let Some(e) = slice_err {
                                            if matches!(e, ZilogError::Cancelled(_)) {
                                                last_err = Some(e);
                                                break;
                                            }
                                            last_err = Some(e);
                                            continue;
                                        }

                                        if item.ec_shard_idx.is_some() {
                                            if remaining == 0 {
                                                copy_ok = true;
                                                break;
                                            }
                                        } else {
                                            let actual = format!("{:x}", hasher.finalize());
                                            if actual == item.sha {
                                                copy_ok = true;
                                                break;
                                            }
                                            last_err = Some(ZilogError::ChecksumMismatch {
                                                path: item.vpath.clone(),
                                                disk_id: src_disk_id.clone(),
                                                expected: item.sha.clone(),
                                                actual,
                                            });
                                        }
                                    }

                                    (item, reserved_blocks, copy_ok, last_err)
                                })
                            })
                            .collect();
                        handles.into_iter().map(|h| h.join().unwrap()).collect()
                    });

                // Phase 3: Single short lock (< 5 ms) — commit verified items & roll back any
                // failed, cancelled, or concurrently modified items cleanly.
                let (batch_committed_count, batch_committed_bytes, batch_cancelled, batch_skipped) = {
                    let _lock = Self::lock_cluster(cfg_path)?;
                    Self::with_cached_mut(cfg_path, |zfs| {
                        let mut c_count = 0usize;
                        let mut c_bytes = 0u64;
                        let mut any_cancelled = false;
                        let mut new_skipped: Vec<(String, Option<usize>)> = Vec::new();

                        for (item, reserved_blocks, copy_ok, last_err) in copy_results {
                            let new_ext = BlockExtents::from(reserved_blocks);
                            if !copy_ok {
                                zfs.metadata
                                    .allocators
                                    .entry(item.min_id.clone())
                                    .or_default()
                                    .free_extents(&new_ext);
                                if matches!(last_err, Some(ZilogError::Cancelled(_))) {
                                    any_cancelled = true;
                                } else {
                                    eprintln!(
                                        "Warning: skipping unrecoverable '{}' during rebalance: {}",
                                        item.vpath,
                                        last_err
                                            .map(|e| e.to_string())
                                            .unwrap_or_else(|| "no healthy replica".into())
                                    );
                                    new_skipped.push((item.vpath, item.chunk_idx));
                                }
                                continue;
                            }

                            let still_matches = zfs.metadata.files.get(&item.vpath).is_some_and(|e| {
                                match item.chunk_idx {
                                    None => {
                                        e.chunks.is_empty()
                                            && e.size == item.chunk_size
                                            && e.sha256 == item.sha
                                            && e.replica_blocks.get(&item.max_id)
                                                == item.src_rep_map.get(&item.max_id)
                                            && !e.replica_blocks.contains_key(&item.min_id)
                                    }
                                    Some(idx) => e.chunks.get(idx).is_some_and(|c| {
                                        c.size == item.chunk_size
                                            && c.sha256 == item.sha
                                            && c.ec == item.ec_stripe
                                            && c.replica_blocks.get(&item.max_id)
                                                == item.src_rep_map.get(&item.max_id)
                                            && !c.replica_blocks.contains_key(&item.min_id)
                                            && match item.ec_shard_idx {
                                                None => c.ec_shard_index.is_empty(),
                                                Some(sidx) => {
                                                    c.ec_shard_index.get(&item.max_id) == Some(&sidx)
                                                        && !c.ec_shard_index.contains_key(&item.min_id)
                                                }
                                            }
                                    }),
                                }
                            });

                            if !still_matches {
                                // Concurrent write/delete/defrag modified this file while we copied; discard cleanly.
                                zfs.metadata
                                    .allocators
                                    .entry(item.min_id.clone())
                                    .or_default()
                                    .free_extents(&new_ext);
                                continue;
                            }

                            let hardlink_id =
                                zfs.metadata.files.get(&item.vpath).and_then(|e| e.hardlink_id);
                            let target_paths: Vec<String> = if let Some(hid) = hardlink_id {
                                zfs.metadata
                                    .files
                                    .iter()
                                    .filter(|(_, e)| e.hardlink_id == Some(hid))
                                    .map(|(p, _)| p.clone())
                                    .collect()
                            } else {
                                vec![item.vpath.clone()]
                            };

                            let mut freed_old: Option<BlockExtents> = None;
                            for p in &target_paths {
                                if let Some(mut_entry) = zfs.metadata.files.get_mut(p) {
                                    let target_map = match item.chunk_idx {
                                        None => &mut mut_entry.replica_blocks,
                                        Some(idx) => &mut mut_entry.chunks[idx].replica_blocks,
                                    };
                                    if let Some(old_blocks) = target_map.remove(&item.max_id)
                                        && freed_old.is_none()
                                    {
                                        freed_old = Some(old_blocks);
                                    }
                                    target_map.insert(item.min_id.clone(), new_ext.clone());
                                    if let (Some(idx), Some(sidx)) =
                                        (item.chunk_idx, item.ec_shard_idx)
                                    {
                                        mut_entry.chunks[idx].ec_shard_index.remove(&item.max_id);
                                        mut_entry.chunks[idx]
                                            .ec_shard_index
                                            .insert(item.min_id.clone(), sidx);
                                    }
                                }
                            }
                            if let Some(old_blocks) = freed_old {
                                zfs.metadata
                                    .allocators
                                    .entry(item.max_id.clone())
                                    .or_default()
                                    .free_extents(&old_blocks);
                            }

                            for p in &target_paths {
                                zfs.save_file_and_sync_peers(p, true)?;
                            }
                            c_count += 1;
                            c_bytes = c_bytes.saturating_add(item.copy_bytes);
                        }

                        Ok((c_count, c_bytes, any_cancelled, new_skipped))
                    })?
                };

                drop(_in_flight);

                replicas_moved += batch_committed_count;
                bytes_moved += batch_committed_bytes;
                for s in batch_skipped {
                    skipped.insert(s);
                }
                if batch_cancelled {
                    cancelled = true;
                    break;
                }
                if YIELD_MS > 0 {
                    std::thread::sleep(std::time::Duration::from_millis(YIELD_MS));
                }
            }
            if cancelled {
                break;
            }
        }

        if cancelled {
            let msg = format!(
                "rebalance cancelled cleanly (replicas_moved={replicas_moved}, bytes_moved={})",
                super::display::format_bytes(bytes_moved)
            );
            eprintln!("{msg}");
            if let Some(cb) = on_progress {
                cb(replicas_moved, bytes_moved, &msg);
            }
            let _ = append_sync_log(cfg_path, "REBALANCE", &[format!("CANCELLED {msg}")]);
            return Err(ZilogError::Cancelled(msg));
        }

        if skip_compact {
            eprintln!("Skipping hole compaction (--no-compact).");
        } else {
            eprintln!("Compacting disk holes online (lock-free, throttled) after rebalance...");
            blocks_compacted += Self::compact_all_active_disk_holes_online(
                cfg_path,
                max_mb_per_sec,
                on_progress,
            )?;
        }

        let _ = append_sync_log(
            cfg_path,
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

    /// Online 2-phase lock-free extent defragmentation:
    /// Collapses fragmented replicas (`blocks.runs.len() >= min_runs`) into a single contiguous
    /// extent `[start, len]` on the same disk via copy-on-write + SHA-256 verification.
    /// - Old blocks are never modified or truncated before atomic pointer swap (0 missing blocks
    ///   even on cancel or crash).
    /// - Hardlink siblings are updated atomically before freeing old blocks.
    /// - Paced by live-reloaded `rebalance_max_mb_per_sec` (or explicit `max_mb_per_sec`).
    pub fn defrag_online_with_options(
        config_path: impl AsRef<Path>,
        min_runs: usize,
        max_mb_per_sec: Option<u64>,
        install_signal_handler: bool,
        on_progress: Option<&(dyn Fn(usize, u64, &str) + Sync)>,
    ) -> Result<super::DefragReport> {
        use sha2::{Digest, Sha256};

        const STREAM_BYTES: usize = 4 * 1024 * 1024;
        const YIELD_MS: u64 = 2;
        const PLAN_BATCH_MAX: usize = 128;
        const PLAN_BATCH_MAX_BYTES: u64 = 256 * 1024 * 1024;
        const CFG_RELOAD_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);

        struct InFlightGuard;
        impl Drop for InFlightGuard {
            fn drop(&mut self) {
                super::io::IN_FLIGHT_UPLOADS.fetch_sub(1, std::sync::atomic::Ordering::Release);
            }
        }

        fn effective_mb_per_sec(cfg_path: &Path, explicit: Option<u64>) -> u64 {
            if let Some(v) = explicit {
                return v;
            }
            if let Ok(raw) = std::env::var("ZILOG_REBALANCE_MAX_MB_PER_SEC")
                && let Ok(v) = raw.trim().parse::<u64>()
            {
                return v;
            }
            crate::config::ZilogConfig::load(cfg_path)
                .ok()
                .and_then(|c| c.rebalance_max_mb_per_sec)
                .unwrap_or(0)
        }

        let cfg_path = config_path.as_ref();
        let threshold = min_runs.max(2);
        crate::jobs::clear_cancel();
        if install_signal_handler {
            crate::jobs::install_cancel_handler();
        }

        let mut replicas_defragged = 0usize;
        let mut extents_before = 0usize;
        let mut extents_after = 0usize;
        let mut bytes_moved = 0u64;
        let mut skipped: HashSet<(String, Option<usize>, String)> = HashSet::new();
        let mut last_progress = std::time::Instant::now();
        let mut last_cfg_check = std::time::Instant::now();
        let mut cached_mb_per_sec = effective_mb_per_sec(cfg_path, max_mb_per_sec);
        let mut cancelled = false;

        loop {
            if crate::jobs::is_cancel_requested() {
                cancelled = true;
                break;
            }
            if last_cfg_check.elapsed() >= CFG_RELOAD_INTERVAL {
                cached_mb_per_sec = effective_mb_per_sec(cfg_path, max_mb_per_sec);
                last_cfg_check = std::time::Instant::now();
            }

            // Phase 1: Lock-free batch planning (`with_cached_readonly`).
            let plan_batch = Self::with_cached_readonly(cfg_path, |ro| {
                let block_size = ro.config.block_size;
                let active_disks: HashMap<String, DiskConfig> = ro
                    .config
                    .active_disks()
                    .into_iter()
                    .map(|d| (d.id.clone(), d.clone()))
                    .collect();
                let mut seen_hl: HashSet<u64> = HashSet::new();
                let mut cands: Vec<(usize, String, Option<usize>, String, u64, String, BlockExtents)> =
                    Vec::new();

                for entry in ro.metadata.files.values() {
                    if entry.symlink_target.is_some() || entry.size == 0 {
                        continue;
                    }
                    if let Some(hid) = entry.hardlink_id
                        && !seen_hl.insert(hid)
                    {
                        continue;
                    }
                    if entry.chunks.is_empty() {
                        for (disk_id, blocks) in &entry.replica_blocks {
                            if blocks.runs.len() >= threshold
                                && active_disks.contains_key(disk_id)
                                && !skipped.contains(&(
                                    entry.virtual_path.clone(),
                                    None,
                                    disk_id.clone(),
                                ))
                            {
                                cands.push((
                                    blocks.runs.len(),
                                    entry.virtual_path.clone(),
                                    None,
                                    disk_id.clone(),
                                    entry.size,
                                    entry.sha256.clone(),
                                    blocks.clone(),
                                ));
                            }
                        }
                    } else {
                        for (c_idx, c) in entry.chunks.iter().enumerate() {
                            if c.ec.is_some() {
                                continue;
                            }
                            for (disk_id, blocks) in &c.replica_blocks {
                                if blocks.runs.len() >= threshold
                                    && active_disks.contains_key(disk_id)
                                    && !skipped.contains(&(
                                        entry.virtual_path.clone(),
                                        Some(c_idx),
                                        disk_id.clone(),
                                    ))
                                {
                                    cands.push((
                                        blocks.runs.len(),
                                        entry.virtual_path.clone(),
                                        Some(c_idx),
                                        disk_id.clone(),
                                        c.size,
                                        c.sha256.clone(),
                                        blocks.clone(),
                                    ));
                                }
                            }
                        }
                    }
                }

                // Most fragmented replicas first so RAM/meta shrinks fastest.
                cands.sort_unstable_by(|a, b| b.0.cmp(&a.0));

                let mut batch = Vec::new();
                let mut batch_bytes = 0u64;
                for (runs_len, vp, c_idx, disk_id, sz, sha, src_ext) in cands {
                    let Some(disk_cfg) = active_disks.get(&disk_id).cloned() else {
                        continue;
                    };
                    batch_bytes = batch_bytes.saturating_add(sz);
                    batch.push((
                        runs_len,
                        vp,
                        c_idx,
                        disk_id,
                        sz,
                        sha,
                        src_ext,
                        disk_cfg,
                        block_size,
                    ));
                    if batch.len() >= PLAN_BATCH_MAX || batch_bytes >= PLAN_BATCH_MAX_BYTES {
                        break;
                    }
                }
                Ok(batch)
            })?;

            if plan_batch.is_empty() {
                break;
            }

            for (runs_len, vpath, chunk_idx, disk_id, sz, sha, src_ext, disk_cfg, block_size) in
                plan_batch
            {
                if crate::jobs::is_cancel_requested() {
                    cancelled = true;
                    break;
                }
                if last_cfg_check.elapsed() >= CFG_RELOAD_INTERVAL {
                    cached_mb_per_sec = effective_mb_per_sec(cfg_path, max_mb_per_sec);
                    last_cfg_check = std::time::Instant::now();
                }

                if last_progress.elapsed() >= std::time::Duration::from_secs(2) {
                    let line = format!(
                        "Defrag progress: defragged={replicas_defragged} ({}) | extents {extents_before}->{extents_after} | {disk_id} {vpath} ({runs_len} runs, {}){}",
                        super::display::format_bytes(bytes_moved),
                        super::display::format_bytes(sz),
                        if cached_mb_per_sec > 0 {
                            format!(" [throttle={} MiB/s]", cached_mb_per_sec)
                        } else {
                            String::new()
                        }
                    );
                    eprintln!("{line}");
                    if let Some(cb) = on_progress {
                        cb(replicas_defragged, bytes_moved, &line);
                    }
                    last_progress = std::time::Instant::now();
                }

                let total_blocks = src_ext.len();
                if total_blocks == 0 {
                    continue;
                }

                // Phase 2a: Short lock (< 2 ms) — allocate 1 contiguous run on the same disk.
                super::io::IN_FLIGHT_UPLOADS.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                let _in_flight = InFlightGuard;

                let reserved_blocks: Vec<u64> = {
                    let _lock = Self::lock_cluster(cfg_path)?;
                    Self::with_cached_mut(cfg_path, |zfs| {
                        Ok(zfs
                            .metadata
                            .allocators
                            .entry(disk_id.clone())
                            .or_default()
                            .allocate_contiguous(total_blocks))
                    })?
                };

                // Phase 2b: 100% LOCK-FREE streaming read -> SHA-256 -> contiguous write + throttle.
                let slice_blocks = (STREAM_BYTES / block_size.max(1)).max(1);
                let mut hasher = Sha256::new();
                let mut remaining = sz;
                let mut idx = 0usize;
                let mut copy_err: Option<ZilogError> = None;

                while idx < total_blocks && remaining > 0 {
                    if crate::jobs::is_cancel_requested() {
                        copy_err = Some(ZilogError::Cancelled(format!(
                            "defrag cancelled mid-copy on '{vpath}'"
                        )));
                        break;
                    }
                    let slice_start = std::time::Instant::now();
                    let end_idx = (idx + slice_blocks).min(total_blocks);
                    let src_ids = src_ext.slice_ids(idx, end_idx);
                    let dst_ids = &reserved_blocks[idx..end_idx];
                    let chunk_bytes = remaining.min((src_ids.len() * block_size) as u64);

                    let data = match if let Some(ep) = disk_cfg.endpoint() {
                        crate::worker::remote_read_blocks(ep, &src_ids, chunk_bytes, block_size)
                    } else {
                        super::io::read_blocks_from_disk(
                            &disk_cfg.path,
                            &src_ids,
                            chunk_bytes,
                            block_size,
                        )
                        .map_err(ZilogError::Io)
                    } {
                        Ok(d) => d,
                        Err(e) => {
                            copy_err = Some(e);
                            break;
                        }
                    };

                    hasher.update(&data);
                    let write_res = if let Some(ep) = disk_cfg.endpoint() {
                        crate::worker::remote_write_blocks(ep, dst_ids, &data, block_size)
                    } else {
                        super::io::write_blocks_to_disk(&disk_cfg.path, dst_ids, &data, block_size)
                    };
                    if let Err(e) = write_res {
                        copy_err = Some(e);
                        break;
                    }

                    remaining = remaining.saturating_sub(data.len() as u64);
                    idx = end_idx;

                    if last_cfg_check.elapsed() >= CFG_RELOAD_INTERVAL {
                        cached_mb_per_sec = effective_mb_per_sec(cfg_path, max_mb_per_sec);
                        last_cfg_check = std::time::Instant::now();
                    }
                    if cached_mb_per_sec > 0 && !data.is_empty() {
                        let expected_us = (data.len() as u128 * 1_000_000)
                            / (cached_mb_per_sec as u128 * 1024 * 1024);
                        let expected = std::time::Duration::from_micros(expected_us as u64);
                        let elapsed = slice_start.elapsed();
                        if elapsed < expected {
                            let mut to_sleep = expected - elapsed;
                            while !to_sleep.is_zero() {
                                if crate::jobs::is_cancel_requested() {
                                    break;
                                }
                                let step = to_sleep.min(std::time::Duration::from_millis(50));
                                std::thread::sleep(step);
                                to_sleep = to_sleep.saturating_sub(step);
                            }
                        }
                    }
                }

                let sha_ok = copy_err.is_none() && format!("{:x}", hasher.finalize()) == sha;
                if !sha_ok {
                    let ext = BlockExtents::from(reserved_blocks);
                    if let Ok(_lock) = Self::lock_cluster(cfg_path) {
                        let _ = Self::with_cached_mut(cfg_path, |zfs| {
                            zfs.metadata
                                .allocators
                                .entry(disk_id.clone())
                                .or_default()
                                .free_extents(&ext);
                            Ok(())
                        });
                    }
                    if matches!(copy_err, Some(ZilogError::Cancelled(_))) {
                        cancelled = true;
                        break;
                    }
                    eprintln!(
                        "Warning: skipping '{vpath}' ({disk_id}) during defrag: {}",
                        copy_err
                            .map(|e| e.to_string())
                            .unwrap_or_else(|| "SHA-256 mismatch".into())
                    );
                    skipped.insert((vpath, chunk_idx, disk_id));
                    continue;
                }

                // Phase 3: Short lock (< 5 ms) — verify unchanged, atomically swap pointer across
                // primary + all hardlink siblings, and free old fragmented blocks once.
                let new_ext = BlockExtents::from(reserved_blocks);
                let new_runs = new_ext.runs.len();
                let committed = {
                    let _lock = Self::lock_cluster(cfg_path)?;
                    Self::with_cached_mut(cfg_path, |zfs| {
                        let still_matches = zfs.metadata.files.get(&vpath).is_some_and(|e| {
                            match chunk_idx {
                                None => {
                                    e.chunks.is_empty()
                                        && e.size == sz
                                        && e.sha256 == sha
                                        && e.replica_blocks
                                            .get(&disk_id)
                                            .is_some_and(|b| b.runs.len() >= threshold)
                                }
                                Some(cidx) => e.chunks.get(cidx).is_some_and(|c| {
                                    c.size == sz
                                        && c.sha256 == sha
                                        && c.replica_blocks
                                            .get(&disk_id)
                                            .is_some_and(|b| b.runs.len() >= threshold)
                                }),
                            }
                        });

                        if !still_matches {
                            zfs.metadata
                                .allocators
                                .entry(disk_id.clone())
                                .or_default()
                                .free_extents(&new_ext);
                            return Ok(false);
                        }

                        let hardlink_id = zfs.metadata.files.get(&vpath).and_then(|e| e.hardlink_id);
                        let target_paths: Vec<String> = if let Some(hid) = hardlink_id {
                            zfs.metadata
                                .files
                                .iter()
                                .filter(|(_, e)| e.hardlink_id == Some(hid))
                                .map(|(p, _)| p.clone())
                                .collect()
                        } else {
                            vec![vpath.clone()]
                        };

                        let mut freed_old: Option<BlockExtents> = None;
                        for p in &target_paths {
                            if let Some(mut_entry) = zfs.metadata.files.get_mut(p) {
                                let target_map = match chunk_idx {
                                    None => &mut mut_entry.replica_blocks,
                                    Some(cidx) => &mut mut_entry.chunks[cidx].replica_blocks,
                                };
                                if let Some(old_blocks) =
                                    target_map.insert(disk_id.clone(), new_ext.clone())
                                    && freed_old.is_none()
                                {
                                    freed_old = Some(old_blocks);
                                }
                            }
                        }
                        if let Some(old_blocks) = freed_old {
                            zfs.metadata
                                .allocators
                                .entry(disk_id.clone())
                                .or_default()
                                .free_extents(&old_blocks);
                        }

                        for p in &target_paths {
                            zfs.save_file_and_sync_peers(p, true)?;
                        }
                        Ok(true)
                    })?
                };

                drop(_in_flight);

                if committed {
                    replicas_defragged += 1;
                    extents_before += runs_len;
                    extents_after += new_runs;
                    bytes_moved += sz;
                }
                std::thread::sleep(std::time::Duration::from_millis(YIELD_MS));
            }
            if cancelled {
                break;
            }
        }

        if cancelled {
            let msg = format!(
                "defrag cancelled cleanly (replicas_defragged={replicas_defragged}, extents={extents_before}->{extents_after}, bytes_moved={})",
                super::display::format_bytes(bytes_moved)
            );
            eprintln!("{msg}");
            if let Some(cb) = on_progress {
                cb(replicas_defragged, bytes_moved, &msg);
            }
            let _ = append_sync_log(cfg_path, "DEFRAG", &[format!("CANCELLED {msg}")]);
            return Err(ZilogError::Cancelled(msg));
        }

        let _ = append_sync_log(
            cfg_path,
            "DEFRAG",
            &[format!(
                "SUMMARY replicas_defragged={replicas_defragged} extents={extents_before}->{extents_after} bytes_moved={bytes_moved}"
            )],
        );

        Ok(super::DefragReport {
            replicas_defragged,
            extents_before,
            extents_after,
            bytes_moved,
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
        let free_map: Option<HashMap<String, u64>> = if self.config.balance_by_free_space {
            let block_size = self.config.block_size as u64;
            let mut m = HashMap::with_capacity(pool.len());
            for id in pool {
                let Some(disk) = self.config.disk_by_id(id) else {
                    continue;
                };
                let avail = if let Some(ep) = disk.endpoint() {
                    super::io::peek_cached_remote_health(ep).flatten()
                } else {
                    stat_fs_bytes(&disk.path).1
                };
                if let Some(a) = avail {
                    let pending = (extra_load.get(id).copied().unwrap_or(0) as u64)
                        .saturating_mul(block_size);
                    m.insert(id.clone(), a.saturating_sub(pending));
                }
            }
            Some(m)
        } else {
            None
        };
        self.select_target_disks_with_free_override(
            pool,
            exclude,
            count,
            extra_load,
            free_map.as_ref(),
        )
    }

    /// Selects up to `count` target disks from `pool` excluding `exclude`.
    /// When `free_bytes` is `Some`, prefers disks with the largest remaining free bytes
    /// (after distinct-host preference), falling back to lowest block load when free space
    /// is unknown. When `free_bytes` is `None`, preserves the classic lowest-block-load order.
    pub fn select_target_disks_with_free_override(
        &self,
        pool: &[String],
        exclude: &[String],
        count: usize,
        extra_load: &HashMap<String, usize>,
        free_bytes: Option<&HashMap<String, u64>>,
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
                // Prefer a distinct host first (false < true).
                ha.cmp(&hb)
                    .then_with(|| {
                        if let Some(fm) = free_bytes {
                            match (fm.get(a.as_str()), fm.get(b.as_str())) {
                                // Largest remaining free space first (descending).
                                (Some(fa), Some(fb)) => fb.cmp(fa),
                                // Prefer disks with known free space over unknown.
                                (Some(_), None) => std::cmp::Ordering::Less,
                                (None, Some(_)) => std::cmp::Ordering::Greater,
                                (None, None) => std::cmp::Ordering::Equal,
                            }
                        } else {
                            std::cmp::Ordering::Equal
                        }
                    })
                    .then_with(|| la.cmp(&lb))
                    .then_with(|| a.cmp(b))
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

        // Compute the highest live referenced block (+1) per disk so we NEVER truncate
        // `zilog.blk` below any live file's blocks even if `free_blocks` was stale.
        let mut min_required_blocks: HashMap<String, u64> = HashMap::new();
        for entry in self.metadata.files.values() {
            for (disk_id, blocks) in &entry.replica_blocks {
                if let Some(mx) = blocks.iter().max() {
                    let e = min_required_blocks.entry(disk_id.clone()).or_insert(0);
                    if mx + 1 > *e {
                        *e = mx + 1;
                    }
                }
            }
            for chunk in &entry.chunks {
                for (disk_id, blocks) in &chunk.replica_blocks {
                    if let Some(mx) = blocks.iter().max() {
                        let e = min_required_blocks.entry(disk_id.clone()).or_insert(0);
                        if mx + 1 > *e {
                            *e = mx + 1;
                        }
                    }
                }
            }
        }

        for disk in active {
            let Some(alloc) = self.metadata.allocators.get_mut(&disk.id) else {
                continue;
            };
            let min_req = min_required_blocks.get(&disk.id).copied().unwrap_or(0);
            if alloc.next_block < min_req {
                alloc.next_block = min_req;
            }
            let old_blocks = alloc.next_block;
            let new_blocks = alloc.compact_tail().max(min_req);
            if alloc.next_block < min_req {
                alloc.next_block = min_req;
            }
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
        const COMPACT_BATCH_BLOCKS: usize = 16_384;
        let active: Vec<DiskConfig> = self.config.active_disks().into_iter().cloned().collect();
        let mut moved_blocks = 0usize;

        for disk in active {
            if crate::jobs::is_cancel_requested() {
                eprintln!(
                    "Compaction cancelled cleanly before disk {} (moved {moved_blocks} blocks so far)",
                    disk.id
                );
                return Err(ZilogError::Cancelled(format!(
                    "compaction cancelled cleanly before disk {} (blocks_compacted={moved_blocks})",
                    disk.id
                )));
            }
            loop {
                let (batch_moved, has_more) =
                    self.compact_disk_holes_batch(&disk, COMPACT_BATCH_BLOCKS)?;
                moved_blocks += batch_moved;
                if !has_more || batch_moved == 0 {
                    break;
                }
            }
        }

        Ok(moved_blocks)
    }

    /// Cooperative online lock-free hole compaction (2-phase copy-then-swap):
    /// 1. Phase 1 (short lock `< 5 ms`, under `IN_FLIGHT_UPLOADS`): reserve up to `4,096`
    ///    low free destination slots (`dst_blk`) and record the immutable owner SHA-256 of each
    ///    tail `src_blk`. Keeps `src_blk` live & untruncated for concurrent readers.
    /// 2. Phase 2 (**100% lock-free**): copy `src_blk -> dst_blk` on the worker disk without
    ///    truncating, paced by live-reloaded `rebalance_max_mb_per_sec`.
    /// 3. Phase 3 (short lock `< 5 ms`): verify each `src_blk` is still owned by the same
    ///    SHA-256 (skipping any block concurrently freed & reallocated to new data), atomically
    ///    swap pointers across all files & hardlink siblings, append incremental edits (no full
    ///    `redb` dump), trim trailing free blocks, and truncate `zilog.blk`.
    pub fn compact_all_active_disk_holes_cooperative(
        config_path: impl AsRef<Path>,
    ) -> Result<usize> {
        Self::compact_all_active_disk_holes_online(config_path, None, None)
    }

    pub fn compact_all_active_disk_holes_online(
        config_path: impl AsRef<Path>,
        max_mb_per_sec: Option<u64>,
        on_progress: Option<&(dyn Fn(usize, u64, &str) + Sync)>,
    ) -> Result<usize> {
        const COMPACT_BATCH_BLOCKS: usize = 4_096; // 16 MiB at 4 KiB blocks
        const COMPACT_YIELD_MS: u64 = 10;
        const CFG_RELOAD_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);

        struct InFlightGuard;
        impl Drop for InFlightGuard {
            fn drop(&mut self) {
                super::io::IN_FLIGHT_UPLOADS.fetch_sub(1, std::sync::atomic::Ordering::Release);
            }
        }

        fn effective_mb_per_sec(cfg_path: &Path, explicit: Option<u64>) -> u64 {
            if let Some(v) = explicit {
                return v;
            }
            if let Ok(raw) = std::env::var("ZILOG_REBALANCE_MAX_MB_PER_SEC")
                && let Ok(v) = raw.trim().parse::<u64>()
            {
                return v;
            }
            crate::config::ZilogConfig::load(cfg_path)
                .ok()
                .and_then(|c| c.rebalance_max_mb_per_sec)
                .unwrap_or(0)
        }

        let cfg_path = config_path.as_ref();
        let active: Vec<DiskConfig> = Self::with_cached_readonly(cfg_path, |zfs| {
            Ok(zfs.config.active_disks().into_iter().cloned().collect())
        })?;

        let mut total_moved = 0usize;
        let mut last_cfg_check = std::time::Instant::now();
        let mut cached_mb_per_sec = effective_mb_per_sec(cfg_path, max_mb_per_sec);

        for disk in active {
            let disk_id = disk.id.clone();
            let mut disk_moved = 0usize;
            let mut last_log = std::time::Instant::now();

            loop {
                if crate::jobs::is_cancel_requested() {
                    eprintln!(
                        "Compaction cancelled cleanly on disk {} (moved {total_moved} blocks so far)",
                        disk_id
                    );
                    return Err(ZilogError::Cancelled(format!(
                        "compaction cancelled cleanly on disk {} (blocks_compacted={total_moved})",
                        disk_id
                    )));
                }
                if last_cfg_check.elapsed() >= CFG_RELOAD_INTERVAL {
                    cached_mb_per_sec = effective_mb_per_sec(cfg_path, max_mb_per_sec);
                    last_cfg_check = std::time::Instant::now();
                }

                super::io::IN_FLIGHT_UPLOADS.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                let _in_flight = InFlightGuard;

                // Probe actual on-disk `zilog.blk` EOF off-lock so we never ask the worker
                // to `read_exact` a tail block past EOF (e.g. after an unmount/journal recovery).
                let actual_blk_bytes: Option<u64> = if let Some(ep) = disk.endpoint() {
                    crate::worker::remote_health(ep).ok().map(|h| h.blk_bytes)
                } else {
                    std::fs::metadata(disk.path.join(BLOCK_FILE))
                        .ok()
                        .map(|m| m.len())
                };

                // Phase 1 (short lock): trim any already-trailing free blocks, plan up to
                // COMPACT_BATCH_BLOCKS `(src_blk -> dst_blk)` moves, reserve `dst_blk`s by
                // removing them from `free_blocks`, and snapshot each `src_blk`'s owner SHA-256.
                let planned: Option<(
                    usize,
                    Vec<(u64, u64)>,
                    HashMap<u64, String>,
                    bool,
                )> = {
                    let _lock = Self::lock_cluster(cfg_path)?;
                    Self::with_cached_mut(cfg_path, |zfs| {
                        let block_size = zfs.config.block_size;
                        let Some(alloc) = zfs.metadata.allocators.get_mut(&disk_id) else {
                            return Ok(None);
                        };
                        let old_next = alloc.next_block;
                        alloc.compact_tail();
                        if alloc.next_block < old_next {
                            let target_len = alloc.next_block * block_size as u64;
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
                        if alloc.free_blocks.is_empty() {
                            return Ok(None);
                        }

                        alloc.free_blocks.sort_unstable();
                        alloc.free_blocks.dedup();
                        let mut scan_next = alloc.next_block;
                        if let Some(eof_bytes) = actual_blk_bytes {
                            let max_valid = eof_bytes / (block_size.max(1) as u64);
                            if scan_next > max_valid {
                                scan_next = max_valid;
                            }
                        }
                        // Two-pointer scan on sorted, deduped `alloc.free_blocks` (zero HashSet,
                        // zero VecDeque — eliminates multi-GB allocations inside cluster lock).
                        let mut front = 0usize;
                        let mut back = alloc.free_blocks.partition_point(|&b| b < scan_next);
                        let mut moves: Vec<(u64, u64)> =
                            Vec::with_capacity(COMPACT_BATCH_BLOCKS.min(back));
                        let mut hit_limit = false;

                        loop {
                            while scan_next > 0
                                && back > front
                                && alloc.free_blocks[back - 1] == scan_next - 1
                            {
                                scan_next -= 1;
                                back -= 1;
                            }
                            if scan_next == 0 || front >= back {
                                break;
                            }
                            if moves.len() >= COMPACT_BATCH_BLOCKS {
                                hit_limit = true;
                                break;
                            }
                            let dst_blk = alloc.free_blocks[front];
                            let src_blk = scan_next - 1;
                            if dst_blk >= src_blk {
                                break;
                            }
                            front += 1;
                            moves.push((src_blk, dst_blk));
                            scan_next -= 1;
                        }

                        if moves.is_empty() {
                            return Ok(None);
                        }

                        // Reserve all `dst_blk`s immediately (they are exactly `free_blocks[0..front]`).
                        alloc.free_blocks.drain(0..front);

                        // Record immutable owner SHA-256 for every planned `src_blk`, using
                        // extent-range pre-filtering to skip >99.9% of non-tail extents in O(1).
                        let min_src = moves.iter().map(|&(s, _)| s).min().unwrap_or(0);
                        let max_src = moves.iter().map(|&(s, _)| s).max().unwrap_or(0);
                        let src_set: HashSet<u64> = moves.iter().map(|&(s, _)| s).collect();
                        let mut src_sha: HashMap<u64, String> = HashMap::with_capacity(src_set.len());
                        let overlaps = |ext: &BlockExtents| -> bool {
                            ext.runs.iter().any(|&(s, l)| {
                                l > 0 && s <= max_src && s.saturating_add(l) > min_src
                            })
                        };
                        for entry in zfs.metadata.files.values() {
                            if let Some(blocks) = entry.replica_blocks.get(&disk_id)
                                && overlaps(blocks)
                            {
                                for b in blocks.iter() {
                                    if src_set.contains(&b) {
                                        src_sha.entry(b).or_insert_with(|| entry.sha256.clone());
                                    }
                                }
                            }
                            for chunk in &entry.chunks {
                                if let Some(blocks) = chunk.replica_blocks.get(&disk_id)
                                    && overlaps(blocks)
                                {
                                    for b in blocks.iter() {
                                        if src_set.contains(&b) {
                                            src_sha
                                                .entry(b)
                                                .or_insert_with(|| chunk.sha256.clone());
                                        }
                                    }
                                }
                            }
                        }

                        // Filter out any unreferenced/orphan tail blocks (no copy needed; free directly).
                        let mut live_moves = Vec::with_capacity(moves.len());
                        for (s, d) in moves {
                            if src_sha.contains_key(&s) {
                                live_moves.push((s, d));
                            } else {
                                // `s` is orphan; return unused `d` and reclaim `s`.
                                alloc.free_blocks.push(d);
                                alloc.free_blocks.push(s);
                            }
                        }
                        if live_moves.is_empty() {
                            alloc.compact_tail();
                            return Ok(Some((block_size, Vec::new(), HashMap::new(), hit_limit)));
                        }

                        Ok(Some((block_size, live_moves, src_sha, hit_limit)))
                    })?
                };

                let Some((block_size, moves, src_sha, hit_limit)) = planned else {
                    break;
                };

                if moves.is_empty() {
                    drop(_in_flight);
                    if !hit_limit {
                        break;
                    }
                    continue;
                }

                // Phase 2 (100% LOCK-FREE): copy tail blocks to reserved low slots without truncating.
                let copy_start = std::time::Instant::now();
                let copy_res = if let Some(ep) = disk.endpoint() {
                    crate::worker::remote_relocate_blocks(ep, block_size, &moves, u64::MAX)
                } else {
                    let blk_path = disk.path.join(BLOCK_FILE);
                    if blk_path.exists() {
                        OpenOptions::new()
                            .read(true)
                            .write(true)
                            .open(&blk_path)
                            .and_then(|mut file| {
                                crate::worker::apply_relocate_moves(&mut file, block_size, &moves)?;
                                file.sync_data()
                            })
                            .map_err(ZilogError::Io)
                    } else {
                        Ok(())
                    }
                };

                if let Err(e) = copy_res {
                    // Roll back reserved `dst_blk`s under short lock.
                    if let Ok(_lock) = Self::lock_cluster(cfg_path) {
                        let _ = Self::with_cached_mut(cfg_path, |zfs| {
                            if let Some(alloc) = zfs.metadata.allocators.get_mut(&disk_id) {
                                for &(_, d) in &moves {
                                    alloc.free_blocks.push(d);
                                }
                            }
                            Ok(())
                        });
                    }
                    if matches!(e, ZilogError::Cancelled(_)) {
                        return Err(e);
                    }
                    eprintln!(
                        "Warning: compaction on disk {disk_id} stopped early due to worker error ({e}); continuing remaining disks safely."
                    );
                    break;
                }

                // Pace compaction I/O using live-reloaded `rebalance_max_mb_per_sec`.
                if cached_mb_per_sec > 0 {
                    let moved_bytes = (moves.len() as u128) * (block_size as u128);
                    let expected_us =
                        (moved_bytes * 1_000_000) / (cached_mb_per_sec as u128 * 1024 * 1024);
                    let expected = std::time::Duration::from_micros(expected_us as u64);
                    let elapsed = copy_start.elapsed();
                    if elapsed < expected {
                        let mut to_sleep = expected - elapsed;
                        while !to_sleep.is_zero() {
                            if crate::jobs::is_cancel_requested() {
                                break;
                            }
                            let step = to_sleep.min(std::time::Duration::from_millis(50));
                            std::thread::sleep(step);
                            to_sleep = to_sleep.saturating_sub(step);
                        }
                    }
                }

                // Phase 3 (short lock `< 5 ms`): verify owner SHA-256 unchanged, swap pointers
                // across all files & hardlink siblings, append incremental edits, and truncate tail.
                let (swapped_count, has_more) = {
                    let _lock = Self::lock_cluster(cfg_path)?;
                    Self::with_cached_mut(cfg_path, |zfs| {
                        let min_src = moves.iter().map(|&(s, _)| s).min().unwrap_or(0);
                        let max_src = moves.iter().map(|&(s, _)| s).max().unwrap_or(0);
                        let overlaps = |ext: &BlockExtents| -> bool {
                            ext.runs.iter().any(|&(s, l)| {
                                l > 0 && s <= max_src && s.saturating_add(l) > min_src
                            })
                        };
                        let src_to_dst: HashMap<u64, u64> = moves.iter().copied().collect();
                        let mut swapped_srcs: HashSet<u64> = HashSet::new();
                        let mut touched_paths: Vec<String> = Vec::new();

                        for (vpath, entry) in zfs.metadata.files.iter_mut() {
                            let mut file_dirty = false;
                            if let Some(blocks) = entry.replica_blocks.get_mut(&disk_id)
                                && overlaps(blocks)
                            {
                                let mut updates = Vec::new();
                                for (idx, blk_id) in blocks.iter().enumerate() {
                                    if let Some(&dst) = src_to_dst.get(&blk_id)
                                        && src_sha.get(&blk_id).map(String::as_str)
                                            == Some(entry.sha256.as_str())
                                    {
                                        updates.push((idx, dst));
                                        swapped_srcs.insert(blk_id);
                                    }
                                }
                                if !updates.is_empty() {
                                    blocks.set_many(&updates);
                                    file_dirty = true;
                                }
                            }
                            for chunk in &mut entry.chunks {
                                if let Some(blocks) = chunk.replica_blocks.get_mut(&disk_id)
                                    && overlaps(blocks)
                                {
                                    let mut updates = Vec::new();
                                    for (idx, blk_id) in blocks.iter().enumerate() {
                                        if let Some(&dst) = src_to_dst.get(&blk_id)
                                            && src_sha.get(&blk_id).map(String::as_str)
                                                == Some(chunk.sha256.as_str())
                                        {
                                            updates.push((idx, dst));
                                            swapped_srcs.insert(blk_id);
                                        }
                                    }
                                    if !updates.is_empty() {
                                        blocks.set_many(&updates);
                                        file_dirty = true;
                                    }
                                }
                            }
                            if file_dirty {
                                touched_paths.push(vpath.clone());
                            }
                        }

                        // Return freed `src_blk`s (for swapped blocks) or unused `dst_blk`s (for
                        // blocks concurrently deleted/reallocated during Phase 2).
                        let mut has_more_holes = false;
                        if let Some(alloc) = zfs.metadata.allocators.get_mut(&disk_id) {
                            let old_next = alloc.next_block;
                            for &(s, d) in &moves {
                                if swapped_srcs.contains(&s) {
                                    alloc.free_blocks.push(s);
                                } else {
                                    alloc.free_blocks.push(d);
                                }
                            }
                            alloc.compact_tail();
                            has_more_holes = hit_limit && !alloc.free_blocks.is_empty();
                            if alloc.next_block < old_next {
                                let target_len = alloc.next_block * block_size as u64;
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

                        for p in &touched_paths {
                            zfs.save_file_and_sync_peers(p, true)?;
                        }
                        Ok((swapped_srcs.len(), has_more_holes))
                    })?
                };

                drop(_in_flight);

                disk_moved += swapped_count;
                total_moved += swapped_count;

                if swapped_count > 0
                    && (last_log.elapsed() >= std::time::Duration::from_secs(2) || !has_more)
                {
                    let line = format!(
                        "Compacting {}: {} blocks moved (batch={}{}){}",
                        disk_id,
                        disk_moved,
                        swapped_count,
                        if has_more { ", yielding" } else { ", done" },
                        if cached_mb_per_sec > 0 {
                            format!(" [throttle={} MiB/s]", cached_mb_per_sec)
                        } else {
                            String::new()
                        }
                    );
                    eprintln!("{line}");
                    if let Some(cb) = on_progress {
                        cb(0, (total_moved as u64) * (block_size as u64), &line);
                    }
                    last_log = std::time::Instant::now();
                }

                if !has_more || swapped_count == 0 {
                    break;
                }

                std::thread::sleep(std::time::Duration::from_millis(COMPACT_YIELD_MS));
            }
        }

        Ok(total_moved)
    }

    /// Relocates at most `max_moves` tail blocks into the lowest free slots on a single disk,
    /// updates metadata pointers using a bounded `HashMap<u64, u64>` (low RAM), and persists
    /// immediately so an interruption between batches never leaves metadata dangling past EOF.
    ///
    /// Returns `(moved_count, has_more_holes)`.
    fn compact_disk_holes_batch(
        &mut self,
        disk: &DiskConfig,
        max_moves: usize,
    ) -> Result<(usize, bool)> {
        let block_size = self.config.block_size;
        let disk_id = disk.id.clone();
        let disk_path = disk.path.clone();
        let limit = max_moves.max(1);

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
            return Ok((0, false));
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
            return Ok((0, false));
        }

        // Plan up to `limit` disjoint (src_blk -> dst_blk) moves purely from allocator state
        // BEFORE scanning file metadata, keeping peak RAM proportional to `limit`.
        let (mut next_block, free_vec) = {
            alloc.free_blocks.sort_unstable();
            alloc.free_blocks.dedup();
            (alloc.next_block, std::mem::take(&mut alloc.free_blocks))
        };
        let mut free_set: HashSet<u64> = free_vec.iter().copied().collect();
        let mut free_queue: std::collections::VecDeque<u64> = free_vec.into();
        let mut moves: Vec<(u64, u64)> = Vec::with_capacity(limit.min(free_set.len()));
        let mut hit_limit = false;

        loop {
            while next_block > 0 && free_set.remove(&(next_block - 1)) {
                next_block -= 1;
            }
            if next_block == 0 {
                break;
            }
            if moves.len() >= limit {
                hit_limit = true;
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
            next_block -= 1;
        }

        while next_block > 0 && free_set.remove(&(next_block - 1)) {
            next_block -= 1;
        }
        let remaining_free: Vec<u64> = free_set.into_iter().filter(|&b| b < next_block).collect();
        let has_more = hit_limit && !remaining_free.is_empty();

        // Update only files referencing blocks moved in this batch.
        if !moves.is_empty() {
            let src_to_dst: HashMap<u64, u64> = moves.iter().copied().collect();
            for entry in self.metadata.files.values_mut() {
                if let Some(blocks) = entry.replica_blocks.get_mut(&disk_id) {
                    let mut updates = Vec::new();
                    for (idx, blk_id) in blocks.iter().enumerate() {
                        if let Some(&dst) = src_to_dst.get(&blk_id) {
                            updates.push((idx, dst));
                        }
                    }
                    if !updates.is_empty() {
                        blocks.set_many(&updates);
                    }
                }
                for chunk in &mut entry.chunks {
                    if let Some(blocks) = chunk.replica_blocks.get_mut(&disk_id) {
                        let mut updates = Vec::new();
                        for (idx, blk_id) in blocks.iter().enumerate() {
                            if let Some(&dst) = src_to_dst.get(&blk_id) {
                                updates.push((idx, dst));
                            }
                        }
                        if !updates.is_empty() {
                            blocks.set_many(&updates);
                        }
                    }
                }
            }
        }

        {
            let alloc = self.metadata.allocators.get_mut(&disk_id).unwrap();
            alloc.next_block = next_block;
            alloc.free_blocks = remaining_free;
        }

        let final_len = if has_more {
            u64::MAX
        } else {
            next_block * block_size as u64
        };

        if let Some(ep) = disk.endpoint() {
            crate::worker::remote_relocate_blocks(ep, block_size, &moves, final_len)?;
        } else {
            let blk_path = disk_path.join(BLOCK_FILE);
            if blk_path.exists() {
                let mut file = OpenOptions::new().read(true).write(true).open(&blk_path)?;
                if !moves.is_empty() {
                    crate::worker::apply_relocate_moves(&mut file, block_size, &moves)?;
                    file.sync_data()?;
                }
                if !has_more
                    && let Ok(meta) = file.metadata()
                    && meta.len() > final_len
                {
                    file.set_len(final_len)?;
                }
            }
        }

        if !moves.is_empty() {
            // Persist updated block pointers immediately after relocating a batch so an
            // interruption mid-compaction never leaves metadata pointing past truncated EOF.
            self.save_and_sync_peers()?;
        }

        Ok((moves.len(), has_more))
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
