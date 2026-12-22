//! Direct-to-worker upload: master only allocates blocks and commits metadata;
//! the client streams data to workers in parallel (HDFS-style write pipeline).
use super::namespace::{check_posix_perm, normalize_virtual_path};
use super::ZilogFs;
use crate::error::{Result, ZilogError};
use crate::metadata::{BlockExtents, FileChunk, FileEntry};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const PENDING_TTL: Duration = Duration::from_secs(900);

struct Pending {
    vpath: String,
    created: Instant,
    size: u64,
    uid: u32,
    gid: u32,
    mode: u32,
    /// Per chunk: (byte size, disk -> block ids)
    chunks: Vec<(u64, BTreeMap<String, Vec<u64>>)>,
}

fn pending_map() -> &'static Mutex<HashMap<String, Pending>> {
    static M: OnceLock<Mutex<HashMap<String, Pending>>> = OnceLock::new();
    M.get_or_init(|| Mutex::new(HashMap::new()))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

fn bad(msg: &str) -> ZilogError {
    ZilogError::RemoteError(msg.to_string())
}

impl ZilogFs {
    fn release_pending(zfs: &mut ZilogFs, p: &Pending) {
        for (_, reps) in &p.chunks {
            for (did, ids) in reps {
                zfs.metadata.allocators.entry(did.clone()).or_default().free(ids);
            }
        }
        super::io::IN_FLIGHT_UPLOADS.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }

    /// Reserves blocks for an upload. Returns JSON with per-chunk worker targets.
    pub fn direct_alloc(cfg: &Path, body: &Value) -> Result<Value> {
        let vpath = normalize_virtual_path(body["path"].as_str().ok_or_else(|| bad("path"))?)?;
        let size = body["size"].as_u64().ok_or_else(|| bad("size"))?;
        let uid = body["uid"].as_u64().unwrap_or(0) as u32;
        let gid = body["gid"].as_u64().unwrap_or(0) as u32;
        let mode = body["mode"].as_u64().unwrap_or(0o644) as u32;

        let _lock = Self::lock_cluster(cfg)?;
        Self::with_cached_mut(cfg, |zfs| {
            // Expire abandoned allocations.
            let expired: Vec<Pending> = {
                let mut m = pending_map().lock().unwrap();
                let keys: Vec<String> = m
                    .iter()
                    .filter(|(_, p)| p.created.elapsed() > PENDING_TTL)
                    .map(|(k, _)| k.clone())
                    .collect();
                keys.into_iter().filter_map(|k| m.remove(&k)).collect()
            };
            for p in &expired {
                Self::release_pending(zfs, p);
            }
            if let Some(old) = zfs.metadata.files.get(&vpath) {
                check_posix_perm(old.uid, old.gid, old.mode, true, &vpath)?;
            }
            let block_size = zfs.config.block_size;
            let pool: Vec<String> = zfs
                .config
                .active_disks()
                .into_iter()
                .filter(|d| d.endpoint().is_some())
                .map(|d| d.id.clone())
                .collect();
            if pool.len() < zfs.config.min_replication {
                return Err(ZilogError::InvalidReplication {
                    requested: pool.len(),
                    min: zfs.config.min_replication,
                });
            }
            let target_count = zfs.config.replication_factor.min(pool.len());
            let chunk_bytes = ((zfs.config.batch_size_mb * 1024 * 1024) / block_size).max(1)
                * block_size;
            let mut chunks = Vec::new();
            let mut extra: HashMap<String, usize> = HashMap::new();
            let mut left = size;
            while left > 0 {
                let this = left.min(chunk_bytes as u64);
                let nblocks = (this as usize).div_ceil(block_size);
                let chosen = zfs.select_target_disks_with_load(&pool, &[], target_count, &extra);
                let mut reps = BTreeMap::new();
                for d in chosen {
                    let ids = zfs
                        .metadata
                        .allocators
                        .entry(d.clone())
                        .or_default()
                        .allocate(nblocks);
                    *extra.entry(d.clone()).or_insert(0) += nblocks;
                    reps.insert(d, ids);
                }
                chunks.push((this, reps));
                left -= this;
            }
            let id = format!(
                "{:x}-{:x}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0),
                chunks.len() ^ (size as usize)
            );
            let out_chunks: Vec<Value> = chunks
                .iter()
                .enumerate()
                .map(|(i, (sz, reps))| {
                    let targets: Vec<Value> = reps
                        .iter()
                        .map(|(did, ids)| {
                            let ep = zfs
                                .config
                                .disk_by_id(did)
                                .and_then(|d| d.endpoint().map(|s| s.to_string()))
                                .unwrap_or_default();
                            json!({"disk_id": did, "endpoint": ep, "block_ids": ids})
                        })
                        .collect();
                    json!({"index": i, "size": sz, "targets": targets})
                })
                .collect();
            super::io::IN_FLIGHT_UPLOADS.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            pending_map().lock().unwrap().insert(
                id.clone(),
                Pending { vpath, created: Instant::now(), size, uid, gid, mode, chunks },
            );
            Ok(json!({"upload_id": id, "block_size": block_size, "chunks": out_chunks}))
        })
    }

    /// Finalizes an upload after the client wrote the blocks to the workers.
    pub fn direct_commit(cfg: &Path, body: &Value) -> Result<Value> {
        let id = body["upload_id"].as_str().ok_or_else(|| bad("upload_id"))?.to_string();
        let sha256 = body["sha256"].as_str().ok_or_else(|| bad("sha256"))?.to_string();
        let results = body["chunks"].as_array().ok_or_else(|| bad("chunks"))?.clone();
        let _lock = Self::lock_cluster(cfg)?;
        let p = pending_map()
            .lock()
            .unwrap()
            .remove(&id)
            .ok_or_else(|| bad("unknown or expired upload_id"))?;
        Self::with_cached_mut(cfg, |zfs| {
            let min_rep = zfs.config.min_replication;
            let mut chunks = Vec::new();
            let mut ok_all = results.len() == p.chunks.len();
            let mut frees: Vec<(String, Vec<u64>)> = Vec::new();
            for (i, (sz, reps)) in p.chunks.iter().enumerate() {
                let r = results.iter().find(|r| r["index"].as_u64() == Some(i as u64));
                let oks: Vec<String> = r
                    .and_then(|r| r["ok"].as_array())
                    .map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect())
                    .unwrap_or_default();
                let mut rb = BTreeMap::new();
                for (did, ids) in reps {
                    if oks.contains(did) {
                        rb.insert(did.clone(), BlockExtents::from(ids.clone()));
                    } else {
                        frees.push((did.clone(), ids.clone()));
                    }
                }
                if rb.len() < min_rep {
                    ok_all = false;
                }
                chunks.push(FileChunk {
                    index: i,
                    size: *sz,
                    sha256: r.and_then(|r| r["sha256"].as_str()).unwrap_or("").to_string(),
                    replica_blocks: rb,
                });
            }
            if !ok_all {
                Self::release_pending(zfs, &p);
                return Err(bad("commit rejected: replication below minimum"));
            }
            for (did, ids) in &frees {
                zfs.metadata.allocators.entry(did.clone()).or_default().free(ids);
            }
            let vpath = p.vpath.clone();
            let old = zfs.metadata.files.get(&vpath).cloned();
            if let Some(o) = &old {
                zfs.free_entry_blocks(o);
            }
            let entry = FileEntry {
                virtual_path: vpath.clone(),
                size: p.size,
                sha256,
                version: old.as_ref().map(|e| e.version + 1).unwrap_or(1),
                uid: p.uid,
                gid: p.gid,
                mode: p.mode,
                replica_blocks: BTreeMap::new(),
                chunks,
            };
            zfs.metadata.files.insert(vpath.clone(), entry.clone());
            zfs.ensure_parent_dirs(&vpath);
            if old.is_some() {
                zfs.compact_all_active_disks();
            }
            zfs.save_file_and_sync_peers(&vpath, true)?;
            super::io::IN_FLIGHT_UPLOADS.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
            Ok(json!({"path": vpath, "size": entry.size, "version": entry.version}))
        })
    }
}

fn post_json(url: &str, token: &str, body: &Value) -> Result<Value> {
    let mut req = ureq::post(url).timeout(Duration::from_secs(120));
    if !token.is_empty() {
        req = req.set("X-Zilog-Token", token);
    }
    let resp = req
        .send_string(&body.to_string())
        .map_err(|e| ZilogError::RemoteError(format!("{url}: {e}")))?;
    let text = resp.into_string()?;
    serde_json::from_str(&text).map_err(|e| ZilogError::RemoteError(e.to_string()))
}

/// Client side: uploads `local` straight to the workers, using the master only for
/// block allocation and the final metadata commit.
pub fn put_direct(master_url: &str, token: &str, local: &Path, vpath: &str) -> Result<Value> {
    use std::io::Read;
    let base = master_url.trim_end_matches('/');
    let mut f = std::fs::File::open(local)?;
    let size = f.metadata()?.len();
    let alloc = post_json(&format!("{base}/v2/alloc"), token, &json!({"path": vpath, "size": size}))?;
    let block_size = alloc["block_size"].as_u64().unwrap_or(4096) as usize;
    let upload_id = alloc["upload_id"].as_str().unwrap_or("").to_string();
    let mut whole = Sha256::new();
    let mut results = Vec::new();
    for c in alloc["chunks"].as_array().cloned().unwrap_or_default() {
        let sz = c["size"].as_u64().unwrap_or(0) as usize;
        let mut buf = vec![0u8; sz];
        f.read_exact(&mut buf)?;
        whole.update(&buf);
        let csha = hex(&Sha256::digest(&buf));
        let targets = c["targets"].as_array().cloned().unwrap_or_default();
        let buf_ref = &buf;
        let oks: Vec<String> = std::thread::scope(|s| {
            let hs: Vec<_> = targets
                .iter()
                .map(|t| {
                    s.spawn(move || {
                        let ep = t["endpoint"].as_str().unwrap_or("");
                        let ids: Vec<u64> = t["block_ids"]
                            .as_array()
                            .map(|a| a.iter().filter_map(|v| v.as_u64()).collect())
                            .unwrap_or_default();
                        let ok = crate::worker::remote_write_blocks(ep, &ids, buf_ref, block_size)
                            .is_ok();
                        ok.then(|| t["disk_id"].as_str().unwrap_or("").to_string())
                    })
                })
                .collect();
            hs.into_iter().filter_map(|h| h.join().ok().flatten()).collect()
        });
        results.push(json!({"index": c["index"], "sha256": csha, "ok": oks}));
    }
    post_json(
        &format!("{base}/v2/commit"),
        token,
        &json!({"upload_id": upload_id, "sha256": hex(&whole.finalize()), "chunks": results}),
    )
}
