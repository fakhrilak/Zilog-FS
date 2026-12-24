use super::ZilogFs;
use crate::config::ZilogConfig;
use crate::error::{Result, ZilogError};
use crate::metadata::ClusterMetadata;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const PEER_BACKOFF_SECS: u64 = 30;
static PEER_BACKOFF: OnceLock<Mutex<HashMap<String, Instant>>> = OnceLock::new();

fn peer_backoff_map() -> &'static Mutex<HashMap<String, Instant>> {
    PEER_BACKOFF.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(crate) fn is_peer_in_backoff(peer_url: &str) -> bool {
    let key = peer_url.trim_end_matches('/');
    let mut guard = peer_backoff_map().lock().unwrap();
    if let Some(&until) = guard.get(key) {
        if Instant::now() < until {
            return true;
        }
        guard.remove(key);
    }
    false
}

pub(crate) fn mark_peer_failed(peer_url: &str) {
    let key = peer_url.trim_end_matches('/').to_string();
    peer_backoff_map()
        .lock()
        .unwrap()
        .insert(key, Instant::now() + Duration::from_secs(PEER_BACKOFF_SECS));
}

pub(crate) fn clear_peer_backoff(peer_url: &str) {
    let key = peer_url.trim_end_matches('/');
    peer_backoff_map().lock().unwrap().remove(key);
}

type PendingPeerSyncMap = HashMap<PathBuf, (Vec<String>, String)>;

static PEER_SYNC_QUEUE: OnceLock<(Mutex<PendingPeerSyncMap>, Condvar)> = OnceLock::new();

fn peer_sync_queue() -> &'static (Mutex<PendingPeerSyncMap>, Condvar) {
    PEER_SYNC_QUEUE.get_or_init(|| {
        std::thread::spawn(|| {
            let (lock, cvar) = peer_sync_queue();
            loop {
                {
                    let mut guard = lock.lock().unwrap();
                    while guard.is_empty() {
                        guard = cvar.wait(guard).unwrap();
                    }
                }
                // Coalesce rapid bursts (e.g. rsync / bulk uploads) into one snapshot push every 5s.
                std::thread::sleep(Duration::from_secs(5));
                let batch: PendingPeerSyncMap = {
                    let mut guard = lock.lock().unwrap();
                    std::mem::take(&mut *guard)
                };
                for (config_path, (peers, token)) in batch {
                    let active_peers: Vec<String> = peers
                        .into_iter()
                        .filter(|p| !is_peer_in_backoff(p))
                        .collect();
                    if active_peers.is_empty() {
                        continue;
                    }
                    let master_path = ClusterMetadata::master_meta_path(&config_path);
                    let edits_path = ClusterMetadata::edits_path(&config_path);
                    let db_bytes = if edits_path.exists() {
                        let Ok(meta) = ClusterMetadata::load_for_master(&config_path, &[]) else {
                            continue;
                        };
                        let Ok(bytes) = meta.encode_sqlite_bytes() else {
                            continue;
                        };
                        bytes
                    } else {
                        let Ok(bytes) = fs::read(&master_path) else {
                            continue;
                        };
                        bytes
                    };
                    let cfg_toml = fs::read_to_string(&config_path).unwrap_or_default();
                    for peer in active_peers {
                        let _ = push_snapshot_to_peer(&peer, &token, &cfg_toml, &db_bytes, read_epoch(&config_path));
                    }
                }
            }
        });
        (Mutex::new(HashMap::new()), Condvar::new())
    })
}

/// Enqueues a coalesced background snapshot push to all configured peers without blocking writes.
pub(crate) fn enqueue_peer_sync(config_path: &Path, peers: &[String], token: &str) {
    if peers.is_empty() {
        return;
    }
    let (lock, cvar) = peer_sync_queue();
    let mut guard = lock.lock().unwrap();
    guard.insert(
        config_path.to_path_buf(),
        (peers.to_vec(), token.to_string()),
    );
    cvar.notify_one();
}

impl ZilogFs {
    /// Registers an active-active peer Master URL in `zilog-fs.toml`.
    pub fn add_peer(&mut self, peer_url: &str) -> Result<()> {
        let norm = peer_url.trim_end_matches('/').to_string();
        let peer_host = norm
            .trim_start_matches("http://")
            .trim_start_matches("https://")
            .split('/')
            .next()
            .unwrap_or(&norm)
            .split(':')
            .next()
            .unwrap_or(&norm)
            .to_string();
        let mut changed = false;
        let prev_revoked = self.config.revoked_hosts.len();
        self.config.revoked_hosts.retain(|h| h != &peer_host);
        if self.config.revoked_hosts.len() != prev_revoked {
            changed = true;
        }
        if !self.config.peers.contains(&norm) {
            self.config.peers.push(norm);
            changed = true;
        }
        if changed {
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
            // Preserve local peers and VIP settings while syncing disks/replication settings,
            // and drop any peer whose host was removed from the cluster disk list.
            let incoming_peers = incoming_cfg.peers.clone();
            let mut merged = incoming_cfg;
            let active_disk_hosts: std::collections::HashSet<String> = merged
                .disks
                .iter()
                .map(|d| d.host_key())
                .collect();
            let mut next_peers = self.config.peers.clone();
            if !active_disk_hosts.is_empty() {
                next_peers.retain(|p| {
                    let p_host = p
                        .trim_start_matches("http://")
                        .trim_start_matches("https://")
                        .split('/')
                        .next()
                        .unwrap_or(p)
                        .split(':')
                        .next()
                        .unwrap_or(p);
                    (active_disk_hosts.contains(p_host) || incoming_peers.contains(p))
                        && !merged.is_host_revoked(p_host)
                });
            }
            merged.peers = next_peers;
            merged.vip = self.config.vip.clone();
            merged.vip_interface = self.config.vip_interface.clone();
            merged.vip_priority = self.config.vip_priority;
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
        let _ = fs::remove_file(ClusterMetadata::edits_path(&self.config_path));
        Ok(true)
    }

    /// Pulls newer metadata from any configured peer Master (used for catch-up / split-brain healing).
    pub fn pull_from_peers(&mut self) -> Result<bool> {
        let mut updated = false;
        let token = self.config.cluster_token.clone();
        let peers = self.config.peers.clone();
        for peer in peers {
            if let Ok((cfg_toml, db_bytes, ep)) = pull_snapshot_from_peer_epoch(&peer, &token) {
                let local = read_epoch(&self.config_path);
                if ep < local {
                    continue; // fenced: stale master
                }
                if self.apply_peer_snapshot(&cfg_toml, &db_bytes)? {
                    updated = true;
                }
                if ep > local {
                    let _ = write_epoch(&self.config_path, ep);
                }
            }
        }
        Ok(updated)
    }

}

pub(crate) fn acquire_cluster_lock(config_path: &Path, readonly: bool) -> Result<File> {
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

pub fn resolve_log_dir(config_path: &Path) -> PathBuf {
    if let Ok(cfg) = crate::config::ZilogConfig::load(config_path)
        && let Some(dir) = cfg
            .log_dir
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    {
        return PathBuf::from(dir);
    }
    if config_path.starts_with("/etc/zilog-fs") {
        PathBuf::from("/var/log/zilog-fs")
    } else {
        config_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."))
    }
}

fn utc_date_today() -> String {
    let ts = format_utc_now();
    ts.split(' ').next().unwrap_or("unknown").to_string()
}

/// Returns a daily-rotated log file path `<log_dir>/<stem>.<kind>.YYYY-MM-DD.log`.
pub fn log_file_path(config_path: &Path, kind: &str) -> PathBuf {
    let stem = config_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("zilog-fs");
    let kind = kind.trim_end_matches(".log");
    let date = utc_date_today();
    resolve_log_dir(config_path).join(format!("{stem}.{kind}.{date}.log"))
}

/// Removes daily rotated logs `<stem>.<kind>.YYYY-MM-DD.log` older than `log_retention_days` (default: 3).
pub fn prune_old_logs(config_path: &Path, kind: &str) {
    let retention_days = crate::config::ZilogConfig::load(config_path)
        .map(|c| c.log_retention_days)
        .unwrap_or(3)
        .max(1);
    let stem = config_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("zilog-fs");
    let kind = kind.trim_end_matches(".log");
    let prefix = format!("{stem}.{kind}.");
    let dir = resolve_log_dir(config_path);
    let Ok(entries) = fs::read_dir(&dir) else {
        return;
    };
    let mut dated: Vec<(String, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if let Some(rest) = name.strip_prefix(&prefix)
            && let Some(date) = rest.strip_suffix(".log")
            && date.len() == 10
            && date.as_bytes()[4] == b'-'
            && date.as_bytes()[7] == b'-'
        {
            dated.push((date.to_string(), entry.path()));
        }
    }
    dated.sort_by(|a, b| b.0.cmp(&a.0)); // newest date first
    for (_, path) in dated.into_iter().skip(retention_days as usize) {
        let _ = fs::remove_file(path);
    }
}

/// Returns today's sync log file path associated with a cluster config.
pub fn sync_log_path(config_path: &Path) -> PathBuf {
    log_file_path(config_path, "sync")
}

/// Reads the last `limit` lines from the cluster's sync log (today's rotated file or legacy file).
pub fn read_sync_log(config_path: &Path, limit: usize) -> Result<Vec<String>> {
    let mut path = sync_log_path(config_path);
    if !path.exists() {
        let legacy = resolve_log_dir(config_path).join(format!(
            "{}.sync.log",
            config_path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("zilog-fs")
        ));
        if legacy.exists() {
            path = legacy;
        } else {
            return Ok(Vec::new());
        }
    }
    let file = File::open(&path)?;
    let reader = BufReader::new(file);
    let mut lines: Vec<String> = reader.lines().map_while(|l| l.ok()).collect();
    if lines.len() > limit {
        lines.drain(..lines.len() - limit);
    }
    Ok(lines)
}

pub(crate) fn append_sync_log(config_path: &Path, op: &str, events: &[String]) -> Result<()> {
    let path = sync_log_path(config_path);
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        let _ = fs::create_dir_all(parent);
    }
    let mut f = OpenOptions::new().create(true).append(true).open(&path)?;
    let ts = format_utc_now();
    for ev in events {
        writeln!(f, "[{ts}] {op} {ev}")?;
    }
    prune_old_logs(config_path, "sync");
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

pub fn epoch_path(config_path: &Path) -> PathBuf {
    let mut s = config_path.as_os_str().to_owned();
    s.push(".epoch");
    PathBuf::from(s)
}

/// Fencing epoch of this master; peers with a lower epoch are rejected.
pub fn read_epoch(config_path: &Path) -> u64 {
    fs::read_to_string(epoch_path(config_path))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

pub fn write_epoch(config_path: &Path, epoch: u64) -> Result<()> {
    let p = epoch_path(config_path);
    let tmp = p.with_extension("epoch.tmp");
    fs::write(&tmp, epoch.to_string())?;
    fs::rename(&tmp, &p)?;
    Ok(())
}

/// Raises the epoch by one (fences any older master) and returns the new value.
pub fn bump_epoch(config_path: &Path) -> Result<u64> {
    let e = read_epoch(config_path) + 1;
    write_epoch(config_path, e)?;
    Ok(e)
}

pub fn push_snapshot_to_peer(
    peer_url: &str,
    token: &str,
    cfg_toml: &str,
    db_bytes: &[u8],
    epoch: u64,
) -> Result<()> {
    let url = format!("{}/cluster/meta", peer_url.trim_end_matches('/'));
    let frame = encode_snapshot_frame(cfg_toml, db_bytes);
    let agent = ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_millis(500))
        .timeout(Duration::from_secs(5))
        .build();
    let mut req = agent.post(&url).set("X-Zilog-Epoch", &epoch.to_string());
    if !token.is_empty() {
        req = req.set("X-Zilog-Token", token);
    }
    match req.send_bytes(&frame) {
        Ok(_) => {
            clear_peer_backoff(peer_url);
            Ok(())
        }
        Err(e) => {
            mark_peer_failed(peer_url);
            Err(ZilogError::RemoteError(format!("{url}: {e}")))
        }
    }
}

pub fn pull_snapshot_from_peer(peer_url: &str, token: &str) -> Result<(String, Vec<u8>)> {
    pull_snapshot_from_peer_epoch(peer_url, token).map(|(c, d, _)| (c, d))
}

pub fn pull_snapshot_from_peer_epoch(
    peer_url: &str,
    token: &str,
) -> Result<(String, Vec<u8>, u64)> {
    let url = format!("{}/cluster/meta", peer_url.trim_end_matches('/'));
    let mut req = ureq::get(&url).timeout(std::time::Duration::from_secs(10));
    if !token.is_empty() {
        req = req.set("X-Zilog-Token", token);
    }
    let resp = req
        .call()
        .map_err(|e| ZilogError::RemoteError(format!("{url}: {e}")))?;
    let epoch = resp
        .header("X-Zilog-Epoch")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let mut bytes = Vec::new();
    resp.into_reader().read_to_end(&mut bytes)?;
    let (c, d) = decode_snapshot_frame(&bytes)?;
    Ok((c, d, epoch))
}
