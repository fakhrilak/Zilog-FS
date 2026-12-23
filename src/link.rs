use crate::error::{Result, ZilogError};
use crate::fs::ZilogFs;
use crate::metadata::{ClusterMetadata, MetadataEdit};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const STREAM_CHUNK_BYTES: usize = 1024 * 1024; // 1 MiB streaming buffer
const LINK_TICK_SECS: u64 = 3;
const CHECKPOINT_EVERY_OPS: u64 = 10;

/// Persistent configuration & checkpoint state for a one-way async cluster link.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterLink {
    pub name: String,
    /// Target Master Control API URL (e.g. `http://192.168.100.179:9001`).
    pub peer: String,
    /// Target S3 gateway URL (e.g. `http://192.168.100.179:9000`).
    pub s3_peer: String,
    /// Target cluster token (`cluster_token` on the destination cluster).
    pub token: String,
    /// Optional virtual path prefix filter (normalized without leading/trailing `/`; `""` = all).
    #[serde(default)]
    pub prefix: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub initial_done: bool,
    #[serde(default)]
    pub last_version: u64,
    #[serde(default)]
    pub last_edits_offset: u64,
    #[serde(default)]
    pub files_synced: u64,
    #[serde(default)]
    pub bytes_synced: u64,
    #[serde(default)]
    pub online: bool,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub last_sync_ts: Option<u64>,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestFile {
    pub size: u64,
    pub sha256: String,
    pub uid: u32,
    pub gid: u32,
    pub mode: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LinkManifest {
    pub files: BTreeMap<String, ManifestFile>,
    pub dirs: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum LinkApplyOp {
    Mkdir {
        path: String,
        uid: u32,
        gid: u32,
        mode: u32,
    },
    DeleteFile {
        path: String,
    },
    DeleteDir {
        path: String,
    },
    RenameFile {
        src: String,
        dst: String,
    },
    SetMeta {
        path: String,
        uid: u32,
        gid: u32,
        mode: u32,
    },
}

pub fn links_state_path(config_path: &Path) -> PathBuf {
    config_path.with_extension("links.json")
}

/// Returns today's daily-rotated cluster link execution log path (respects `log_dir` in `zilog-fs.toml`).
pub fn link_log_path(config_path: &Path) -> PathBuf {
    crate::fs::log_file_path(config_path, "link")
}

pub fn append_link_log(config_path: &Path, message: &str) {
    let path = link_log_path(config_path);
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        let _ = fs::create_dir_all(parent);
    }
    let ts = now_unix();
    if let Ok(mut f) = fs::OpenOptions::new().create(true).append(true).open(&path) {
        use std::io::Write as _;
        let _ = writeln!(f, "[{ts}] {message}");
    }
    crate::fs::prune_old_logs(config_path, "link");
}

pub fn normalize_prefix(prefix: &str) -> String {
    let p = prefix.trim().trim_matches('/');
    p.to_string()
}

pub fn matches_prefix(vpath: &str, prefix: &str) -> bool {
    let norm = normalize_prefix(prefix);
    if norm.is_empty() {
        return true;
    }
    let vp = vpath.trim_matches('/');
    vp == norm || vp.starts_with(&format!("{norm}/"))
}

/// Derives `http://<host>:9000` from a Control API peer URL like `http://<host>:9001`.
pub fn derive_s3_peer(control_peer: &str) -> String {
    let trimmed = control_peer.trim().trim_end_matches('/');
    let (scheme, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        ("https", r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        ("http", r)
    } else {
        ("http", trimmed)
    };
    let host_port = rest.split('/').next().unwrap_or(rest);
    let host = if host_port.starts_with('[') {
        host_port
            .split(']')
            .next()
            .map(|h| format!("{h}]"))
            .unwrap_or_else(|| host_port.to_string())
    } else {
        host_port.split(':').next().unwrap_or(host_port).to_string()
    };
    format!("{scheme}://{host}:9000")
}

pub fn load_links(config_path: &Path) -> Result<Vec<ClusterLink>> {
    let path = links_state_path(config_path);
    if !path.exists() {
        return Ok(Vec::new());
    }
    let data = fs::read_to_string(&path)?;
    if data.trim().is_empty() {
        return Ok(Vec::new());
    }
    let links: Vec<ClusterLink> = serde_json::from_str(&data)?;
    Ok(links)
}

pub fn save_links(config_path: &Path, links: &[ClusterLink]) -> Result<()> {
    let path = links_state_path(config_path);
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("links.json.tmp");
    let json = serde_json::to_string_pretty(links)?;
    fs::write(&tmp, json)?;
    fs::rename(&tmp, &path)?;
    Ok(())
}

pub fn add_link(
    config_path: &Path,
    name: &str,
    peer: &str,
    s3_peer: Option<&str>,
    token: &str,
    prefix: &str,
) -> Result<ClusterLink> {
    let name = name.trim();
    if name.is_empty() {
        return Err(ZilogError::InvalidPath("Link name cannot be empty".into()));
    }
    let peer = peer.trim().trim_end_matches('/');
    if peer.is_empty() {
        return Err(ZilogError::InvalidPath("Peer URL cannot be empty".into()));
    }
    let s3_url = s3_peer
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| derive_s3_peer(peer));

    let mut links = load_links(config_path)?;
    if links.iter().any(|l| l.name == name) {
        return Err(ZilogError::RemoteError(format!(
            "Link '{name}' already exists"
        )));
    }
    let link = ClusterLink {
        name: name.to_string(),
        peer: peer.to_string(),
        s3_peer: s3_url,
        token: token.trim().to_string(),
        prefix: normalize_prefix(prefix),
        enabled: true,
        initial_done: false,
        last_version: 0,
        last_edits_offset: 0,
        files_synced: 0,
        bytes_synced: 0,
        online: false,
        last_error: None,
        last_sync_ts: None,
    };
    links.push(link.clone());
    save_links(config_path, &links)?;
    Ok(link)
}

pub fn remove_link(config_path: &Path, name: &str) -> Result<bool> {
    let mut links = load_links(config_path)?;
    let before = links.len();
    links.retain(|l| l.name != name);
    let removed = links.len() < before;
    if removed {
        save_links(config_path, &links)?;
    }
    Ok(removed)
}

pub fn set_link_enabled(config_path: &Path, name: &str, enabled: bool) -> Result<bool> {
    let mut links = load_links(config_path)?;
    let mut found = false;
    for l in &mut links {
        if l.name == name {
            l.enabled = enabled;
            found = true;
            break;
        }
    }
    if found {
        save_links(config_path, &links)?;
    }
    Ok(found)
}

pub fn format_links_status(links: &[ClusterLink]) -> String {
    if links.is_empty() {
        return "No cluster links configured.".to_string();
    }
    let mut out = String::from(
        "Name            State    Peer                          Prefix       Init  Version  Synced Files  Synced Bytes  Last Error\n",
    );
    for l in links {
        let state = if !l.enabled {
            "paused"
        } else if l.online {
            "online"
        } else if !l.initial_done && l.last_error.is_none() {
            "syncing"
        } else {
            "offline"
        };
        let prefix = if l.prefix.is_empty() {
            "/"
        } else {
            &l.prefix
        };
        let init = if l.initial_done { "yes" } else { "no" };
        let bytes = crate::fs::format_bytes(l.bytes_synced);
        let err = l.last_error.as_deref().unwrap_or("-");
        out.push_str(&format!(
            "{:<14}  {:<7}  {:<28}  {:<11}  {:<4}  {:<7}  {:<12}  {:<12}  {}\n",
            l.name, state, l.peer, prefix, init, l.last_version, l.files_synced, bytes, err
        ));
    }
    out.trim_end().to_string()
}

/// Builds a manifest of all files and directories matching `prefix` for link reconciliation.
pub fn build_manifest(zfs: &ZilogFs, prefix: &str) -> LinkManifest {
    let norm = normalize_prefix(prefix);
    let mut files = BTreeMap::new();
    for (vp, entry) in &zfs.metadata().files {
        if matches_prefix(vp, &norm) {
            files.insert(
                vp.clone(),
                ManifestFile {
                    size: entry.size,
                    sha256: entry.sha256.clone(),
                    uid: entry.uid,
                    gid: entry.gid,
                    mode: entry.mode,
                },
            );
        }
    }
    let mut dirs = Vec::new();
    for vp in zfs.metadata().dirs.keys() {
        if !vp.is_empty() && matches_prefix(vp, &norm) {
            dirs.push(vp.clone());
        }
    }
    LinkManifest { files, dirs }
}

/// Applies a single replicated metadata operation on the destination cluster.
pub fn apply_remote_op(zfs: &mut ZilogFs, op: LinkApplyOp) -> Result<()> {
    match op {
        LinkApplyOp::Mkdir {
            path,
            uid,
            gid,
            mode,
        } => {
            if !path.is_empty() {
                zfs.mkdir(&path)?;
                let _ = zfs.chown(&path, Some(uid), Some(gid));
                let _ = zfs.chmod(&path, mode);
            }
        }
        LinkApplyOp::DeleteFile { path } => {
            let _ = zfs.delete_permanent(&path);
        }
        LinkApplyOp::DeleteDir { path } => {
            let _ = zfs.delete_permanent(&path);
        }
        LinkApplyOp::RenameFile { src, dst } => {
            if zfs.metadata().files.contains_key(&src) {
                zfs.rename(&src, &dst)?;
            }
        }
        LinkApplyOp::SetMeta {
            path,
            uid,
            gid,
            mode,
        } => {
            if zfs.metadata().files.contains_key(&path) || zfs.metadata().dirs.contains_key(&path) {
                let _ = zfs.chown(&path, Some(uid), Some(gid));
                let _ = zfs.chmod(&path, mode);
            }
        }
    }
    Ok(())
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn percent_encode_path(vpath: &str) -> String {
    vpath
        .split('/')
        .map(|seg| {
            let mut out = String::with_capacity(seg.len());
            for b in seg.bytes() {
                if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                    out.push(b as char);
                } else {
                    out.push_str(&format!("%{b:02X}"));
                }
            }
            out
        })
        .collect::<Vec<_>>()
        .join("/")
}

struct ZilogRangeReader {
    cfg_path: PathBuf,
    vpath: String,
    offset: u64,
    total_size: u64,
    buf: Vec<u8>,
    buf_pos: usize,
}

impl ZilogRangeReader {
    fn new(cfg_path: PathBuf, vpath: String, total_size: u64) -> Self {
        Self {
            cfg_path,
            vpath,
            offset: 0,
            total_size,
            buf: Vec::new(),
            buf_pos: 0,
        }
    }
}

impl Read for ZilogRangeReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.buf_pos >= self.buf.len() {
            if self.offset >= self.total_size {
                return Ok(0);
            }
            let remaining = (self.total_size - self.offset) as usize;
            let to_read = remaining.min(STREAM_CHUNK_BYTES);
            let vp = &self.vpath;
            let off = self.offset;
            let data = ZilogFs::with_cached_readonly(&self.cfg_path, |zfs| {
                zfs.read_range(vp, off, to_read)
            })
            .map_err(|e| io::Error::other(e.to_string()))?;
            if data.is_empty() {
                return Ok(0);
            }
            self.offset += data.len() as u64;
            self.buf = data;
            self.buf_pos = 0;
        }
        let avail = self.buf.len() - self.buf_pos;
        let n = avail.min(out.len());
        out[..n].copy_from_slice(&self.buf[self.buf_pos..self.buf_pos + n]);
        self.buf_pos += n;
        Ok(n)
    }
}

fn fetch_remote_manifest(link: &ClusterLink) -> Result<LinkManifest> {
    let q = percent_encode_path(&link.prefix);
    let url = format!("{}/cluster/link/manifest?prefix={q}", link.peer);
    let resp = ureq::get(&url)
        .set("x-zilog-token", &link.token)
        .timeout(Duration::from_secs(30))
        .call()
        .map_err(|e| ZilogError::RemoteError(format!("manifest {url}: {e}")))?;
    let body = resp
        .into_string()
        .map_err(|e| ZilogError::RemoteError(format!("manifest body: {e}")))?;
    let manifest: LinkManifest = serde_json::from_str(&body)?;
    Ok(manifest)
}

fn send_remote_op(link: &ClusterLink, op: &LinkApplyOp) -> Result<()> {
    let url = format!("{}/cluster/link/apply", link.peer);
    let body = serde_json::to_string(op)?;
    ureq::post(&url)
        .set("x-zilog-token", &link.token)
        .set("Content-Type", "application/json")
        .timeout(Duration::from_secs(30))
        .send_string(&body)
        .map_err(|e| ZilogError::RemoteError(format!("apply {url}: {e}")))?;
    Ok(())
}

fn stream_file_to_remote(cfg_path: &Path, link: &ClusterLink, vpath: &str) -> Result<u64> {
    let (size, uid, gid, mode) = ZilogFs::with_cached_readonly(cfg_path, |zfs| {
        let e = zfs.get_entry(vpath)?;
        Ok((e.size, e.uid, e.gid, e.mode))
    })?;
    let enc = percent_encode_path(vpath.trim_start_matches('/'));
    let url = format!("{}/{enc}", link.s3_peer);

    if size == 0 {
        let mut req = ureq::put(&url)
            .set("Content-Length", "0")
            .timeout(Duration::from_secs(60));
        if !link.token.is_empty() {
            req = req.set("X-Zilog-Token", &link.token);
        }
        req.send_bytes(&[])
            .map_err(|e| ZilogError::RemoteError(format!("S3 PUT {url}: {e}")))?;
    } else {
        let reader = ZilogRangeReader::new(cfg_path.to_path_buf(), vpath.to_string(), size);
        let mut req = ureq::put(&url)
            .set("Content-Length", &size.to_string())
            .set("Content-Type", "application/octet-stream")
            .timeout(Duration::from_secs(600));
        if !link.token.is_empty() {
            req = req.set("X-Zilog-Token", &link.token);
        }
        req.send(reader)
            .map_err(|e| ZilogError::RemoteError(format!("S3 PUT {url}: {e}")))?;
    }

    let _ = send_remote_op(
        link,
        &LinkApplyOp::SetMeta {
            path: vpath.trim_start_matches('/').to_string(),
            uid,
            gid,
            mode,
        },
    );
    Ok(size)
}

/// Summary returned by manual `zilog-fs link sync`.
#[derive(Debug, Clone, Default)]
pub struct LinkSyncReport {
    pub missing_on_target: usize,
    pub changed_on_target: usize,
    pub extra_on_target: usize,
    pub skipped: usize,
    pub files_uploaded: usize,
    pub bytes_to_upload: u64,
    pub bytes_uploaded: u64,
    pub files_deleted: usize,
    pub dirs_created: usize,
    pub dirs_deleted: usize,
}

pub fn format_sync_report(name: &str, dry_run: bool, delete: bool, r: &LinkSyncReport) -> String {
    let mode = if dry_run { "DRY-RUN" } else { "SYNCED" };
    let del = if delete { "mirror (--delete)" } else { "copy" };
    format!(
        "Link '{name}' [{mode}, mode={del}]:\n  \
         Missing on target: {} | Changed: {} | Extra on target: {} | Skipped: {}\n  \
         Bytes gap: {} | Uploaded: {} file(s) ({})\n  \
         Dirs created: {} | Files deleted: {} | Dirs deleted: {}",
        r.missing_on_target,
        r.changed_on_target,
        r.extra_on_target,
        r.skipped,
        crate::fs::format_bytes(r.bytes_to_upload),
        r.files_uploaded,
        crate::fs::format_bytes(r.bytes_uploaded),
        r.dirs_created,
        r.files_deleted,
        r.dirs_deleted,
    )
}

/// Runs an on-demand gap check / reconciliation sync for a named link.
/// - `dry_run`: report gap only without mutating the target cluster.
/// - `delete_extra`: remove files & directories on target not present locally (within `prefix`).
/// - `fast`: compare file `size` only instead of `size + sha256`.
pub fn sync_link_now(
    cfg_path: &Path,
    name: &str,
    delete_extra: bool,
    dry_run: bool,
    fast: bool,
) -> Result<LinkSyncReport> {
    let links = load_links(cfg_path)?;
    let mut link = links
        .into_iter()
        .find(|l| l.name == name)
        .ok_or_else(|| ZilogError::RemoteError(format!("Cluster link '{name}' not found")))?;

    let manifest = fetch_remote_manifest(&link)?;
    let edits_len = fs::metadata(ClusterMetadata::edits_path(cfg_path))
        .map(|m| m.len())
        .unwrap_or(0);

    let mode_label = if dry_run { "dry-run" } else { "live" };
    let del_label = if delete_extra { "mirror" } else { "copy" };
    append_link_log(
        cfg_path,
        &format!("LINK SYNC START name={name} mode={mode_label} strategy={del_label} fast={fast}"),
    );

    // Snapshot diff plan under a brief read lock (<1ms), then do ALL HTTP calls lock-free
    // so NFS/S3 writes are never blocked by `link sync`.
    let remote_dirs: std::collections::HashSet<&str> =
        manifest.dirs.iter().map(String::as_str).collect();
    let (snapshot_version, dirs_to_create, files_to_upload, extra_files, mut extra_dirs, mut report) =
        ZilogFs::with_cached_readonly(cfg_path, |zfs| {
            let mut r = LinkSyncReport::default();
            let mut dc = Vec::new();
            for (vp, d) in &zfs.metadata().dirs {
                if vp.is_empty() || !matches_prefix(vp, &link.prefix) {
                    continue;
                }
                if !remote_dirs.contains(vp.as_str()) {
                    dc.push((vp.clone(), d.uid, d.gid, d.mode));
                    r.dirs_created += 1;
                }
            }
            let mut fu = Vec::new();
            for (vp, entry) in &zfs.metadata().files {
                if !matches_prefix(vp, &link.prefix) {
                    continue;
                }
                match manifest.files.get(vp) {
                    Some(rm) if rm.size == entry.size && (fast || rm.sha256 == entry.sha256) => {
                        r.skipped += 1;
                        continue;
                    }
                    Some(_) => r.changed_on_target += 1,
                    None => r.missing_on_target += 1,
                }
                r.bytes_to_upload += entry.size;
                fu.push(vp.clone());
            }
            let mut ef = Vec::new();
            for rpath in manifest.files.keys() {
                if !matches_prefix(rpath, &link.prefix) {
                    continue;
                }
                if !zfs.metadata().files.contains_key(rpath) {
                    r.extra_on_target += 1;
                    ef.push(rpath.clone());
                }
            }
            let ed: Vec<String> = if delete_extra {
                manifest
                    .dirs
                    .iter()
                    .filter(|d| {
                        !d.is_empty()
                            && matches_prefix(d, &link.prefix)
                            && !zfs.metadata().dirs.contains_key(*d)
                    })
                    .cloned()
                    .collect()
            } else {
                Vec::new()
            };
            Ok((zfs.metadata().version, dc, fu, ef, ed, r))
        })?;

    // 1. Missing directories on target (lock-free)
    if !dry_run {
        for (vp, uid, gid, mode) in dirs_to_create {
            send_remote_op(
                &link,
                &LinkApplyOp::Mkdir {
                    path: vp,
                    uid,
                    gid,
                    mode,
                },
            )?;
        }
    }

    // 2. Missing or changed files on target (lock-free)
    let mut ops_since_save = 0u64;
    if !dry_run {
        for vp in files_to_upload {
            let sent = stream_file_to_remote(cfg_path, &link, &vp)?;
            report.files_uploaded += 1;
            report.bytes_uploaded += sent;
            link.files_synced += 1;
            link.bytes_synced += sent;
            link.last_sync_ts = Some(now_unix());
            let msg = format!(
                "LINK SYNC PUT name={name} file={vp} size={sent} uploaded={}",
                report.files_uploaded
            );
            eprintln!("{msg}");
            append_link_log(cfg_path, &msg);
            ops_since_save += 1;
            if ops_since_save >= CHECKPOINT_EVERY_OPS {
                ops_since_save = 0;
                persist_single_link(cfg_path, &link);
            }
        }
    }

    // 3. Extra files & dirs on target (lock-free; only deleted when `delete_extra` is true)
    if delete_extra && !dry_run {
        for rpath in extra_files {
            send_remote_op(
                &link,
                &LinkApplyOp::DeleteFile {
                    path: rpath.clone(),
                },
            )?;
            report.files_deleted += 1;
            let msg = format!("LINK SYNC DEL_FILE name={name} file={rpath}");
            eprintln!("{msg}");
            append_link_log(cfg_path, &msg);
        }
    }

    if delete_extra {
        extra_dirs.sort_by_key(|d| std::cmp::Reverse(d.matches('/').count()));
        for dpath in extra_dirs {
            if !dry_run {
                send_remote_op(
                    &link,
                    &LinkApplyOp::DeleteDir {
                        path: dpath.clone(),
                    },
                )?;
                let msg = format!("LINK SYNC DEL_DIR name={name} dir={dpath}");
                eprintln!("{msg}");
                append_link_log(cfg_path, &msg);
            }
            report.dirs_deleted += 1;
        }
    }

    if !dry_run {
        link.initial_done = true;
        link.last_version = snapshot_version;
        link.last_edits_offset = edits_len;
        link.online = true;
        link.last_error = None;
        link.last_sync_ts = Some(now_unix());
        persist_single_link(cfg_path, &link);
    }

    append_link_log(
        cfg_path,
        &format!(
            "LINK SYNC DONE name={name} mode={mode_label} missing={} changed={} extra={} skipped={} uploaded={} bytes={} deleted_files={} deleted_dirs={}",
            report.missing_on_target,
            report.changed_on_target,
            report.extra_on_target,
            report.skipped,
            report.files_uploaded,
            report.bytes_uploaded,
            report.files_deleted,
            report.dirs_deleted
        ),
    );
    Ok(report)
}

fn sync_initial_snapshot(cfg_path: &Path, link: &mut ClusterLink) -> Result<()> {
    let manifest = fetch_remote_manifest(link)?;
    let edits_len = fs::metadata(ClusterMetadata::edits_path(cfg_path))
        .map(|m| m.len())
        .unwrap_or(0);

    let remote_dirs: std::collections::HashSet<&str> =
        manifest.dirs.iter().map(String::as_str).collect();
    let (snapshot_version, dirs_to_create, files_to_upload) =
        ZilogFs::with_cached_readonly(cfg_path, |zfs| {
            let mut dc = Vec::new();
            for (vp, d) in &zfs.metadata().dirs {
                if vp.is_empty() || !matches_prefix(vp, &link.prefix) {
                    continue;
                }
                if !remote_dirs.contains(vp.as_str()) {
                    dc.push((vp.clone(), d.uid, d.gid, d.mode));
                }
            }
            let mut fu = Vec::new();
            for (vp, entry) in &zfs.metadata().files {
                if !matches_prefix(vp, &link.prefix) {
                    continue;
                }
                if let Some(rm) = manifest.files.get(vp)
                    && rm.size == entry.size
                    && rm.sha256 == entry.sha256
                {
                    continue;
                }
                fu.push(vp.clone());
            }
            Ok((zfs.metadata().version, dc, fu))
        })?;

    // 1. Ensure directories exist on target (lock-free)
    for (vp, uid, gid, mode) in dirs_to_create {
        send_remote_op(
            link,
            &LinkApplyOp::Mkdir {
                path: vp,
                uid,
                gid,
                mode,
            },
        )?;
    }

    // 2. Stream missing or changed files (lock-free)
    let mut ops_since_save = 0u64;
    for vp in files_to_upload {
        let sent = stream_file_to_remote(cfg_path, link, &vp)?;
        link.files_synced += 1;
        link.bytes_synced += sent;
        link.last_sync_ts = Some(now_unix());
        ops_since_save += 1;
        if ops_since_save >= CHECKPOINT_EVERY_OPS {
            ops_since_save = 0;
            persist_single_link(cfg_path, link);
        }
    }

    link.initial_done = true;
    link.last_version = snapshot_version;
    link.last_edits_offset = edits_len;
    link.online = true;
    link.last_error = None;
    link.last_sync_ts = Some(now_unix());
    Ok(())
}

fn sync_incremental_edits(cfg_path: &Path, link: &mut ClusterLink) -> Result<()> {
    let edits_path = ClusterMetadata::edits_path(cfg_path);
    if !edits_path.exists() {
        return Ok(());
    }
    let edits_len = fs::metadata(&edits_path).map(|m| m.len()).unwrap_or(0);
    if edits_len < link.last_edits_offset {
        // Edits log was checkpointed/truncated -> run snapshot reconciliation to stay lossless.
        return sync_initial_snapshot(cfg_path, link);
    }
    if edits_len == link.last_edits_offset {
        // Light heartbeat check only when we were offline so status recovers automatically.
        if !link.online {
            let _ = fetch_remote_manifest(link)?;
            link.online = true;
            link.last_error = None;
        }
        return Ok(());
    }

    let mut file = File::open(&edits_path)?;
    file.seek(SeekFrom::Start(link.last_edits_offset))?;
    let mut reader = BufReader::new(file);
    let mut pos = link.last_edits_offset;
    let mut line = String::new();
    let mut ops_since_save = 0u64;

    loop {
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 || !line.ends_with('\n') {
            break;
        }
        let next_pos = pos + n as u64;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            pos = next_pos;
            continue;
        }
        let Ok(edit) = serde_json::from_str::<MetadataEdit>(trimmed) else {
            pos = next_pos;
            continue;
        };

        match edit {
            MetadataEdit::UpsertFile { version, entry, .. } => {
                if version > link.last_version && matches_prefix(&entry.virtual_path, &link.prefix)
                {
                    let exists = ZilogFs::with_cached_readonly(cfg_path, |zfs| {
                        Ok(zfs.metadata().files.contains_key(&entry.virtual_path))
                    })?;
                    if exists {
                        let sent = stream_file_to_remote(cfg_path, link, &entry.virtual_path)?;
                        link.files_synced += 1;
                        link.bytes_synced += sent;
                        link.last_sync_ts = Some(now_unix());
                    }
                    link.last_version = version;
                }
            }
            MetadataEdit::DeleteFile {
                version,
                virtual_path,
                ..
            } => {
                if version > link.last_version && matches_prefix(&virtual_path, &link.prefix) {
                    send_remote_op(&*link, &LinkApplyOp::DeleteFile { path: virtual_path })?;
                    link.last_version = version;
                    link.last_sync_ts = Some(now_unix());
                }
            }
            MetadataEdit::UpsertDir { version, dir } => {
                if version > link.last_version
                    && !dir.virtual_path.is_empty()
                    && matches_prefix(&dir.virtual_path, &link.prefix)
                {
                    send_remote_op(
                        &*link,
                        &LinkApplyOp::Mkdir {
                            path: dir.virtual_path,
                            uid: dir.uid,
                            gid: dir.gid,
                            mode: dir.mode,
                        },
                    )?;
                    link.last_version = version;
                    link.last_sync_ts = Some(now_unix());
                }
            }
            MetadataEdit::DeleteDir {
                version,
                virtual_path,
            } => {
                if version > link.last_version
                    && !virtual_path.is_empty()
                    && matches_prefix(&virtual_path, &link.prefix)
                {
                    send_remote_op(&*link, &LinkApplyOp::DeleteDir { path: virtual_path })?;
                    link.last_version = version;
                    link.last_sync_ts = Some(now_unix());
                }
            }
            MetadataEdit::RenameFile {
                version, src, dst, ..
            } => {
                if version > link.last_version {
                    let src_match = matches_prefix(&src, &link.prefix);
                    let dst_match = matches_prefix(&dst, &link.prefix);
                    if src_match && dst_match {
                        send_remote_op(&*link, &LinkApplyOp::RenameFile { src, dst })?;
                    } else if dst_match {
                        let exists = ZilogFs::with_cached_readonly(cfg_path, |zfs| {
                            Ok(zfs.metadata().files.contains_key(&dst))
                        })?;
                        if exists {
                            let sent = stream_file_to_remote(cfg_path, link, &dst)?;
                            link.files_synced += 1;
                            link.bytes_synced += sent;
                        }
                    } else if src_match {
                        send_remote_op(&*link, &LinkApplyOp::DeleteFile { path: src })?;
                    }
                    link.last_version = version;
                    link.last_sync_ts = Some(now_unix());
                }
            }
        }

        pos = next_pos;
        link.last_edits_offset = pos;
        ops_since_save += 1;
        if ops_since_save >= CHECKPOINT_EVERY_OPS {
            ops_since_save = 0;
            persist_single_link(cfg_path, link);
        }
    }

    link.last_edits_offset = pos;
    link.online = true;
    link.last_error = None;
    Ok(())
}

fn persist_single_link(cfg_path: &Path, updated: &ClusterLink) {
    if let Ok(mut links) = load_links(cfg_path)
        && let Some(slot) = links.iter_mut().find(|l| l.name == updated.name)
    {
        slot.initial_done = updated.initial_done;
        slot.last_version = updated.last_version;
        slot.last_edits_offset = updated.last_edits_offset;
        slot.files_synced = updated.files_synced;
        slot.bytes_synced = updated.bytes_synced;
        slot.online = updated.online;
        slot.last_error = updated.last_error.clone();
        slot.last_sync_ts = updated.last_sync_ts;
        let _ = save_links(cfg_path, &links);
    }
}

/// Spawns the non-blocking background cluster link worker thread on the Master node.
pub fn spawn_link_thread(cfg_path: Arc<PathBuf>) {
    thread::spawn(move || {
        let mut next_retry: HashMap<String, (Instant, u64)> = HashMap::new();
        loop {
            thread::sleep(Duration::from_secs(LINK_TICK_SECS));

            // Only run on Active Master (VIP holder when HA is enabled).
            // Read only the small TOML config here (never load SQLite every 3s!).
            let is_active = match crate::config::ZilogConfig::load(cfg_path.as_path()) {
                Ok(cfg) => {
                    if cfg.vip.is_some() {
                        crate::s3::is_holding_vip()
                    } else {
                        true
                    }
                }
                Err(_) => false,
            };
            if !is_active {
                continue;
            }

            let links = match load_links(cfg_path.as_path()) {
                Ok(v) if !v.is_empty() => v,
                _ => continue,
            };

            for mut link in links {
                if !link.enabled {
                    continue;
                }
                if let Some((retry_at, _)) = next_retry.get(&link.name)
                    && Instant::now() < *retry_at
                {
                    continue;
                }

                let res = if !link.initial_done {
                    sync_initial_snapshot(cfg_path.as_path(), &mut link)
                } else {
                    sync_incremental_edits(cfg_path.as_path(), &mut link)
                };

                match res {
                    Ok(()) => {
                        next_retry.remove(&link.name);
                        persist_single_link(cfg_path.as_path(), &link);
                    }
                    Err(e) => {
                        let prev = next_retry.get(&link.name).map(|x| x.1).unwrap_or(0);
                        let backoff_secs = match prev {
                            0 => 5,
                            5 => 15,
                            _ => 30,
                        };
                        link.online = false;
                        link.last_error = Some(e.to_string());
                        append_link_log(
                            cfg_path.as_path(),
                            &format!(
                                "LINK ERROR name={} backoff={}s err={e}",
                                link.name, backoff_secs
                            ),
                        );
                        next_retry.insert(
                            link.name.clone(),
                            (Instant::now() + Duration::from_secs(backoff_secs), backoff_secs),
                        );
                        persist_single_link(cfg_path.as_path(), &link);
                    }
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_prefix_matching() {
        assert!(matches_prefix("hdd-immich/a.jpg", ""));
        assert!(matches_prefix("hdd-immich/a.jpg", "/"));
        assert!(matches_prefix("hdd-immich/a.jpg", "/hdd-immich"));
        assert!(matches_prefix("hdd-immich", "hdd-immich/"));
        assert!(!matches_prefix("hdd-immich-2/a.jpg", "hdd-immich"));
        assert!(!matches_prefix("other/a.jpg", "hdd-immich"));
    }

    #[test]
    fn test_derive_s3_peer() {
        assert_eq!(
            derive_s3_peer("http://192.168.100.179:9001"),
            "http://192.168.100.179:9000"
        );
        assert_eq!(
            derive_s3_peer("https://node.local:9001/"),
            "https://node.local:9000"
        );
    }

    #[test]
    fn test_link_state_crud() {
        let dir = std::env::temp_dir().join(format!("zilog_link_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let cfg = dir.join("zilog-fs.toml");

        let added = add_link(
            &cfg,
            "dr-179",
            "http://192.168.100.179:9001",
            None,
            "tok123",
            "/hdd-immich/",
        )
        .unwrap();
        assert_eq!(added.s3_peer, "http://192.168.100.179:9000");
        assert_eq!(added.prefix, "hdd-immich");
        assert!(added.enabled);

        assert!(set_link_enabled(&cfg, "dr-179", false).unwrap());
        let list = load_links(&cfg).unwrap();
        assert_eq!(list.len(), 1);
        assert!(!list[0].enabled);

        let status = format_links_status(&list);
        assert!(status.contains("dr-179"));
        assert!(status.contains("paused"));

        assert!(remove_link(&cfg, "dr-179").unwrap());
        assert!(load_links(&cfg).unwrap().is_empty());

        let _ = fs::remove_dir_all(&dir);
    }
}
