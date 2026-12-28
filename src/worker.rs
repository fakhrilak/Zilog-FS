use crate::error::{Result, ZilogError};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use tiny_http::{Header, Method, Response, StatusCode};

fn http_agent() -> &'static ureq::Agent {
    static AGENT: OnceLock<ureq::Agent> = OnceLock::new();
    AGENT.get_or_init(|| {
        ureq::AgentBuilder::new()
            .max_idle_connections(64)
            .max_idle_connections_per_host(32)
            .timeout_connect(std::time::Duration::from_secs(5))
            .timeout_read(std::time::Duration::from_secs(60))
            .timeout_write(std::time::Duration::from_secs(60))
            .build()
    })
}

const BLOCK_FILE: &str = "zilog.blk";
const META_FILE: &str = "zilog.meta";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerDiskConfig {
    pub id: String,
    pub path: PathBuf,
    /// When `Some(true)`, refuse startup/writes if this path shares the OS root filesystem device.
    /// When `None`, auto-enabled for paths under `/data/`, `/mnt/`, or `/media/`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub require_mount: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerConfig {
    pub listen: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advertise: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub master: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default)]
    pub clean_on_join: bool,
    /// When `true`, exit the worker immediately if any guarded disk unmounts at runtime.
    #[serde(default)]
    pub stop_on_unmount: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_cert: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_key: Option<PathBuf>,
    pub disks: Vec<WorkerDiskConfig>,
}

/// Returns the Unix `st_dev` for `path` (or its nearest existing ancestor).
fn device_id_of(path: &Path) -> Option<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let mut cur = Some(path);
        while let Some(p) = cur {
            if let Ok(meta) = fs::metadata(p) {
                return Some(meta.dev());
            }
            cur = p.parent();
        }
        None
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

fn is_protected_mount_path(path: &Path) -> bool {
    let s = path.to_string_lossy();
    s.starts_with("/data/") || s.starts_with("/mnt/") || s.starts_with("/media/")
}

fn effective_require_mount(d: &WorkerDiskConfig) -> bool {
    d.require_mount.unwrap_or_else(|| is_protected_mount_path(&d.path))
}

fn check_disk_mount(
    path: &Path,
    expected_dev: Option<u64>,
    require_mount: bool,
) -> std::result::Result<(), String> {
    let cur_dev = device_id_of(path);
    if require_mount {
        let root_dev = device_id_of(Path::new("/"));
        if let (Some(cd), Some(rd)) = (cur_dev, root_dev)
            && cd == rd
        {
            return Err(format!(
                "Disk '{}' is NOT mounted (shares OS root filesystem dev={rd}); refusing access to protect OS disk",
                path.display()
            ));
        }
    }
    if let (Some(ed), Some(cd)) = (expected_dev, cur_dev)
        && cd != ed
    {
        return Err(format!(
            "Disk '{}' changed backing device (expected dev={ed}, got dev={cd}); disk likely unmounted",
            path.display()
        ));
    }
    Ok(())
}

/// Finds the longest matching `/etc/fstab` mount point for `disk_path`, returning `(mount_point, optional_uuid)`.
fn find_fstab_mount_entry(fstab_content: &str, disk_path: &Path) -> Option<(PathBuf, Option<String>)> {
    let mut best: Option<(PathBuf, Option<String>)> = None;
    for line in fstab_content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut cols = trimmed.split_whitespace();
        let spec = cols.next()?;
        let mnt_str = cols.next()?;
        if mnt_str == "/" || mnt_str == "none" || mnt_str == "swap" {
            continue;
        }
        let mnt = PathBuf::from(mnt_str);
        if disk_path.starts_with(&mnt) {
            let uuid = spec
                .strip_prefix("UUID=")
                .map(|s| s.trim_matches('"').to_string());
            let is_longer = best
                .as_ref()
                .map(|(b, _)| mnt.as_os_str().len() > b.as_os_str().len())
                .unwrap_or(true);
            if is_longer {
                best = Some((mnt, uuid));
            }
        }
    }
    best
}

/// Self-heals an unmounted `/data/*` disk if its UUID still exists in `/dev/disk/by-uuid`:
/// 1. Verifies the disk's `/etc/fstab` UUID is currently present on the system.
/// 2. Double-checks `st_dev(mount_point) == st_dev("/")` so mounted disks are NEVER touched.
/// 3. Removes stray files accidentally written under the unmounted mount point on `/`.
/// 4. Runs `mount <mount_point>` and verifies `st_dev(mount_point) != st_dev("/")`.
fn try_self_heal_mount(disk_path: &Path) -> std::result::Result<(), String> {
    let fstab = fs::read_to_string("/etc/fstab")
        .map_err(|e| format!("Cannot read /etc/fstab for self-heal: {e}"))?;
    let (mnt, opt_uuid) = find_fstab_mount_entry(&fstab, disk_path).ok_or_else(|| {
        format!(
            "No /etc/fstab mount entry found for '{}'; refusing to write to OS root disk",
            disk_path.display()
        )
    })?;

    if let Some(ref uuid) = opt_uuid {
        let by_uuid = Path::new("/dev/disk/by-uuid").join(uuid);
        if !by_uuid.exists() {
            return Err(format!(
                "Disk UUID '{uuid}' for '{}' is missing (/dev/disk/by-uuid/{uuid} not found); stopping to protect OS root disk",
                mnt.display()
            ));
        }
    }

    let root_dev = device_id_of(Path::new("/"));
    let cur_dev = device_id_of(&mnt);
    if let (Some(cd), Some(rd)) = (cur_dev, root_dev)
        && cd == rd
    {
        // Safe to clean stray files written directly onto the OS root disk under `mnt`
        if let Ok(entries) = fs::read_dir(&mnt) {
            for entry in entries.flatten() {
                let ep = entry.path();
                // Double-check mount state before deleting each entry
                if device_id_of(&mnt) != root_dev {
                    break;
                }
                if ep.is_dir() {
                    let _ = fs::remove_dir_all(&ep);
                } else {
                    let _ = fs::remove_file(&ep);
                }
            }
        }
        eprintln!(
            "INFO: Self-healing mount '{}' (UUID {:?} present); running mount ...",
            mnt.display(),
            opt_uuid
        );
        let status = std::process::Command::new("mount")
            .arg(&mnt)
            .status()
            .map_err(|e| format!("Failed to execute mount '{}': {e}", mnt.display()))?;
        if !status.success() {
            return Err(format!(
                "Self-heal mount '{}' failed (exit {:?})",
                mnt.display(),
                status.code()
            ));
        }
    }

    let after_dev = device_id_of(&mnt);
    if let (Some(ad), Some(rd)) = (after_dev, root_dev)
        && ad == rd
    {
        return Err(format!(
            "Mount '{}' still shares OS root filesystem dev={rd} after remount attempt",
            mnt.display()
        ));
    }
    eprintln!(
        "INFO: Self-heal mount '{}' succeeded (dev={:?} != root dev={:?})",
        mnt.display(),
        after_dev,
        root_dev
    );
    Ok(())
}

impl WorkerConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)?;
        let cfg: Self = toml::from_str(&raw)?;
        if cfg.disks.is_empty() {
            return Err(ZilogError::NoActiveDisks);
        }
        Ok(cfg)
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let s = toml::to_string_pretty(self)?;
        fs::write(path, s)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerStats {
    pub ok: bool,
    pub blk_bytes: u64,
    #[serde(default)]
    pub blk_allocated_bytes: Option<u64>,
    pub meta_bytes: u64,
    pub fs_total: Option<u64>,
    pub fs_avail: Option<u64>,
    #[serde(default)]
    pub data_dir: String,
}

/// Returns actual on-disk allocated bytes for a file (`st_blocks * 512` on Unix, matching `du`).
/// Falls back to apparent length on non-Unix platforms.
pub(crate) fn file_allocated_bytes(meta: &fs::Metadata) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        meta.blocks().saturating_mul(512)
    }
    #[cfg(not(unix))]
    {
        meta.len()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinRequest {
    pub id: String,
    pub endpoint: String,
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub clean: bool,
}

/// Runs a multi-disk zilog-FS storage worker HTTP server and optionally auto-joins a master.
pub fn serve_worker_config(cfg: WorkerConfig) -> Result<()> {
    serve_worker_config_with_path(cfg, None)
}

/// Runs a multi-disk zilog-FS storage worker HTTP server, tracking its config file path
/// so `/evict-self` or a `403` revocation from master can cleanly remove its token & config.
pub fn serve_worker_config_with_path(cfg: WorkerConfig, config_path: Option<PathBuf>) -> Result<()> {
    if cfg.disks.is_empty() {
        return Err(ZilogError::NoActiveDisks);
    }

    let mut disk_map: HashMap<String, (PathBuf, Arc<Mutex<()>>, Option<u64>, bool)> = HashMap::new();
    for d in &cfg.disks {
        let req_mnt = effective_require_mount(d);
        if let Err(msg) = check_disk_mount(&d.path, None, req_mnt) {
            eprintln!("WARN: {msg}");
            if req_mnt {
                if let Err(heal_err) = try_self_heal_mount(&d.path) {
                    eprintln!("ERROR: {heal_err}");
                    return Err(ZilogError::RemoteError(heal_err));
                }
            } else {
                return Err(ZilogError::RemoteError(msg));
            }
        }
        let expected_dev = device_id_of(&d.path);
        if cfg.clean_on_join && d.path.exists() {
            let _ = fs::remove_file(d.path.join(BLOCK_FILE));
            let _ = fs::remove_file(d.path.join(META_FILE));
            let _ = fs::remove_file(d.path.join("zilog.meta.tmp"));
        }
        fs::create_dir_all(&d.path)?;
        let blk_path = d.path.join(BLOCK_FILE);
        if !blk_path.exists() {
            OpenOptions::new().create(true).write(true).open(&blk_path)?;
        }
        disk_map.insert(
            d.id.clone(),
            (d.path.clone(), Arc::new(Mutex::new(())), expected_dev, req_mnt),
        );
    }

    let stop_on_unmount = cfg.stop_on_unmount;
    let default_disk = disk_map
        .get(&cfg.disks[0].id)
        .cloned()
        .unwrap_or_else(|| {
            (
                cfg.disks[0].path.clone(),
                Arc::new(Mutex::new(())),
                device_id_of(&cfg.disks[0].path),
                effective_require_mount(&cfg.disks[0]),
            )
        });
    let worker_disk_paths: Arc<Vec<PathBuf>> =
        Arc::new(cfg.disks.iter().map(|d| d.path.clone()).collect());
    let disk_map = Arc::new(disk_map);
    let (server, live_tls, scheme) = crate::tls::bind_with_optional_tls(
        &cfg.listen,
        cfg.tls_cert.as_deref(),
        cfg.tls_key.as_deref(),
        "worker",
    )?;
    println!(
        "zilog-FS worker listening on {scheme}://{} ({} disk(s))",
        cfg.listen,
        cfg.disks.len()
    );
    for d in &cfg.disks {
        println!("  - disk '{}' -> {}", d.id, d.path.display());
    }

    // Auto-join master in a background thread with retry until accepted.
    let worker_tls_cert = cfg.tls_cert.clone();
    let worker_tls_key = cfg.tls_key.clone();
    let pull_live_tls = live_tls.clone();
    if let Some(master_url) = cfg.master.clone() {
        let adv = resolve_advertise_url(&cfg.listen, cfg.advertise.as_deref(), &master_url);
        let disks = cfg.disks.clone();
        let token = cfg.token.clone();
        let clean_on_join = cfg.clean_on_join;
        let evict_cfg_path = config_path.clone();
        let evict_disk_paths = Arc::clone(&worker_disk_paths);
        let pull_cert_path = worker_tls_cert.clone();
        let pull_key_path = worker_tls_key.clone();
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(200));
            let master = master_url.trim_end_matches('/');
            // Pull master TLS cert/key on startup if master has TLS configured.
            if let Ok(Some(bundle)) = crate::tls::pull_tls_from_master(master, token.as_deref()) {
                let (cp, kp) = crate::tls::resolve_tls_paths(
                    pull_cert_path.as_deref(),
                    pull_key_path.as_deref(),
                );
                let local_fp = fs::read(&cp)
                    .ok()
                    .map(|b| crate::tls::cert_fingerprint_sha256(&b));
                if local_fp.as_deref() != Some(bundle.fingerprint.as_str()) {
                    if let Err(e) = crate::tls::write_tls_files_atomic(
                        &cp,
                        &kp,
                        &bundle.cert_pem,
                        &bundle.key_pem,
                    ) {
                        eprintln!("Failed to save pulled TLS cert from master: {e}");
                    } else {
                        if let Some(ref live) = pull_live_tls {
                            let _ = live.reload_from_bundle(&bundle);
                        }
                        println!(
                            "Synced TLS cert from master {} -> {} (fp={})",
                            master,
                            cp.display(),
                            &bundle.fingerprint[..16.min(bundle.fingerprint.len())]
                        );
                    }
                }
            }
            let mut pending: Vec<WorkerDiskConfig> = disks;
            while !pending.is_empty() {
                let mut failed = Vec::new();
                for d in pending {
                    let endpoint = format!("{}/disks/{}", adv.trim_end_matches('/'), d.id);
                    let host = fs::read_to_string("/etc/hostname")
                        .map(|s| s.trim().to_string())
                        .unwrap_or_else(|_| "worker".to_string());
                    let desc = format!("{host}:{}", d.path.display());
                    let req = JoinRequest {
                        id: d.id.clone(),
                        endpoint: endpoint.clone(),
                        token: token.clone(),
                        description: Some(desc),
                        clean: clean_on_join,
                    };
                    match serde_json::to_string(&req) {
                        Ok(body) => {
                            let url = format!("{master}/cluster/join");
                            match ureq::post(&url)
                                .timeout(std::time::Duration::from_secs(60))
                                .set("Content-Type", "application/json")
                                .send_string(&body)
                            {
                                Ok(_) => {
                                    println!("Joined master {master} as '{}' ({endpoint})", d.id);
                                }
                                Err(ureq::Error::Status(401, _)) => {
                                    eprintln!("Join rejected by {master} for '{}': invalid token", d.id);
                                }
                                Err(ureq::Error::Status(403, _)) => {
                                    eprintln!(
                                        "Host revoked/evicted by {master}; removing local worker config/token and stopping worker."
                                    );
                                    evict_local_worker_files(
                                        evict_cfg_path.as_deref(),
                                        &evict_disk_paths,
                                    );
                                    stop_local_worker_service_and_exit();
                                }
                                Err(e) => {
                                    eprintln!(
                                        "Failed to join master {master} for '{}': {e} (retrying in 5s)",
                                        d.id
                                    );
                                    failed.push(d);
                                }
                            }
                        }
                        Err(e) => eprintln!("Join serialize error: {e}"),
                    }
                }
                pending = failed;
                if !pending.is_empty() {
                    std::thread::sleep(std::time::Duration::from_secs(5));
                }
            }
        });
    }

    let worker_token = Arc::new(cfg.token.clone());
    let worker_cfg_path = Arc::new(config_path);
    let worker_tls_paths = Arc::new(crate::tls::resolve_tls_paths(
        cfg.tls_cert.as_deref(),
        cfg.tls_key.as_deref(),
    ));
    let worker_live_tls = live_tls;
    for mut req in server.incoming_requests() {
        let disk_map = Arc::clone(&disk_map);
        let default_disk = default_disk.clone();
        let worker_token = Arc::clone(&worker_token);
        let worker_cfg_path = Arc::clone(&worker_cfg_path);
        let worker_disk_paths = Arc::clone(&worker_disk_paths);
        let worker_tls_paths = Arc::clone(&worker_tls_paths);
        let worker_live_tls = worker_live_tls.clone();
        std::thread::spawn(move || {
            let url = req.url().to_string();
            let (raw_path, query) = url.split_once('?').unwrap_or((&url, ""));
            let method = req.method().clone();

            if method == Method::Post && raw_path == "/internal/tls" {
                let req_tok = req
                    .headers()
                    .iter()
                    .find(|h| h.field.equiv("X-Zilog-Token"))
                    .map(|h| h.value.as_str().to_string());
                let resp = if let Some(ref expected) = *worker_token
                    && !expected.is_empty()
                    && req_tok.as_deref() != Some(expected.as_str())
                {
                    Response::from_data(b"Unauthorized".to_vec())
                        .with_status_code(StatusCode(401))
                } else {
                    let mut body = String::new();
                    if let Err(e) = req.as_reader().read_to_string(&mut body) {
                        Response::from_data(format!("Read error: {e}").into_bytes())
                            .with_status_code(StatusCode(400))
                    } else {
                        match serde_json::from_str::<crate::tls::TlsBundle>(&body) {
                            Ok(bundle) => {
                                let (cp, kp) = worker_tls_paths.as_ref();
                                if let Err(e) = crate::tls::build_server_config(
                                    bundle.cert_pem.as_bytes(),
                                    bundle.key_pem.as_bytes(),
                                ) {
                                    Response::from_data(e.to_string().into_bytes())
                                        .with_status_code(StatusCode(400))
                                } else if let Err(e) = crate::tls::write_tls_files_atomic(
                                    cp,
                                    kp,
                                    &bundle.cert_pem,
                                    &bundle.key_pem,
                                ) {
                                    Response::from_data(e.to_string().into_bytes())
                                        .with_status_code(StatusCode(500))
                                } else {
                                    let reloaded = if let Some(ref live) = worker_live_tls {
                                        let _ = live.reload_from_bundle(&bundle);
                                        "reloaded"
                                    } else {
                                        "saved"
                                    };
                                    println!(
                                        "TLS cert updated via /internal/tls ({reloaded}, fp={})",
                                        &bundle.fingerprint[..16.min(bundle.fingerprint.len())]
                                    );
                                    Response::from_data(
                                        format!(
                                            "{reloaded}:{}",
                                            &bundle.fingerprint[..16.min(bundle.fingerprint.len())]
                                        )
                                        .into_bytes(),
                                    )
                                    .with_status_code(StatusCode(200))
                                }
                            }
                            Err(e) => Response::from_data(format!("Bad JSON: {e}").into_bytes())
                                .with_status_code(StatusCode(400)),
                        }
                    }
                };
                let _ = req.respond(resp);
                return;
            }

            if method == Method::Post && raw_path == "/evict-self" {
                let req_tok = req
                    .headers()
                    .iter()
                    .find(|h| h.field.equiv("X-Zilog-Token"))
                    .map(|h| h.value.as_str().to_string());
                let resp = if let Some(ref expected) = *worker_token
                    && !expected.is_empty()
                    && req_tok.as_deref() != Some(expected.as_str())
                {
                    Response::from_data(b"Unauthorized".to_vec())
                        .with_status_code(StatusCode(401))
                } else {
                    evict_local_worker_files(worker_cfg_path.as_deref(), &worker_disk_paths);
                    println!("Worker evicted via /evict-self; local worker disks, config & token removed.");
                    std::thread::spawn(|| {
                        std::thread::sleep(std::time::Duration::from_millis(300));
                        stop_local_worker_service_and_exit();
                    });
                    Response::from_data(b"EVICTED".to_vec()).with_status_code(StatusCode(200))
                };
                let _ = req.respond(resp);
                return;
            }

            // Route either `/disks/<id>/<subpath>` or legacy `/<subpath>` (using first disk).
            let (target, subpath): (Option<(PathBuf, Arc<Mutex<()>>, Option<u64>, bool)>, &str) =
                if let Some(rest) = raw_path.strip_prefix("/disks/") {
                    if let Some((disk_id, sub)) = rest.split_once('/') {
                        (disk_map.get(disk_id).cloned(), sub)
                    } else {
                        (disk_map.get(rest).cloned(), "health")
                    }
                } else {
                    (Some(default_disk), raw_path.trim_start_matches('/'))
                };

            let resp = match target {
                None => Response::from_data(b"Unknown disk id".to_vec())
                    .with_status_code(StatusCode(404)),
                Some((data_dir, lock, expected_dev, req_mnt)) => {
                    let needs_auth = subpath != "health";
                    let unauthorized = needs_auth
                        && worker_token
                            .as_deref()
                            .is_some_and(|expected| {
                                !expected.is_empty()
                                    && req
                                        .headers()
                                        .iter()
                                        .find(|h| h.field.equiv("X-Zilog-Token"))
                                        .map(|h| h.value.as_str())
                                        != Some(expected)
                            });
                    if unauthorized {
                        Response::from_data(b"Unauthorized".to_vec())
                            .with_status_code(StatusCode(401))
                    } else if let Err(msg) = check_disk_mount(&data_dir, expected_dev, req_mnt) {
                        let healed = req_mnt && try_self_heal_mount(&data_dir).is_ok()
                            && check_disk_mount(&data_dir, None, req_mnt).is_ok();
                        if !healed {
                            eprintln!("ERROR: {msg}");
                            if stop_on_unmount {
                                eprintln!("ERROR: stop_on_unmount=true — stopping worker to prevent writes to OS disk!");
                                std::thread::spawn(|| {
                                    std::thread::sleep(std::time::Duration::from_millis(150));
                                    std::process::exit(1);
                                });
                            }
                            Response::from_data(msg.into_bytes()).with_status_code(StatusCode(503))
                        } else {
                            match (method, subpath) {
                                (Method::Get, "health") => handle_health(&data_dir),
                                (Method::Get, "meta") => handle_get_meta(&data_dir),
                                (Method::Put, "meta") => {
                                    let _g = lock.lock().unwrap();
                                    handle_put_meta(&data_dir, req.as_reader())
                                }
                                (Method::Post, "blocks/write") => {
                                    let _g = lock.lock().unwrap();
                                    handle_write_blocks(&data_dir, query, req.as_reader())
                                }
                                (Method::Get, "blocks/read") => handle_read_blocks(&data_dir, query),
                                (Method::Post, "blocks/truncate") => {
                                    let _g = lock.lock().unwrap();
                                    handle_truncate(&data_dir, query)
                                }
                                (Method::Post, "blocks/relocate") => {
                                    let _g = lock.lock().unwrap();
                                    handle_relocate(&data_dir, req.as_reader())
                                }
                                _ => Response::from_data(b"Not Found".to_vec())
                                    .with_status_code(StatusCode(404)),
                            }
                        }
                    } else {
                        match (method, subpath) {
                            (Method::Get, "health") => handle_health(&data_dir),
                            (Method::Get, "meta") => handle_get_meta(&data_dir),
                            (Method::Put, "meta") => {
                                let _g = lock.lock().unwrap();
                                handle_put_meta(&data_dir, req.as_reader())
                            }
                            (Method::Post, "blocks/write") => {
                                let _g = lock.lock().unwrap();
                                handle_write_blocks(&data_dir, query, req.as_reader())
                            }
                            (Method::Get, "blocks/read") => handle_read_blocks(&data_dir, query),
                            (Method::Post, "blocks/truncate") => {
                                let _g = lock.lock().unwrap();
                                handle_truncate(&data_dir, query)
                            }
                            (Method::Post, "blocks/relocate") => {
                                let _g = lock.lock().unwrap();
                                handle_relocate(&data_dir, req.as_reader())
                            }
                            _ => Response::from_data(b"Not Found".to_vec())
                                .with_status_code(StatusCode(404)),
                        }
                    }
                }
            };
            let _ = req.respond(resp);
        });
    }

    Ok(())
}

/// Backward-compatible single-disk entry point used by existing tests.
pub fn serve_worker(listen: &str, data_dir: &Path) -> Result<()> {
    serve_worker_config(WorkerConfig {
        listen: listen.to_string(),
        advertise: None,
        master: None,
        token: None,
        clean_on_join: false,
        stop_on_unmount: false,
        tls_cert: None,
        tls_key: None,
        disks: vec![WorkerDiskConfig {
            id: "default".to_string(),
            path: data_dir.to_path_buf(),
            require_mount: Some(false),
        }],
    })
}

/// Removes all zilog-FS data/metadata files (`zilog.*`) from each configured worker disk directory.
pub(crate) fn clean_worker_disk_dirs(disk_paths: &[PathBuf]) {
    for dir in disk_paths {
        if !dir.exists() {
            continue;
        }
        let _ = fs::remove_file(dir.join(BLOCK_FILE));
        let _ = fs::remove_file(dir.join(META_FILE));
        let _ = fs::remove_file(dir.join("zilog.meta.tmp"));
        let _ = fs::remove_file(dir.join("zilog.blk.tmp"));
        let _ = fs::remove_file(dir.join("zilog.edits"));
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str()
                    && name.starts_with("zilog.")
                {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
    }
}

fn evict_local_worker_files(config_path: Option<&Path>, disk_paths: &[PathBuf]) {
    let mut dirs_to_clean: Vec<PathBuf> = disk_paths.to_vec();
    if dirs_to_clean.is_empty() {
        let probe = config_path.unwrap_or_else(|| Path::new("/etc/zilog-fs/worker.toml"));
        if let Ok(wcfg) = WorkerConfig::load(probe) {
            dirs_to_clean.extend(wcfg.disks.into_iter().map(|d| d.path));
        }
    }
    clean_worker_disk_dirs(&dirs_to_clean);

    let is_etc = match config_path {
        Some(p) => {
            let _ = fs::remove_file(p);
            p.starts_with("/etc/zilog-fs")
        }
        None => {
            let _ = fs::remove_file("/etc/zilog-fs/worker.toml");
            true
        }
    };
    if is_etc {
        let _ = fs::remove_file("/etc/zilog-fs/zilog-fs.toml");
        let _ = fs::remove_file("/etc/zilog-fs/zilog-fs.meta");
        let _ = fs::remove_file("/etc/zilog-fs/zilog-fs.edits");
        let _ = fs::remove_file("/etc/zilog-fs/zilog-fs.toml.lock");
    }
}

fn stop_local_worker_service_and_exit() -> ! {
    let _ = std::process::Command::new("systemctl")
        .args([
            "disable",
            "--now",
            "zilog-fs-worker.service",
            "zilog-fs-master.service",
        ])
        .status();
    std::process::exit(0);
}

fn resolve_advertise_url(listen: &str, advertise: Option<&str>, master_url: &str) -> String {
    if let Some(a) = advertise {
        return a.to_string();
    }
    let port = listen.rsplit_once(':').map(|(_, p)| p).unwrap_or("7001");
    let master_host_port = master_url
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .split('/')
        .next()
        .unwrap_or("");
    if !master_host_port.is_empty()
        && let Ok(stream) = TcpStream::connect(master_host_port)
        && let Ok(local_addr) = stream.local_addr()
    {
        return format!("http://{}:{}", local_addr.ip(), port);
    }
    format!("http://{listen}")
}

fn parse_query(query: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            map.insert(k.to_string(), v.to_string());
        }
    }
    map
}

fn encode_ids(ids: &[u64]) -> String {
    if ids.is_empty() {
        return String::new();
    }
    let mut parts = Vec::new();
    let mut run_start = ids[0];
    let mut run_end = ids[0];
    for &id in &ids[1..] {
        if id == run_end.saturating_add(1) {
            run_end = id;
        } else {
            if run_start == run_end {
                parts.push(run_start.to_string());
            } else {
                parts.push(format!("{run_start}-{run_end}"));
            }
            run_start = id;
            run_end = id;
        }
    }
    if run_start == run_end {
        parts.push(run_start.to_string());
    } else {
        parts.push(format!("{run_start}-{run_end}"));
    }
    parts.join(",")
}

fn parse_ids(s: &str) -> std::result::Result<Vec<u64>, String> {
    if s.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for part in s.split(',') {
        if let Some((a, b)) = part.split_once('-') {
            let start = a.parse::<u64>().map_err(|e| format!("bad block id: {e}"))?;
            let end = b.parse::<u64>().map_err(|e| format!("bad block id: {e}"))?;
            if end < start {
                return Err(format!("bad block id range: {part}"));
            }
            out.extend(start..=end);
        } else {
            let id = part.parse::<u64>().map_err(|e| format!("bad block id: {e}"))?;
            out.push(id);
        }
    }
    Ok(out)
}

fn handle_health(data_dir: &Path) -> Response<std::io::Cursor<Vec<u8>>> {
    let blk_meta = fs::metadata(data_dir.join(BLOCK_FILE)).ok();
    let blk_bytes = blk_meta.as_ref().map(|m| m.len()).unwrap_or(0);
    let blk_allocated_bytes = blk_meta.as_ref().map(file_allocated_bytes);
    let meta_bytes = fs::metadata(data_dir.join(META_FILE))
        .map(|m| m.len())
        .unwrap_or(0);
    let (fs_total, fs_avail) = crate::fs::stat_fs_bytes(data_dir);
    let host = fs::read_to_string("/etc/hostname")
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| "worker".to_string());
    let stats = WorkerStats {
        ok: true,
        blk_bytes,
        blk_allocated_bytes,
        meta_bytes,
        fs_total,
        fs_avail,
        data_dir: format!("{host}:{}", data_dir.display()),
    };
    let json = serde_json::to_vec(&stats).unwrap_or_default();
    Response::from_data(json)
        .with_status_code(StatusCode(200))
        .with_header(Header::from_bytes("Content-Type", "application/json").unwrap())
}

fn handle_get_meta(data_dir: &Path) -> Response<std::io::Cursor<Vec<u8>>> {
    let path = data_dir.join(META_FILE);
    match fs::read(&path) {
        Ok(bytes) => Response::from_data(bytes).with_status_code(StatusCode(200)),
        Err(_) => Response::from_data(b"Not Found".to_vec()).with_status_code(StatusCode(404)),
    }
}

fn handle_put_meta(data_dir: &Path, reader: &mut dyn Read) -> Response<std::io::Cursor<Vec<u8>>> {
    let mut bytes = Vec::new();
    if let Err(e) = reader.read_to_end(&mut bytes) {
        return Response::from_data(format!("Read error: {e}").into_bytes())
            .with_status_code(StatusCode(400));
    }
    let tmp = data_dir.join("zilog.meta.tmp");
    let dst = data_dir.join(META_FILE);
    if let Err(e) = fs::write(&tmp, &bytes).and_then(|_| fs::rename(&tmp, &dst)) {
        return Response::from_data(format!("Write error: {e}").into_bytes())
            .with_status_code(StatusCode(500));
    }
    Response::from_data(b"OK".to_vec()).with_status_code(StatusCode(200))
}

fn handle_write_blocks(
    data_dir: &Path,
    query: &str,
    reader: &mut dyn Read,
) -> Response<std::io::Cursor<Vec<u8>>> {
    let q = parse_query(query);
    let block_size: usize = q
        .get("block_size")
        .and_then(|s| s.parse().ok())
        .unwrap_or(4096);
    let ids = match parse_ids(q.get("ids").map(String::as_str).unwrap_or("")) {
        Ok(v) => v,
        Err(e) => return Response::from_data(e.into_bytes()).with_status_code(StatusCode(400)),
    };

    let _ = fs::create_dir_all(data_dir);
    let blk_path = data_dir.join(BLOCK_FILE);
    let min_block_id = ids.iter().copied().min().unwrap_or(0);
    let existing_len = fs::metadata(&blk_path).map(|m| m.len()).unwrap_or(0);
    if existing_len == 0 && min_block_id > 0 {
        return Response::from_data(
            b"Wiped disk detected: zilog.blk is missing/empty for non-zero block offset".to_vec(),
        )
        .with_status_code(StatusCode(409));
    }
    let mut file = match OpenOptions::new().create(true).read(true).write(true).open(&blk_path) {
        Ok(f) => f,
        Err(e) => {
            return Response::from_data(format!("Open error: {e}").into_bytes())
                .with_status_code(StatusCode(500));
        }
    };

    // Stream incoming request body directly into `zilog.blk` in bounded chunks (<= 4 MiB)
    // so large file writes/rebalances never buffer the entire payload in worker RAM.
    const STREAM_BUF_MAX: usize = 4 * 1024 * 1024;
    let bs = block_size.max(1);
    let max_run_blocks = (STREAM_BUF_MAX / bs).max(1);
    let mut stream_buf = vec![0u8; max_run_blocks * bs];
    let mut total_bytes_written = 0u64;
    let mut eof = false;
    let mut i = 0usize;

    while i < ids.len() {
        let start_blk = ids[i];
        let mut run_len = 1usize;
        while run_len < max_run_blocks
            && i + run_len < ids.len()
            && ids[i + run_len] == start_blk + run_len as u64
        {
            run_len += 1;
        }

        let target_bytes = run_len * bs;
        let mut filled = 0usize;
        if !eof {
            while filled < target_bytes {
                match reader.read(&mut stream_buf[filled..target_bytes]) {
                    Ok(0) => {
                        eof = true;
                        break;
                    }
                    Ok(n) => filled += n,
                    Err(e) => {
                        return Response::from_data(format!("Read error: {e}").into_bytes())
                            .with_status_code(StatusCode(400));
                    }
                }
            }
        }
        if filled < target_bytes {
            stream_buf[filled..target_bytes].fill(0);
        }

        let offset = start_blk * bs as u64;
        if let Err(e) = file
            .seek(SeekFrom::Start(offset))
            .and_then(|_| file.write_all(&stream_buf[..target_bytes]))
        {
            return Response::from_data(format!("Write error: {e}").into_bytes())
                .with_status_code(StatusCode(500));
        }
        total_bytes_written += filled as u64;
        i += run_len;
    }

    if total_bytes_written >= 16 * 1024 * 1024 {
        let _ = file.sync_data();
    } else {
        let _ = file.flush();
    }
    Response::from_data(b"OK".to_vec()).with_status_code(StatusCode(200))
}

fn handle_read_blocks(data_dir: &Path, query: &str) -> Response<std::io::Cursor<Vec<u8>>> {
    let q = parse_query(query);
    let block_size: usize = q
        .get("block_size")
        .and_then(|s| s.parse().ok())
        .unwrap_or(4096);
    let total_size: u64 = q.get("size").and_then(|s| s.parse().ok()).unwrap_or(0);
    let ids = match parse_ids(q.get("ids").map(String::as_str).unwrap_or("")) {
        Ok(v) => v,
        Err(e) => return Response::from_data(e.into_bytes()).with_status_code(StatusCode(400)),
    };

    let _ = fs::create_dir_all(data_dir);
    let blk_path = data_dir.join(BLOCK_FILE);
    let mut file = match OpenOptions::new().read(true).open(&blk_path) {
        Ok(f) => f,
        Err(e) => {
            return Response::from_data(format!("Open error: {e}").into_bytes())
                .with_status_code(StatusCode(500));
        }
    };

    let total_bytes = ids.len().saturating_mul(block_size);
    let mut out = vec![0u8; total_bytes];
    let mut i = 0usize;
    while i < ids.len() {
        let start_blk = ids[i];
        let mut run_len = 1usize;
        while i + run_len < ids.len() && ids[i + run_len] == start_blk + run_len as u64 {
            run_len += 1;
        }
        let offset = start_blk * block_size as u64;
        let byte_start = i * block_size;
        let byte_end = byte_start + run_len * block_size;
        if let Err(e) = file
            .seek(SeekFrom::Start(offset))
            .and_then(|_| file.read_exact(&mut out[byte_start..byte_end]))
        {
            return Response::from_data(format!("Read error: {e}").into_bytes())
                .with_status_code(StatusCode(500));
        }
        i += run_len;
    }
    out.truncate(total_size as usize);
    Response::from_data(out).with_status_code(StatusCode(200))
}

fn handle_truncate(data_dir: &Path, query: &str) -> Response<std::io::Cursor<Vec<u8>>> {
    let q = parse_query(query);
    let len: u64 = q.get("len").and_then(|s| s.parse().ok()).unwrap_or(0);
    let _ = fs::create_dir_all(data_dir);
    let blk_path = data_dir.join(BLOCK_FILE);
    if let Ok(f) = OpenOptions::new().write(true).open(&blk_path)
        && let Ok(meta) = f.metadata()
        && meta.len() > len
    {
        let _ = f.set_len(len);
    }
    Response::from_data(b"OK".to_vec()).with_status_code(StatusCode(200))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelocateRequest {
    pub block_size: usize,
    pub moves: Vec<(u64, u64)>,
    pub final_len: u64,
}

/// Coalesces consecutive `(src_blk, dst_blk)` compaction moves where `src` decreases by 1
/// and `dst` increases by 1 into large sequential read/write syscalls (up to 4 MiB per batch).
pub(crate) fn apply_relocate_moves(
    file: &mut std::fs::File,
    block_size: usize,
    moves: &[(u64, u64)],
) -> std::io::Result<()> {
    if moves.is_empty() {
        return Ok(());
    }
    const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;
    let bs = block_size.max(1);
    let max_run = (MAX_BATCH_BYTES / bs).max(1);
    let mut src_buf = vec![0u8; max_run * bs];
    let mut dst_buf = vec![0u8; max_run * bs];

    let mut i = 0usize;
    while i < moves.len() {
        let (src0, dst0) = moves[i];
        let mut run = 1usize;
        while run < max_run && i + run < moves.len() {
            let (ns, nd) = moves[i + run];
            if ns + 1 == moves[i + run - 1].0 && nd == moves[i + run - 1].1 + 1 {
                run += 1;
            } else {
                break;
            }
        }
        if run == 1 {
            file.seek(SeekFrom::Start(src0 * bs as u64))?;
            file.read_exact(&mut src_buf[..bs])?;
            file.seek(SeekFrom::Start(dst0 * bs as u64))?;
            file.write_all(&src_buf[..bs])?;
        } else {
            let src_lo = src0 - (run as u64 - 1);
            let nbytes = run * bs;
            file.seek(SeekFrom::Start(src_lo * bs as u64))?;
            file.read_exact(&mut src_buf[..nbytes])?;
            // Reverse block order so moves[i] (src0) lands at dst0, moves[i+1] at dst0+1, ...
            for k in 0..run {
                let s_off = (run - 1 - k) * bs;
                let d_off = k * bs;
                dst_buf[d_off..d_off + bs].copy_from_slice(&src_buf[s_off..s_off + bs]);
            }
            file.seek(SeekFrom::Start(dst0 * bs as u64))?;
            file.write_all(&dst_buf[..nbytes])?;
        }
        i += run;
    }
    Ok(())
}

fn handle_relocate(data_dir: &Path, reader: &mut dyn Read) -> Response<std::io::Cursor<Vec<u8>>> {
    let req: RelocateRequest = match serde_json::from_reader(reader) {
        Ok(r) => r,
        Err(e) => {
            return Response::from_data(format!("Invalid JSON: {e}").into_bytes())
                .with_status_code(StatusCode(400));
        }
    };
    let _ = fs::create_dir_all(data_dir);
    let blk_path = data_dir.join(BLOCK_FILE);
    if !blk_path.exists() {
        return Response::from_data(b"OK".to_vec()).with_status_code(StatusCode(200));
    }
    let mut file = match OpenOptions::new().read(true).write(true).open(&blk_path) {
        Ok(f) => f,
        Err(e) => {
            return Response::from_data(format!("Open error: {e}").into_bytes())
                .with_status_code(StatusCode(500));
        }
    };

    if !req.moves.is_empty() {
        if let Err(e) = apply_relocate_moves(&mut file, req.block_size, &req.moves) {
            return Response::from_data(format!("Relocate error: {e}").into_bytes())
                .with_status_code(StatusCode(500));
        }
        let _ = file.sync_data();
    }

    if let Ok(meta) = file.metadata()
        && meta.len() > req.final_len
        && let Err(e) = file.set_len(req.final_len)
    {
        return Response::from_data(format!("Truncate error: {e}").into_bytes())
            .with_status_code(StatusCode(500));
    }

    Response::from_data(b"OK".to_vec()).with_status_code(StatusCode(200))
}

// --- Master -> Worker HTTP Client Helpers ---

fn client_token_store() -> &'static std::sync::RwLock<String> {
    static TOK: std::sync::OnceLock<std::sync::RwLock<String>> = std::sync::OnceLock::new();
    TOK.get_or_init(|| std::sync::RwLock::new(String::new()))
}

pub fn set_client_token(token: &str) {
    let mut g = client_token_store().write().unwrap_or_else(|e| e.into_inner());
    if g.as_str() != token {
        g.clear();
        g.push_str(token);
    }
}

fn attach_token(req: ureq::Request) -> ureq::Request {
    let g = client_token_store().read().unwrap_or_else(|e| e.into_inner());
    if g.is_empty() {
        req
    } else {
        req.set("X-Zilog-Token", g.as_str())
    }
}

pub fn remote_health(endpoint: &str) -> std::result::Result<WorkerStats, String> {
    let url = format!("{endpoint}/health");
    let resp = ureq::get(&url)
        .timeout(std::time::Duration::from_secs(2))
        .call()
        .map_err(|e| format!("{url}: {e}"))?;
    serde_json::from_reader(resp.into_reader()).map_err(|e| format!("{url} json: {e}"))
}

pub fn remote_get_meta(endpoint: &str) -> Result<Option<Vec<u8>>> {
    let url = format!("{endpoint}/meta");
    match attach_token(ureq::get(&url))
        .timeout(std::time::Duration::from_secs(5))
        .call()
    {
        Ok(resp) => {
            let mut bytes = Vec::new();
            resp.into_reader().read_to_end(&mut bytes)?;
            Ok(Some(bytes))
        }
        Err(ureq::Error::Status(404, _)) => Ok(None),
        Err(e) => Err(ZilogError::RemoteError(format!("{url}: {e}"))),
    }
}

pub fn remote_put_meta(endpoint: &str, payload: &[u8]) -> Result<()> {
    let url = format!("{endpoint}/meta");
    attach_token(ureq::put(&url))
        .timeout(std::time::Duration::from_secs(10))
        .send_bytes(payload)
        .map_err(|e| ZilogError::RemoteError(format!("{url}: {e}")))?;
    Ok(())
}

pub fn remote_write_blocks(
    endpoint: &str,
    block_ids: &[u64],
    data: &[u8],
    block_size: usize,
) -> Result<()> {
    let url = format!(
        "{endpoint}/blocks/write?ids={}&block_size={block_size}",
        encode_ids(block_ids)
    );
    attach_token(http_agent().post(&url))
        .send_bytes(data)
        .map_err(|e| ZilogError::RemoteError(format!("{url}: {e}")))?;
    Ok(())
}

pub fn remote_read_blocks(
    endpoint: &str,
    block_ids: &[u64],
    total_size: u64,
    block_size: usize,
) -> Result<Vec<u8>> {
    let url = format!(
        "{endpoint}/blocks/read?ids={}&size={total_size}&block_size={block_size}",
        encode_ids(block_ids)
    );
    let resp = attach_token(http_agent().get(&url))
        .call()
        .map_err(|e| ZilogError::RemoteError(format!("{url}: {e}")))?;
    let mut bytes = Vec::with_capacity(total_size as usize);
    resp.into_reader().read_to_end(&mut bytes)?;
    Ok(bytes)
}

pub fn remote_truncate(endpoint: &str, len: u64) -> Result<()> {
    let url = format!("{endpoint}/blocks/truncate?len={len}");
    attach_token(http_agent().post(&url))
        .call()
        .map_err(|e| ZilogError::RemoteError(format!("{url}: {e}")))?;
    Ok(())
}

pub fn remote_relocate_blocks(
    endpoint: &str,
    block_size: usize,
    moves: &[(u64, u64)],
    final_len: u64,
) -> Result<()> {
    const BATCH_MOVES: usize = 16_384;
    let url = format!("{endpoint}/blocks/relocate");
    if moves.is_empty() {
        let body = serde_json::to_string(&RelocateRequest {
            block_size,
            moves: Vec::new(),
            final_len,
        })
        .map_err(|e| ZilogError::RemoteError(format!("serialize relocate: {e}")))?;
        attach_token(http_agent().post(&url))
            .timeout(std::time::Duration::from_secs(120))
            .send_string(&body)
            .map_err(|e| match e {
                ureq::Error::Status(code, resp) => {
                    let msg = resp.into_string().unwrap_or_default();
                    ZilogError::RemoteError(format!("{url}: HTTP {code}: {msg}"))
                }
                other => ZilogError::RemoteError(format!("{url}: {other}")),
            })?;
        return Ok(());
    }

    let chunks: Vec<&[(u64, u64)]> = moves.chunks(BATCH_MOVES).collect();
    let last_idx = chunks.len() - 1;
    for (i, chunk) in chunks.into_iter().enumerate() {
        let len_for_batch = if i == last_idx { final_len } else { u64::MAX };
        let body = serde_json::to_string(&RelocateRequest {
            block_size,
            moves: chunk.to_vec(),
            final_len: len_for_batch,
        })
        .map_err(|e| ZilogError::RemoteError(format!("serialize relocate: {e}")))?;
        attach_token(http_agent().post(&url))
            .timeout(std::time::Duration::from_secs(120))
            .send_string(&body)
            .map_err(|e| match e {
                ureq::Error::Status(code, resp) => {
                    let msg = resp.into_string().unwrap_or_default();
                    ZilogError::RemoteError(format!("{url}: HTTP {code}: {msg}"))
                }
                other => ZilogError::RemoteError(format!("{url}: {other}")),
            })?;
    }
    Ok(())
}

#[cfg(test)]
mod mount_guard_tests {
    use super::*;

    #[test]
    fn test_protected_mount_path_detection() {
        assert!(is_protected_mount_path(Path::new("/data/02/zilog_fs")));
        assert!(is_protected_mount_path(Path::new("/mnt/disk1")));
        assert!(is_protected_mount_path(Path::new("/media/usb")));
        assert!(!is_protected_mount_path(Path::new("/tmp/zilog-test-dir")));
    }

    #[test]
    fn test_check_disk_mount_blocks_root_and_device_change() {
        let root_dev = device_id_of(Path::new("/"));
        // When require_mount is true on "/", it must reject access.
        let res = check_disk_mount(Path::new("/"), None, true);
        assert!(res.is_err());

        // When backing device changes from expected_dev, it must reject access.
        if let Some(rd) = root_dev {
            let changed = check_disk_mount(Path::new("/"), Some(rd.wrapping_add(1)), false);
            assert!(changed.is_err());
            let same = check_disk_mount(Path::new("/"), Some(rd), false);
            assert!(same.is_ok());
        }
    }

    #[test]
    fn test_find_fstab_mount_entry() {
        let fstab = r#"
# comment
UUID=aaaa-bbbb / ext4 defaults 0 1
UUID=01a18008-0f26-4a35-9caf-96db362128d2 /data/01 ext4 defaults,noatime,nofail 0 2
UUID=74aee455-aac2-4852-8cff-e355d4ac9ebe /data/02 ext4 defaults,noatime,nofail 0 2
"#;
        let hit = find_fstab_mount_entry(fstab, Path::new("/data/02/zilog_fs"));
        assert_eq!(
            hit,
            Some((
                PathBuf::from("/data/02"),
                Some("74aee455-aac2-4852-8cff-e355d4ac9ebe".to_string())
            ))
        );
        assert_eq!(find_fstab_mount_entry(fstab, Path::new("/tmp/foo")), None);
    }
}
