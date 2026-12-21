use crate::error::{Result, ZilogError};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use tiny_http::{Header, Method, Response, Server, StatusCode};

fn http_agent() -> &'static ureq::Agent {
    static AGENT: OnceLock<ureq::Agent> = OnceLock::new();
    AGENT.get_or_init(|| {
        ureq::AgentBuilder::new()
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
    pub disks: Vec<WorkerDiskConfig>,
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
    pub meta_bytes: u64,
    pub fs_total: Option<u64>,
    pub fs_avail: Option<u64>,
    #[serde(default)]
    pub data_dir: String,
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

    let mut disk_map: HashMap<String, (PathBuf, Arc<Mutex<()>>)> = HashMap::new();
    for d in &cfg.disks {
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
        disk_map.insert(d.id.clone(), (d.path.clone(), Arc::new(Mutex::new(()))));
    }

    let default_disk = disk_map
        .get(&cfg.disks[0].id)
        .cloned()
        .unwrap_or_else(|| (cfg.disks[0].path.clone(), Arc::new(Mutex::new(()))));
    let worker_disk_paths: Arc<Vec<PathBuf>> =
        Arc::new(cfg.disks.iter().map(|d| d.path.clone()).collect());
    let disk_map = Arc::new(disk_map);
    let server = Server::http(&cfg.listen).map_err(|e| {
        ZilogError::RemoteError(format!("Failed to bind worker on {}: {e}", cfg.listen))
    })?;
    println!(
        "zilog-FS worker listening on http://{} ({} disk(s))",
        cfg.listen,
        cfg.disks.len()
    );
    for d in &cfg.disks {
        println!("  - disk '{}' -> {}", d.id, d.path.display());
    }

    // Auto-join master in a background thread with retry until accepted.
    if let Some(master_url) = cfg.master.clone() {
        let adv = resolve_advertise_url(&cfg.listen, cfg.advertise.as_deref(), &master_url);
        let disks = cfg.disks.clone();
        let token = cfg.token.clone();
        let clean_on_join = cfg.clean_on_join;
        let evict_cfg_path = config_path.clone();
        let evict_disk_paths = Arc::clone(&worker_disk_paths);
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(200));
            let master = master_url.trim_end_matches('/');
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
    for mut req in server.incoming_requests() {
        let disk_map = Arc::clone(&disk_map);
        let default_disk = default_disk.clone();
        let worker_token = Arc::clone(&worker_token);
        let worker_cfg_path = Arc::clone(&worker_cfg_path);
        let worker_disk_paths = Arc::clone(&worker_disk_paths);
        std::thread::spawn(move || {
            let url = req.url().to_string();
            let (raw_path, query) = url.split_once('?').unwrap_or((&url, ""));
            let method = req.method().clone();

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
            let (target, subpath): (Option<(PathBuf, Arc<Mutex<()>>)>, &str) =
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
                Some((data_dir, lock)) => match (method, subpath) {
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
                },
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
        disks: vec![WorkerDiskConfig {
            id: "default".to_string(),
            path: data_dir.to_path_buf(),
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
    let blk_bytes = fs::metadata(data_dir.join(BLOCK_FILE))
        .map(|m| m.len())
        .unwrap_or(0);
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

    let mut data = Vec::new();
    if let Err(e) = reader.read_to_end(&mut data) {
        return Response::from_data(format!("Read error: {e}").into_bytes())
            .with_status_code(StatusCode(400));
    }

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

    if let Err(e) = crate::fs::io::write_contiguous_blocks(&mut file, &ids, &data, block_size) {
        return Response::from_data(format!("Write error: {e}").into_bytes())
            .with_status_code(StatusCode(500));
    }
    if data.len() >= 16 * 1024 * 1024 {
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

    let mut out = Vec::with_capacity(total_size as usize);
    let mut buf = vec![0u8; block_size];
    for &block_id in &ids {
        let offset = block_id * block_size as u64;
        if let Err(e) = file.seek(SeekFrom::Start(offset)).and_then(|_| file.read_exact(&mut buf)) {
            return Response::from_data(format!("Read error: {e}").into_bytes())
                .with_status_code(StatusCode(500));
        }
        out.extend_from_slice(&buf);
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
        let bs = req.block_size.max(1);
        let mut buf = vec![0u8; bs];
        for (src_blk, dst_blk) in &req.moves {
            if let Err(e) = file
                .seek(SeekFrom::Start(*src_blk * bs as u64))
                .and_then(|_| file.read_exact(&mut buf))
                .and_then(|_| file.seek(SeekFrom::Start(*dst_blk * bs as u64)))
                .and_then(|_| file.write_all(&buf))
            {
                return Response::from_data(format!("Relocate error: {e}").into_bytes())
                    .with_status_code(StatusCode(500));
            }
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
    match ureq::get(&url)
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
    ureq::put(&url)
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
    http_agent()
        .post(&url)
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
    let resp = http_agent()
        .get(&url)
        .timeout(std::time::Duration::from_secs(60))
        .call()
        .map_err(|e| ZilogError::RemoteError(format!("{url}: {e}")))?;
    let mut bytes = Vec::with_capacity(total_size as usize);
    resp.into_reader().read_to_end(&mut bytes)?;
    Ok(bytes)
}

pub fn remote_truncate(endpoint: &str, len: u64) -> Result<()> {
    let url = format!("{endpoint}/blocks/truncate?len={len}");
    ureq::post(&url)
        .timeout(std::time::Duration::from_secs(10))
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
        http_agent()
            .post(&url)
            .timeout(std::time::Duration::from_secs(120))
            .send_string(&body)
            .map_err(|e| ZilogError::RemoteError(format!("{url}: {e}")))?;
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
        http_agent()
            .post(&url)
            .timeout(std::time::Duration::from_secs(120))
            .send_string(&body)
            .map_err(|e| ZilogError::RemoteError(format!("{url}: {e}")))?;
    }
    Ok(())
}
