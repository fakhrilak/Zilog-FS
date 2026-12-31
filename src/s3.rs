use crate::error::{Result, ZilogError};
use crate::fs::io::SharedStreamWriter;
use crate::fs::{
    format_count_output, format_disk_usage_table, format_du_output, format_ls_output_opts,
    format_stat_output, ZilogFs,
};
use crate::worker::JoinRequest;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use sha2::{Digest, Sha256};
use tiny_http::{Header, Method, Response, Server, StatusCode};

static MPU_COUNTER: AtomicU64 = AtomicU64::new(1);
static HOLDING_VIP: AtomicBool = AtomicBool::new(false);

const S3_STREAM_CHUNK_BYTES: usize = 1024 * 1024; // 1 MiB streaming window
const S3_DIRECT_READ_THRESHOLD: u64 = 2 * 1024 * 1024; // 2 MiB direct buffer threshold

struct ZilogS3RangeReader {
    cfg_path: Arc<PathBuf>,
    vpath: String,
    pos: u64,
    end: u64, // exclusive
    buf: Vec<u8>,
    buf_pos: usize,
}

impl Read for ZilogS3RangeReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.buf_pos >= self.buf.len() {
            if self.pos >= self.end {
                return Ok(0);
            }
            let want = (self.end - self.pos).min(S3_STREAM_CHUNK_BYTES as u64) as usize;
            let offset = self.pos;
            let vpath = &self.vpath;
            let chunk = ZilogFs::with_cached_readonly(self.cfg_path.as_path(), |zfs| {
                zfs.read_range(vpath, offset, want)
            })
            .map_err(|e| std::io::Error::other(e.to_string()))?;
            if chunk.is_empty() {
                return Ok(0);
            }
            self.pos += chunk.len() as u64;
            self.buf = chunk;
            self.buf_pos = 0;
        }
        let avail = &self.buf[self.buf_pos..];
        let n = avail.len().min(out.len());
        out[..n].copy_from_slice(&avail[..n]);
        self.buf_pos += n;
        Ok(n)
    }
}

pub(crate) fn is_holding_vip() -> bool {
    HOLDING_VIP.load(Ordering::Relaxed)
}

struct MultipartState {
    uploads: Mutex<BTreeMap<String, PathBuf>>,
}

impl MultipartState {
    fn new() -> Self {
        Self {
            uploads: Mutex::new(BTreeMap::new()),
        }
    }
}

fn s3_mpu_root(cfg_path: &Path) -> PathBuf {
    crate::config::ZilogConfig::load(cfg_path)
        .ok()
        .and_then(|c| c.tmp_dir)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join("zilog_s3_mpu")
}

/// Removes stale `mpu-<pid>-*` directories left behind by crashed/restarted master processes.
fn cleanup_stale_mpu_dirs(cfg_path: &Path) {
    let root = s3_mpu_root(cfg_path);
    let my_pid = std::process::id();
    let Ok(entries) = fs::read_dir(&root) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Some(rest) = name_str.strip_prefix("mpu-") else {
            continue;
        };
        let Some(pid_str) = rest.split('-').next() else {
            continue;
        };
        let Ok(pid) = pid_str.parse::<u32>() else {
            continue;
        };
        if pid == my_pid {
            continue;
        }
        #[cfg(unix)]
        let alive = unsafe { libc::kill(pid as libc::pid_t, 0) == 0 };
        #[cfg(not(unix))]
        let alive = false;
        if !alive && entry.path().is_dir() {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
}

/// Runs an S3/S3A-compatible HTTP gateway backed by `ZilogFs`, with optional periodic background scrub/sync.
pub fn serve_s3(listen: &str, config_path: &Path, scrub_interval_secs: u64) -> Result<()> {
    serve_master(listen, None, config_path, scrub_interval_secs)
}

/// Runs the Master node: S3/S3A gateway + optional cluster control API (`/cluster/join`) + background scrub.
/// Opens `ZilogFs` per request so CLI commands never deadlock on `toml.lock`.
pub fn serve_master(
    s3_listen: &str,
    control_listen: Option<&str>,
    config_path: &Path,
    scrub_interval_secs: u64,
) -> Result<()> {
    let _ = ZilogFs::with_cached_readonly(config_path, |_| Ok(()))?;
    cleanup_stale_mpu_dirs(config_path);
    let cfg_path = Arc::new(config_path.to_path_buf());
    let mpu = Arc::new(MultipartState::new());

    if scrub_interval_secs > 0 {
        let bg_cfg = Arc::clone(&cfg_path);
        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(scrub_interval_secs));
            if crate::jobs::has_running_job_of_kind(bg_cfg.as_path(), "rebalance")
                || crate::jobs::has_running_job_of_kind(bg_cfg.as_path(), "sync")
                || rebalance_state().lock().map(|s| s.running).unwrap_or(false)
                || sync_state().lock().map(|s| s.running).unwrap_or(false)
            {
                continue;
            }
            let needs_sync = match ZilogFs::with_cached_readonly(bg_cfg.as_path(), |zfs| {
                // When VIP HA is configured, only the active VIP holder runs background scrub
                // so a standby master never races with or truncates blocks written by primary.
                Ok(if zfs.config().vip.is_some() && !HOLDING_VIP.load(Ordering::Relaxed) {
                    false
                } else {
                    zfs.has_repairable_under_replicated()
                })
            }) {
                Ok(v) => v,
                Err(_) => false,
            };
            if needs_sync {
                if let Ok(mut zfs) = ZilogFs::open(bg_cfg.as_path()) {
                    let _ = zfs.pull_from_peers();
                }
                let _ = ZilogFs::sync_cooperative(bg_cfg.as_path(), true);
                crate::fs::trim_heap();
            }
        });
    }

    if let Some(ctrl_addr) = control_listen {
        let ctrl_cfg = Arc::clone(&cfg_path);
        let ctrl_addr = ctrl_addr.to_string();
        thread::spawn(move || {
            if let Err(e) = run_control_server(&ctrl_addr, ctrl_cfg) {
                eprintln!("Control server error: {e}");
            }
        });
    }

    crate::link::spawn_link_thread(Arc::clone(&cfg_path));

    if let Ok(Some((vip, iface, priority, peers))) =
        ZilogFs::with_cached_readonly(config_path, |zfs| {
            Ok(match (zfs.config().vip.clone(), zfs.config().vip_interface.clone()) {
                (Some(v), Some(i)) => Some((v, i, zfs.config().vip_priority, zfs.config().peers.clone())),
                _ => None,
            })
        })
    {
        thread::spawn(move || run_vip_ha_loop(&vip, &iface, priority, &peers));
    }

    let (auth_enabled, tls_cert, tls_key) = ZilogFs::with_cached_readonly(config_path, |z| {
        Ok((
            z.config().s3_access_key.as_deref().is_some_and(|s| !s.is_empty())
                && z.config().s3_secret_key.as_deref().is_some_and(|s| !s.is_empty()),
            z.config().tls_cert.clone(),
            z.config().tls_key.clone(),
        ))
    })
    .unwrap_or((false, None, None));
    let (server, live_tls, scheme) = crate::tls::bind_with_optional_tls(
        s3_listen,
        tls_cert.as_deref(),
        tls_key.as_deref(),
        "S3 gateway",
    )?;
    if let (Some(live), Some(cp), Some(kp)) = (live_tls, tls_cert, tls_key) {
        thread::spawn(move || {
            let mut last_fp = fs::read(&cp)
                .ok()
                .map(|b| crate::tls::cert_fingerprint_sha256(&b));
            loop {
                thread::sleep(Duration::from_secs(5));
                let cur_fp = fs::read(&cp)
                    .ok()
                    .map(|b| crate::tls::cert_fingerprint_sha256(&b));
                if cur_fp.is_some() && cur_fp != last_fp {
                    match live.reload_from_files(&cp, &kp) {
                        Ok(fp) => {
                            last_fp = Some(fp.clone());
                            println!(
                                "Reloaded S3 TLS cert from {} (fp={})",
                                cp.display(),
                                &fp[..16.min(fp.len())]
                            );
                        }
                        Err(e) => eprintln!("Failed to reload S3 TLS cert: {e}"),
                    }
                }
            }
        });
    }
    println!(
        "zilog-FS S3/S3A gateway listening on {scheme}://{} (config={}, scrub_interval={}s, auth={})",
        s3_listen,
        config_path.display(),
        scrub_interval_secs,
        if auth_enabled { "sigv4" } else { "disabled" }
    );

    for mut req in server.incoming_requests() {
        let cfg_path = Arc::clone(&cfg_path);
        let mpu = Arc::clone(&mpu);
        thread::spawn(move || {
            let url = req.url().to_string();
            let (raw_path, query) = url.split_once('?').unwrap_or((&url, ""));
            let decoded_path = percent_decode(raw_path);
            let path = decoded_path.trim_start_matches('/');
            let method = req.method().clone();

            let auth_cfg = ZilogFs::with_cached_readonly(cfg_path.as_path(), |z| {
                Ok((
                    z.config().s3_access_key.clone(),
                    z.config().s3_secret_key.clone(),
                    z.config().cluster_token.clone(),
                ))
            })
            .ok();
            let has_global_auth = auth_cfg.as_ref().is_some_and(|(ak, sk, _)| {
                ak.as_deref().is_some_and(|s| !s.is_empty())
                    && sk.as_deref().is_some_and(|s| !s.is_empty())
            });
            let has_user_auth = crate::policy::PolicyStore::has_any_s3_users_cached(cfg_path.as_path());
            let mut s3_user: Option<crate::policy::PolicyUser> = None;

            if has_global_auth || has_user_auth {
                let (global_ak, global_sk, tok) = auth_cfg.unwrap_or((None, None, String::new()));
                let mut authed = false;
                if let (Some(ak), Some(sk)) = (global_ak.as_deref(), global_sk.as_deref())
                    && !ak.is_empty()
                    && !sk.is_empty()
                    && verify_s3_auth(&method, raw_path, query, req.headers(), ak, sk, &tok).is_ok()
                {
                    authed = true;
                }
                if !authed && has_user_auth {
                    if let Some(req_ak) = extract_s3_access_key(req.headers(), query)
                        && let Some(pu) =
                            crate::policy::PolicyStore::find_s3_user_cached(cfg_path.as_path(), &req_ak)
                        && let (Some(uak), Some(usk)) =
                            (pu.s3_access_key.as_deref(), pu.s3_secret_key.as_deref())
                        && verify_s3_auth(&method, raw_path, query, req.headers(), uak, usk, &tok)
                            .is_ok()
                    {
                        s3_user = Some(pu);
                        authed = true;
                    }
                }
                if !authed {
                    let err = if let (Some(ak), Some(sk)) = (global_ak.as_deref(), global_sk.as_deref())
                        && !ak.is_empty()
                        && !sk.is_empty()
                    {
                        verify_s3_auth(&method, raw_path, query, req.headers(), ak, sk, &tok)
                            .unwrap_err()
                    } else {
                        ("AccessDenied", "Access Denied")
                    };
                    let _ = req.respond(s3_error_xml(err.0, err.1, 403));
                    return;
                }
            }
            let copy_src = req
                .headers()
                .iter()
                .find(|h| h.field.equiv("x-amz-copy-source"))
                .map(|h| percent_decode(h.value.as_str()));

            // Enforce Apache Ranger-style path policy for authenticated per-user S3 keys.
            if let Some(ref pu) = s3_user {
                let caller = crate::policy::Caller {
                    user: Some(pu.name.as_str()),
                    uid: pu.uid,
                    groups: &pu.groups,
                };
                let needed_perm = match method {
                    Method::Get | Method::Head => crate::policy::Perm::Read,
                    _ => crate::policy::Perm::Write,
                };
                let target_vpath = if path.is_empty() { "/" } else { path };
                let decision = crate::policy::PolicyStore::evaluate_cached(
                    cfg_path.as_path(),
                    &caller,
                    target_vpath,
                    needed_perm,
                );
                if decision == crate::policy::PolicyDecision::Deny {
                    let _ = req.respond(s3_error_xml("AccessDenied", "Access Denied by policy", 403));
                    return;
                }
                if let Some(ref src) = copy_src {
                    let src_clean = src.trim_start_matches('/');
                    let src_decision = crate::policy::PolicyStore::evaluate_cached(
                        cfg_path.as_path(),
                        &caller,
                        src_clean,
                        crate::policy::Perm::Read,
                    );
                    if src_decision == crate::policy::PolicyDecision::Deny {
                        let _ = req.respond(s3_error_xml(
                            "AccessDenied",
                            "Access Denied on copy source by policy",
                            403,
                        ));
                        return;
                    }
                }
            }
            let range_hdr = req
                .headers()
                .iter()
                .find(|h| h.field.equiv("Range"))
                .map(|h| h.value.as_str().to_string());
            let content_len = req
                .headers()
                .iter()
                .find(|h| h.field.equiv("Content-Length"))
                .and_then(|h| h.value.as_str().trim().parse::<u64>().ok())
                .or_else(|| req.body_length().map(|n| n as u64));

            if path.is_empty() {
                let resp = match method {
                    Method::Get => handle_list_buckets(&cfg_path),
                    _ => Response::from_data(Vec::new()).with_status_code(StatusCode(405)),
                };
                let _ = req.respond(resp);
            } else if let Some((bucket, key)) = path.split_once('/') {
                if key.is_empty() {
                    let resp = handle_bucket_op(method, bucket, query, req.as_reader(), &cfg_path);
                    let _ = req.respond(resp);
                } else {
                    let vpath = format!("{bucket}/{key}");
                    if method == Method::Get {
                        let resp = handle_object_get(&vpath, range_hdr.as_deref(), &cfg_path);
                        let _ = req.respond(resp);
                    } else {
                        let resp = handle_object_op(
                            method,
                            bucket,
                            key,
                            &vpath,
                            query,
                            copy_src.as_deref(),
                            content_len,
                            req.as_reader(),
                            &cfg_path,
                            &mpu,
                        );
                        let _ = req.respond(resp);
                    }
                }
            } else {
                let resp = handle_bucket_op(method, path, query, req.as_reader(), &cfg_path);
                let _ = req.respond(resp);
            }
        });
    }

    Ok(())
}

#[cfg(target_os = "linux")]
fn send_gratuitous_arp(iface: &str, ip_str: &str) {
    let Ok(ip) = ip_str.parse::<std::net::Ipv4Addr>() else {
        return;
    };
    let Ok(mac_str) = std::fs::read_to_string(format!("/sys/class/net/{iface}/address")) else {
        return;
    };
    let mac_bytes: Vec<u8> = mac_str
        .trim()
        .split(':')
        .filter_map(|h| u8::from_str_radix(h, 16).ok())
        .collect();
    if mac_bytes.len() != 6 {
        return;
    }
    let Ok(c_iface) = std::ffi::CString::new(iface) else {
        return;
    };
    let ifindex = unsafe { libc::if_nametoindex(c_iface.as_ptr()) };
    if ifindex == 0 {
        return;
    }
    let mut pkt = [0u8; 42];
    pkt[0..6].fill(0xff); // dst broadcast
    pkt[6..12].copy_from_slice(&mac_bytes); // src mac
    pkt[12..14].copy_from_slice(&[0x08, 0x06]); // ARP
    pkt[14..16].copy_from_slice(&[0x00, 0x01]); // Ethernet
    pkt[16..18].copy_from_slice(&[0x08, 0x00]); // IPv4
    pkt[18] = 6;
    pkt[19] = 4;
    pkt[20..22].copy_from_slice(&[0x00, 0x02]); // ARP Reply (Gratuitous)
    pkt[22..28].copy_from_slice(&mac_bytes);
    pkt[28..32].copy_from_slice(&ip.octets());
    pkt[32..38].fill(0xff);
    pkt[38..42].copy_from_slice(&ip.octets());

    let fd = unsafe {
        libc::socket(
            libc::AF_PACKET,
            libc::SOCK_RAW,
            (libc::ETH_P_ARP as u16).to_be() as i32,
        )
    };
    if fd < 0 {
        return;
    }
    let mut addr: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
    addr.sll_family = libc::AF_PACKET as u16;
    addr.sll_protocol = (libc::ETH_P_ARP as u16).to_be();
    addr.sll_ifindex = ifindex as i32;
    addr.sll_halen = 6;
    addr.sll_addr[0..6].fill(0xff);

    for _ in 0..3 {
        unsafe {
            libc::sendto(
                fd,
                pkt.as_ptr() as *const libc::c_void,
                pkt.len(),
                0,
                &addr as *const libc::sockaddr_ll as *const libc::sockaddr,
                std::mem::size_of::<libc::sockaddr_ll>() as libc::socklen_t,
            );
        }
    }
    unsafe { libc::close(fd) };
}

#[cfg(not(target_os = "linux"))]
fn send_gratuitous_arp(_iface: &str, _ip_str: &str) {}

fn run_vip_ha_loop(vip: &str, iface: &str, priority: u32, peers: &[String]) {
    let ip_only = vip.split('/').next().unwrap_or(vip);
    let is_primary = priority >= 100 || peers.is_empty();
    let mut holding = false;
    let mut miss_count = 0u32;

    let set_vip = |enable: bool, holding_flag: &mut bool| {
        if enable && !*holding_flag {
            let status = std::process::Command::new("ip")
                .args(["addr", "replace", vip, "dev", iface])
                .status();
            if status.is_ok_and(|s| s.success()) {
                send_gratuitous_arp(iface, ip_only);
                *holding_flag = true;
                HOLDING_VIP.store(true, Ordering::Relaxed);
                println!("VIP {vip} claimed on {iface} (priority={priority})");
            }
        } else if !enable && *holding_flag {
            let _ = std::process::Command::new("ip")
                .args(["addr", "del", vip, "dev", iface])
                .status();
            *holding_flag = false;
            HOLDING_VIP.store(false, Ordering::Relaxed);
            println!("VIP {vip} released from {iface}");
        }
    };

    if is_primary {
        set_vip(true, &mut holding);
        loop {
            thread::sleep(Duration::from_secs(2));
        }
    }

    // Passive/standby master: clear any stale VIP address on startup to prevent split-brain.
    let _ = std::process::Command::new("ip")
        .args(["addr", "del", vip, "dev", iface])
        .status();
    HOLDING_VIP.store(false, Ordering::Relaxed);

    let agent = ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_millis(500))
        .timeout(Duration::from_millis(1000))
        .build();

    loop {
        let any_peer_up = peers.iter().any(|p| {
            let url = format!("{}/cluster/ping", p.trim_end_matches('/'));
            agent.get(&url).call().is_ok()
        });
        if any_peer_up {
            miss_count = 0;
            set_vip(false, &mut holding);
        } else {
            miss_count = miss_count.saturating_add(1);
            if miss_count >= 3 {
                set_vip(true, &mut holding);
            }
        }
        thread::sleep(Duration::from_secs(1));
    }
}

#[derive(serde::Deserialize)]
struct RebalanceRequest {
    #[serde(default)]
    no_compact: bool,
    #[serde(default)]
    max_mb_per_sec: Option<u64>,
}

#[derive(Clone, Default, serde::Serialize)]
struct RebalanceStatus {
    running: bool,
    done: bool,
    cancelled: bool,
    error: Option<String>,
    replicas_moved: usize,
    bytes_moved: u64,
    blocks_compacted: usize,
    last_line: String,
}

fn rebalance_state() -> &'static std::sync::Mutex<RebalanceStatus> {
    static STATE: std::sync::OnceLock<std::sync::Mutex<RebalanceStatus>> =
        std::sync::OnceLock::new();
    STATE.get_or_init(|| std::sync::Mutex::new(RebalanceStatus::default()))
}

#[derive(serde::Deserialize)]
struct DefragRequest {
    #[serde(default = "default_defrag_min_runs")]
    min_runs: usize,
    #[serde(default)]
    max_mb_per_sec: Option<u64>,
}

fn default_defrag_min_runs() -> usize {
    16
}

#[derive(Clone, Default, serde::Serialize)]
struct DefragStatus {
    running: bool,
    done: bool,
    cancelled: bool,
    error: Option<String>,
    replicas_defragged: usize,
    extents_before: usize,
    extents_after: usize,
    bytes_moved: u64,
    last_line: String,
}

fn defrag_state() -> &'static std::sync::Mutex<DefragStatus> {
    static STATE: std::sync::OnceLock<std::sync::Mutex<DefragStatus>> =
        std::sync::OnceLock::new();
    STATE.get_or_init(|| std::sync::Mutex::new(DefragStatus::default()))
}

#[derive(serde::Deserialize)]
struct SyncRequest {
    #[serde(default)]
    fast: bool,
}

#[derive(Clone, Default, serde::Serialize)]
struct SyncStatus {
    running: bool,
    done: bool,
    cancelled: bool,
    error: Option<String>,
    files_checked: usize,
    replicas_created: usize,
    bytes_synced: u64,
    under_replicated_remaining: usize,
    unrecoverable_files: Vec<String>,
    last_line: String,
}

fn sync_state() -> &'static std::sync::Mutex<SyncStatus> {
    static STATE: std::sync::OnceLock<std::sync::Mutex<SyncStatus>> =
        std::sync::OnceLock::new();
    STATE.get_or_init(|| std::sync::Mutex::new(SyncStatus::default()))
}

fn run_control_server(listen: &str, cfg_path: Arc<PathBuf>) -> Result<()> {
    let server = Server::http(listen).map_err(|e| {
        ZilogError::RemoteError(format!("Failed to bind control server on {listen}: {e}"))
    })?;
    println!("zilog-FS master control API listening on http://{listen}");

    for mut req in server.incoming_requests() {
        let cfg_path = Arc::clone(&cfg_path);
        std::thread::spawn(move || {
            let url = req.url().to_string();
            let (path, query) = url.split_once('?').unwrap_or((&url, ""));
            let method = req.method().clone();
            let req_token = req
                .headers()
                .iter()
                .find(|h| h.field.equiv("X-Zilog-Token"))
                .map(|h| h.value.as_str().to_string());
            let remote_ip = req
                .remote_addr()
                .map(|a| a.ip().to_string())
                .unwrap_or_default();

            let resp = match (method, path) {
            (Method::Get, "/cluster/ping") => {
                Response::from_data(b"pong\n".to_vec()).with_status_code(StatusCode(200))
            }
            (Method::Post, "/cluster/rebalance") => {
                let mut body = String::new();
                if let Err(e) = req.as_reader().read_to_string(&mut body) {
                    Response::from_data(format!("Read error: {e}").into_bytes())
                        .with_status_code(StatusCode(400))
                } else {
                    match crate::config::ZilogConfig::load(cfg_path.as_path()) {
                        Ok(cfg) => {
                            if !cfg.cluster_token.is_empty()
                                && req_token.as_deref() != Some(cfg.cluster_token.as_str())
                            {
                                Response::from_data(b"Unauthorized".to_vec())
                                    .with_status_code(StatusCode(401))
                            } else {
                                let parsed: RebalanceRequest = if body.trim().is_empty() {
                                    RebalanceRequest {
                                        no_compact: false,
                                        max_mb_per_sec: None,
                                    }
                                } else {
                                    match serde_json::from_str(&body) {
                                        Ok(r) => r,
                                        Err(e) => {
                                            let _ = req.respond(
                                                Response::from_data(
                                                    format!("Invalid JSON: {e}").into_bytes(),
                                                )
                                                .with_status_code(StatusCode(400)),
                                            );
                                            return;
                                        }
                                    }
                                };
                                let state = rebalance_state();
                                let mut guard = state.lock().unwrap();
                                if guard.running {
                                    Response::from_data(
                                        b"Rebalance already running on master".to_vec(),
                                    )
                                    .with_status_code(StatusCode(409))
                                } else {
                                    *guard = RebalanceStatus {
                                        running: true,
                                        done: false,
                                        cancelled: false,
                                        error: None,
                                        replicas_moved: 0,
                                        bytes_moved: 0,
                                        blocks_compacted: 0,
                                        last_line: "Online rebalance started on master".into(),
                                    };
                                    drop(guard);
                                    let bg_cfg = Arc::clone(&cfg_path);
                                    let no_compact = parsed.no_compact;
                                    let max_mb = parsed.max_mb_per_sec;
                                    let _ = std::thread::Builder::new()
                                        .name("zilog-online-rebalance".into())
                                        .spawn(move || {
                                            let cb = |moved: usize, bytes: u64, line: &str| {
                                                if let Ok(mut st) = rebalance_state().lock() {
                                                    st.replicas_moved = moved;
                                                    st.bytes_moved = bytes;
                                                    st.last_line = line.to_string();
                                                }
                                            };
                                            let res = ZilogFs::rebalance_online_with_options(
                                                bg_cfg.as_path(),
                                                no_compact,
                                                max_mb,
                                                false,
                                                Some(&cb),
                                            );
                                            if let Ok(mut st) = rebalance_state().lock() {
                                                st.running = false;
                                                st.done = true;
                                                match res {
                                                    Ok(rep) => {
                                                        st.replicas_moved = rep.replicas_moved;
                                                        st.bytes_moved = rep.bytes_moved;
                                                        st.blocks_compacted = rep.blocks_compacted;
                                                        st.last_line = format!(
                                                            "Rebalance complete (replicas_moved={}, bytes_moved={}, blocks_compacted={})",
                                                            rep.replicas_moved,
                                                            rep.bytes_moved,
                                                            rep.blocks_compacted
                                                        );
                                                    }
                                                    Err(ZilogError::Cancelled(msg)) => {
                                                        st.cancelled = true;
                                                        st.last_line = msg;
                                                    }
                                                    Err(e) => {
                                                        st.error = Some(e.to_string());
                                                        st.last_line = format!("Error: {e}");
                                                    }
                                                }
                                            }
                                        });
                                    Response::from_data(b"Accepted".to_vec())
                                        .with_status_code(StatusCode(202))
                                }
                            }
                        }
                        Err(e) => Response::from_data(e.to_string().into_bytes())
                            .with_status_code(StatusCode(500)),
                    }
                }
            }
            (Method::Get, "/cluster/rebalance/status") => {
                match crate::config::ZilogConfig::load(cfg_path.as_path()) {
                    Ok(cfg) => {
                        if !cfg.cluster_token.is_empty()
                            && req_token.as_deref() != Some(cfg.cluster_token.as_str())
                        {
                            Response::from_data(b"Unauthorized".to_vec())
                                .with_status_code(StatusCode(401))
                        } else {
                            let snap = rebalance_state().lock().unwrap().clone();
                            let json = serde_json::to_vec(&snap).unwrap_or_default();
                            Response::from_data(json)
                                .with_status_code(StatusCode(200))
                                .with_header(
                                    Header::from_bytes("Content-Type", "application/json").unwrap(),
                                )
                        }
                    }
                    Err(e) => Response::from_data(e.to_string().into_bytes())
                        .with_status_code(StatusCode(500)),
                }
            }
            (Method::Post, "/cluster/rebalance/cancel") => {
                match crate::config::ZilogConfig::load(cfg_path.as_path()) {
                    Ok(cfg) => {
                        if !cfg.cluster_token.is_empty()
                            && req_token.as_deref() != Some(cfg.cluster_token.as_str())
                        {
                            Response::from_data(b"Unauthorized".to_vec())
                                .with_status_code(StatusCode(401))
                        } else {
                            crate::jobs::request_cancel();
                            Response::from_data(b"Cancel requested".to_vec())
                                .with_status_code(StatusCode(200))
                        }
                    }
                    Err(e) => Response::from_data(e.to_string().into_bytes())
                        .with_status_code(StatusCode(500)),
                }
            }
            (Method::Post, "/cluster/defrag") => {
                let mut body = String::new();
                if let Err(e) = req.as_reader().read_to_string(&mut body) {
                    Response::from_data(format!("Read error: {e}").into_bytes())
                        .with_status_code(StatusCode(400))
                } else {
                    match crate::config::ZilogConfig::load(cfg_path.as_path()) {
                        Ok(cfg) => {
                            if !cfg.cluster_token.is_empty()
                                && req_token.as_deref() != Some(cfg.cluster_token.as_str())
                            {
                                Response::from_data(b"Unauthorized".to_vec())
                                    .with_status_code(StatusCode(401))
                            } else {
                                let parsed: DefragRequest = if body.trim().is_empty() {
                                    DefragRequest {
                                        min_runs: default_defrag_min_runs(),
                                        max_mb_per_sec: None,
                                    }
                                } else {
                                    match serde_json::from_str(&body) {
                                        Ok(r) => r,
                                        Err(e) => {
                                            let _ = req.respond(
                                                Response::from_data(
                                                    format!("Invalid JSON: {e}").into_bytes(),
                                                )
                                                .with_status_code(StatusCode(400)),
                                            );
                                            return;
                                        }
                                    }
                                };
                                let state = defrag_state();
                                let mut guard = state.lock().unwrap();
                                if guard.running {
                                    Response::from_data(
                                        b"Defrag already running on master".to_vec(),
                                    )
                                    .with_status_code(StatusCode(409))
                                } else {
                                    *guard = DefragStatus {
                                        running: true,
                                        done: false,
                                        cancelled: false,
                                        error: None,
                                        replicas_defragged: 0,
                                        extents_before: 0,
                                        extents_after: 0,
                                        bytes_moved: 0,
                                        last_line: "Online extent defrag started on master".into(),
                                    };
                                    drop(guard);
                                    let bg_cfg = Arc::clone(&cfg_path);
                                    let min_runs = parsed.min_runs;
                                    let max_mb = parsed.max_mb_per_sec;
                                    let _ = std::thread::Builder::new()
                                        .name("zilog-online-defrag".into())
                                        .spawn(move || {
                                            let cb = |defragged: usize, bytes: u64, line: &str| {
                                                if let Ok(mut st) = defrag_state().lock() {
                                                    st.replicas_defragged = defragged;
                                                    st.bytes_moved = bytes;
                                                    st.last_line = line.to_string();
                                                }
                                            };
                                            let res = ZilogFs::defrag_online_with_options(
                                                bg_cfg.as_path(),
                                                min_runs,
                                                max_mb,
                                                false,
                                                Some(&cb),
                                            );
                                            if let Ok(mut st) = defrag_state().lock() {
                                                st.running = false;
                                                st.done = true;
                                                match res {
                                                    Ok(rep) => {
                                                        st.replicas_defragged = rep.replicas_defragged;
                                                        st.extents_before = rep.extents_before;
                                                        st.extents_after = rep.extents_after;
                                                        st.bytes_moved = rep.bytes_moved;
                                                        st.last_line = format!(
                                                            "Defrag complete (replicas_defragged={}, extents={}->{}, bytes_moved={})",
                                                            rep.replicas_defragged,
                                                            rep.extents_before,
                                                            rep.extents_after,
                                                            rep.bytes_moved
                                                        );
                                                    }
                                                    Err(ZilogError::Cancelled(msg)) => {
                                                        st.cancelled = true;
                                                        st.last_line = msg;
                                                    }
                                                    Err(e) => {
                                                        st.error = Some(e.to_string());
                                                        st.last_line = format!("Error: {e}");
                                                    }
                                                }
                                            }
                                        });
                                    Response::from_data(b"Accepted".to_vec())
                                        .with_status_code(StatusCode(202))
                                }
                            }
                        }
                        Err(e) => Response::from_data(e.to_string().into_bytes())
                            .with_status_code(StatusCode(500)),
                    }
                }
            }
            (Method::Get, "/cluster/defrag/status") => {
                match crate::config::ZilogConfig::load(cfg_path.as_path()) {
                    Ok(cfg) => {
                        if !cfg.cluster_token.is_empty()
                            && req_token.as_deref() != Some(cfg.cluster_token.as_str())
                        {
                            Response::from_data(b"Unauthorized".to_vec())
                                .with_status_code(StatusCode(401))
                        } else {
                            let snap = defrag_state().lock().unwrap().clone();
                            let json = serde_json::to_vec(&snap).unwrap_or_default();
                            Response::from_data(json)
                                .with_status_code(StatusCode(200))
                                .with_header(
                                    Header::from_bytes("Content-Type", "application/json").unwrap(),
                                )
                        }
                    }
                    Err(e) => Response::from_data(e.to_string().into_bytes())
                        .with_status_code(StatusCode(500)),
                }
            }
            (Method::Post, "/cluster/defrag/cancel") => {
                match crate::config::ZilogConfig::load(cfg_path.as_path()) {
                    Ok(cfg) => {
                        if !cfg.cluster_token.is_empty()
                            && req_token.as_deref() != Some(cfg.cluster_token.as_str())
                        {
                            Response::from_data(b"Unauthorized".to_vec())
                                .with_status_code(StatusCode(401))
                        } else {
                            crate::jobs::request_cancel();
                            Response::from_data(b"Cancel requested".to_vec())
                                .with_status_code(StatusCode(200))
                        }
                    }
                    Err(e) => Response::from_data(e.to_string().into_bytes())
                        .with_status_code(StatusCode(500)),
                }
            }
            (Method::Post, "/cluster/sync") => {
                let mut body = String::new();
                if let Err(e) = req.as_reader().read_to_string(&mut body) {
                    Response::from_data(format!("Read error: {e}").into_bytes())
                        .with_status_code(StatusCode(400))
                } else {
                    match crate::config::ZilogConfig::load(cfg_path.as_path()) {
                        Ok(cfg) => {
                            if !cfg.cluster_token.is_empty()
                                && req_token.as_deref() != Some(cfg.cluster_token.as_str())
                            {
                                Response::from_data(b"Unauthorized".to_vec())
                                    .with_status_code(StatusCode(401))
                            } else {
                                let parsed: SyncRequest = if body.trim().is_empty() {
                                    SyncRequest { fast: false }
                                } else {
                                    match serde_json::from_str(&body) {
                                        Ok(r) => r,
                                        Err(e) => {
                                            let _ = req.respond(
                                                Response::from_data(
                                                    format!("Invalid JSON: {e}").into_bytes(),
                                                )
                                                .with_status_code(StatusCode(400)),
                                            );
                                            return;
                                        }
                                    }
                                };
                                let state = sync_state();
                                let mut guard = state.lock().unwrap();
                                if guard.running {
                                    Response::from_data(
                                        b"Sync already running on master".to_vec(),
                                    )
                                    .with_status_code(StatusCode(409))
                                } else {
                                    *guard = SyncStatus {
                                        running: true,
                                        done: false,
                                        cancelled: false,
                                        error: None,
                                        files_checked: 0,
                                        replicas_created: 0,
                                        bytes_synced: 0,
                                        under_replicated_remaining: 0,
                                        unrecoverable_files: Vec::new(),
                                        last_line: "Online sync started on master".into(),
                                    };
                                    drop(guard);
                                    crate::jobs::clear_cancel();
                                    let bg_cfg = Arc::clone(&cfg_path);
                                    let fast = parsed.fast;
                                    let _ = std::thread::Builder::new()
                                        .name("zilog-online-sync".into())
                                        .spawn(move || {
                                            let cb = |checked: usize,
                                                      repaired: usize,
                                                      synced: u64,
                                                      line: &str| {
                                                if let Ok(mut st) = sync_state().lock() {
                                                    st.files_checked = checked;
                                                    st.replicas_created = repaired;
                                                    st.bytes_synced = synced;
                                                    st.last_line = line.to_string();
                                                }
                                            };
                                            let res = ZilogFs::sync_cooperative_with_options(
                                                bg_cfg.as_path(),
                                                fast,
                                                Some(&cb),
                                            );
                                            crate::fs::trim_heap();
                                            if let Ok(mut st) = sync_state().lock() {
                                                st.running = false;
                                                st.done = true;
                                                match res {
                                                    Ok(rep) => {
                                                        st.files_checked = rep.files_checked;
                                                        st.replicas_created = rep.replicas_created;
                                                        st.bytes_synced = rep.bytes_synced;
                                                        st.under_replicated_remaining =
                                                            rep.under_replicated_remaining;
                                                        st.unrecoverable_files =
                                                            rep.unrecoverable_files;
                                                        st.last_line = format!(
                                                            "Sync complete (files_checked={}, replicas_created={}, bytes_synced={}, under_replicated_remaining={})",
                                                            rep.files_checked,
                                                            rep.replicas_created,
                                                            rep.bytes_synced,
                                                            rep.under_replicated_remaining
                                                        );
                                                    }
                                                    Err(ZilogError::Cancelled(msg)) => {
                                                        st.cancelled = true;
                                                        st.last_line = msg;
                                                    }
                                                    Err(e) => {
                                                        st.error = Some(e.to_string());
                                                        st.last_line = format!("Error: {e}");
                                                    }
                                                }
                                            }
                                        });
                                    Response::from_data(b"Accepted".to_vec())
                                        .with_status_code(StatusCode(202))
                                }
                            }
                        }
                        Err(e) => Response::from_data(e.to_string().into_bytes())
                            .with_status_code(StatusCode(500)),
                    }
                }
            }
            (Method::Get, "/cluster/sync/status") => {
                match crate::config::ZilogConfig::load(cfg_path.as_path()) {
                    Ok(cfg) => {
                        if !cfg.cluster_token.is_empty()
                            && req_token.as_deref() != Some(cfg.cluster_token.as_str())
                        {
                            Response::from_data(b"Unauthorized".to_vec())
                                .with_status_code(StatusCode(401))
                        } else {
                            let snap = sync_state().lock().unwrap().clone();
                            let json = serde_json::to_vec(&snap).unwrap_or_default();
                            Response::from_data(json)
                                .with_status_code(StatusCode(200))
                                .with_header(
                                    Header::from_bytes("Content-Type", "application/json").unwrap(),
                                )
                        }
                    }
                    Err(e) => Response::from_data(e.to_string().into_bytes())
                        .with_status_code(StatusCode(500)),
                }
            }
            (Method::Post, "/cluster/sync/cancel") => {
                match crate::config::ZilogConfig::load(cfg_path.as_path()) {
                    Ok(cfg) => {
                        if !cfg.cluster_token.is_empty()
                            && req_token.as_deref() != Some(cfg.cluster_token.as_str())
                        {
                            Response::from_data(b"Unauthorized".to_vec())
                                .with_status_code(StatusCode(401))
                        } else {
                            crate::jobs::request_cancel();
                            Response::from_data(b"Cancel requested".to_vec())
                                .with_status_code(StatusCode(200))
                        }
                    }
                    Err(e) => Response::from_data(e.to_string().into_bytes())
                        .with_status_code(StatusCode(500)),
                }
            }
            (Method::Post, "/cluster/join") => {
                let mut body = String::new();
                if let Err(e) = req.as_reader().read_to_string(&mut body) {
                    Response::from_data(format!("Read error: {e}").into_bytes())
                        .with_status_code(StatusCode(400))
                } else {
                    match serde_json::from_str::<JoinRequest>(&body) {
                        Ok(join) => {
                            // Fast path: if the worker disk is already active with the exact same
                            // endpoint and description, acknowledge without opening/reloading redb
                            // or acquiring the cluster write lock.
                            if let Ok(fast_cfg) = crate::config::ZilogConfig::load(cfg_path.as_path())
                            {
                                if !remote_ip.is_empty() && fast_cfg.is_host_revoked(&remote_ip) {
                                    let _ = req.respond(
                                        Response::from_data(
                                            format!(
                                                "Forbidden: host '{remote_ip}' was removed from the cluster"
                                            )
                                            .into_bytes(),
                                        )
                                        .with_status_code(StatusCode(403)),
                                    );
                                    return;
                                }
                                if !fast_cfg.cluster_token.is_empty()
                                    && join.token.as_deref() != Some(fast_cfg.cluster_token.as_str())
                                {
                                    let _ = req.respond(
                                        Response::from_data(
                                            b"Unauthorized: invalid cluster token".to_vec(),
                                        )
                                        .with_status_code(StatusCode(401)),
                                    );
                                    return;
                                }
                                let already_same_desc = !join.clean
                                    && fast_cfg.disk_by_id(&join.id).is_some_and(|d| {
                                        d.state == crate::config::DiskState::Active
                                            && d.path.to_string_lossy() == join.endpoint
                                            && (join.description.is_none()
                                                || d.description == join.description)
                                    });
                                if already_same_desc {
                                    println!(
                                        "Worker '{}' re-registered ({}) (already active, fast-path)",
                                        join.id, join.endpoint
                                    );
                                    let _ = req.respond(
                                        Response::from_data(b"OK".to_vec())
                                            .with_status_code(StatusCode(200)),
                                    );
                                    return;
                                }
                            }
                            match ZilogFs::open(cfg_path.as_path()) {
                            Ok(mut zfs) => {
                                let expected = &zfs.config().cluster_token;
                                if !remote_ip.is_empty() && zfs.config().is_host_revoked(&remote_ip)
                                {
                                    Response::from_data(
                                        format!(
                                            "Forbidden: host '{remote_ip}' was removed from the cluster"
                                        )
                                        .into_bytes(),
                                    )
                                    .with_status_code(StatusCode(403))
                                } else if !expected.is_empty()
                                    && join.token.as_deref() != Some(expected.as_str())
                                {
                                    Response::from_data(
                                        b"Unauthorized: invalid cluster token".to_vec(),
                                    )
                                    .with_status_code(StatusCode(401))
                                } else {
                                    let is_decommissioned = !join.clean
                                        && zfs.config().disk_by_id(&join.id).is_some_and(|d| {
                                            d.state == crate::config::DiskState::Decommissioned
                                        });
                                    let already_active_same = !join.clean
                                        && zfs.config().disk_by_id(&join.id).is_some_and(|d| {
                                            d.state == crate::config::DiskState::Active
                                                && d.path.to_string_lossy() == join.endpoint
                                        });
                                    if is_decommissioned {
                                        println!(
                                            "Worker '{}' is decommissioned; keeping decommissioned state (run `zilog-fs recom {}` to re-enable)",
                                            join.id, join.id
                                        );
                                        Response::from_data(b"OK".to_vec())
                                            .with_status_code(StatusCode(200))
                                    } else if already_active_same {
                                        if join.description.is_some() {
                                            let _ = zfs.set_disk_description(
                                                &join.id,
                                                join.description.clone(),
                                            );
                                        }
                                        println!(
                                            "Worker '{}' re-registered ({}) (already active)",
                                            join.id, join.endpoint
                                        );
                                        Response::from_data(b"OK".to_vec())
                                            .with_status_code(StatusCode(200))
                                    } else {
                                        if join.clean {
                                            zfs.reset_disk_for_clean_rejoin(&join.id);
                                        }
                                        match zfs.recom(&join.id, Some(join.endpoint.clone().into())) {
                                            Ok(rep) => {
                                                if join.description.is_some() {
                                                    let _ = zfs.set_disk_description(
                                                        &join.id,
                                                        join.description.clone(),
                                                    );
                                                }
                                                println!(
                                                    "Worker '{}' joined ({}) -> synced {} replica(s)",
                                                    join.id, join.endpoint, rep.replicas_created
                                                );
                                                Response::from_data(b"OK".to_vec())
                                                    .with_status_code(StatusCode(200))
                                            }
                                            Err(e) => Response::from_data(e.to_string().into_bytes())
                                                .with_status_code(StatusCode(400)),
                                        }
                                    }
                                }
                            }
                            Err(e) => Response::from_data(e.to_string().into_bytes())
                                .with_status_code(StatusCode(500)),
                            }
                        }
                        Err(e) => Response::from_data(format!("Bad JSON: {e}").into_bytes())
                            .with_status_code(StatusCode(400)),
                    }
                }
            }
            (Method::Get, "/cluster/status") => match ZilogFs::with_cached_readonly(cfg_path.as_path(), |zfs| {
                let expected = &zfs.config().cluster_token;
                let resp = if !remote_ip.is_empty() && zfs.config().is_host_revoked(&remote_ip) {
                    Response::from_data(
                        format!("Forbidden: host '{remote_ip}' was removed from the cluster")
                            .into_bytes(),
                    )
                    .with_status_code(StatusCode(403))
                } else if !expected.is_empty()
                    && (!query.is_empty() || req_token.is_some())
                    && req_token.as_deref() != Some(expected.as_str())
                {
                    Response::from_data(b"Unauthorized".to_vec())
                        .with_status_code(StatusCode(401))
                } else if query.is_empty() {
                    let st = zfs.status();
                    let msg = format!(
                        "active_disks={} total_files={} under_replicated={} missing={}\n",
                        st.active_disks.len(),
                            st.total_files,
                            st.under_replicated_files,
                            st.missing_files
                        );
                        Response::from_data(msg.into_bytes()).with_status_code(StatusCode(200))
                    } else {
                        let st = zfs.status();
                        let want_df = query_param(query, "df").as_deref() == Some("1");
                        let pct = if st.total_fs_bytes > 0 {
                            ((st.used_fs_bytes as f64 / st.total_fs_bytes as f64) * 100.0).round()
                                as u64
                        } else {
                            0
                        };
                        let mut out = format!(
                            "zilog-FS Status:\n  Replication: {} (min: {}, block_size: {}B)\n  Files: {} (under-replicated: {}, missing/0-replica: {})\n  Capacity: {} / {} used ({}%, avail: {}) | Logical data: {}\n  Active disks ({}):\n",
                            st.replication_factor,
                            st.min_replication,
                            st.block_size,
                            st.total_files,
                            st.under_replicated_files,
                            st.missing_files,
                            crate::fs::format_bytes(st.used_fs_bytes),
                            crate::fs::format_bytes(st.total_fs_bytes),
                            pct,
                            crate::fs::format_bytes(st.avail_fs_bytes),
                            crate::fs::format_bytes(st.logical_data_bytes),
                            st.active_disks.len()
                        );
                        for d in &st.active_disks {
                            let label = d.description.clone().unwrap_or_else(|| d.host_key());
                            out.push_str(&format!("    - {} ({})\n", d.id, label));
                        }
                        if !st.decommissioned_disks.is_empty() {
                            out.push_str(&format!(
                                "  Decommissioned disks ({}):\n",
                                st.decommissioned_disks.len()
                            ));
                            for d in &st.decommissioned_disks {
                                let label = d.description.clone().unwrap_or_else(|| d.host_key());
                                out.push_str(&format!("    - {} ({})\n", d.id, label));
                            }
                        }
                        if want_df {
                            out.push('\n');
                            out.push_str(&format_disk_usage_table(&zfs.disk_usage()));
                        }
                        Response::from_data(out.into_bytes()).with_status_code(StatusCode(200))
                    };
                Ok(resp)
            }) {
                Ok(r) => r,
                Err(e) => Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500)),
            },
            (Method::Post, "/cluster/evict-self") => {
                match ZilogFs::open_readonly(cfg_path.as_path()) {
                    Ok(zfs) => {
                        let expected = &zfs.config().cluster_token;
                        if !expected.is_empty() && req_token.as_deref() != Some(expected.as_str()) {
                            Response::from_data(b"Unauthorized".to_vec())
                                .with_status_code(StatusCode(401))
                        } else {
                            if let Some(ref vip) = zfs.config().vip {
                                let iface = zfs
                                    .config()
                                    .vip_interface
                                    .as_deref()
                                    .unwrap_or("eth0");
                                let _ = std::process::Command::new("ip")
                                    .args(["addr", "del", vip, "dev", iface])
                                    .status();
                                HOLDING_VIP.store(false, Ordering::Relaxed);
                            }
                            let _ = fs::remove_file(cfg_path.as_path());
                            let _ = fs::remove_file(cfg_path.with_extension("toml.lock"));
                            let _ = fs::remove_file(
                                crate::metadata::ClusterMetadata::master_meta_path(cfg_path.as_path()),
                            );
                            let _ = fs::remove_file(
                                crate::metadata::ClusterMetadata::edits_path(cfg_path.as_path()),
                            );
                            if cfg_path.starts_with("/etc/zilog-fs") {
                                let wpath = std::path::Path::new("/etc/zilog-fs/worker.toml");
                                if let Ok(wcfg) = crate::worker::WorkerConfig::load(wpath) {
                                    let disk_paths: Vec<std::path::PathBuf> =
                                        wcfg.disks.into_iter().map(|d| d.path).collect();
                                    crate::worker::clean_worker_disk_dirs(&disk_paths);
                                }
                                let _ = fs::remove_file(wpath);
                            }
                            println!("Node evicted from cluster via /cluster/evict-self; local disks, cluster config & token removed, stopping services.");
                            std::thread::spawn(|| {
                                std::thread::sleep(std::time::Duration::from_millis(300));
                                let _ = std::process::Command::new("systemctl")
                                    .args([
                                        "disable",
                                        "--now",
                                        "zilog-fs-worker.service",
                                        "zilog-fs-master.service",
                                    ])
                                    .status();
                                std::process::exit(0);
                            });
                            Response::from_data(b"EVICTED".to_vec())
                                .with_status_code(StatusCode(200))
                        }
                    }
                    Err(_) => Response::from_data(b"OK".to_vec()).with_status_code(StatusCode(200)),
                }
            }
            (Method::Get, "/cluster/df") => match ZilogFs::with_cached_readonly(cfg_path.as_path(), |zfs| {
                let expected = &zfs.config().cluster_token;
                let resp = if !remote_ip.is_empty() && zfs.config().is_host_revoked(&remote_ip) {
                    Response::from_data(
                        format!("Forbidden: host '{remote_ip}' was removed from the cluster")
                            .into_bytes(),
                    )
                    .with_status_code(StatusCode(403))
                } else if !expected.is_empty()
                    && req_token.as_deref() != Some(expected.as_str())
                {
                    Response::from_data(b"Unauthorized".to_vec())
                        .with_status_code(StatusCode(401))
                } else {
                    let table = format_disk_usage_table(&zfs.disk_usage());
                    Response::from_data(table.into_bytes()).with_status_code(StatusCode(200))
                };
                Ok(resp)
            }) {
                Ok(r) => r,
                Err(e) => Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500)),
            },
            (Method::Get, "/cluster/ls") => match ZilogFs::with_cached_readonly(cfg_path.as_path(), |zfs| {
                let expected = &zfs.config().cluster_token;
                let resp = if !remote_ip.is_empty() && zfs.config().is_host_revoked(&remote_ip) {
                    Response::from_data(
                        format!("Forbidden: host '{remote_ip}' was removed from the cluster")
                            .into_bytes(),
                    )
                    .with_status_code(StatusCode(403))
                } else if !expected.is_empty()
                    && req_token.as_deref() != Some(expected.as_str())
                {
                    Response::from_data(b"Unauthorized".to_vec())
                        .with_status_code(StatusCode(401))
                } else {
                    let path = query_param(query, "path").unwrap_or_else(|| "/".to_string());
                    let long = query_param(query, "long").as_deref() == Some("1");
                    let desc = query_param(query, "desc").as_deref() == Some("1");
                    let human = query_param(query, "human").as_deref() == Some("1");
                    let out = format_ls_output_opts(&zfs, &path, long, desc, human);
                    Response::from_data(out.into_bytes()).with_status_code(StatusCode(200))
                };
                Ok(resp)
            }) {
                Ok(r) => r,
                Err(e) => Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500)),
            },
            (Method::Get, "/cluster/du") => match ZilogFs::with_cached_readonly(cfg_path.as_path(), |zfs| {
                let expected = &zfs.config().cluster_token;
                let resp = if !remote_ip.is_empty() && zfs.config().is_host_revoked(&remote_ip) {
                    Response::from_data(
                        format!("Forbidden: host '{remote_ip}' was removed from the cluster")
                            .into_bytes(),
                    )
                    .with_status_code(StatusCode(403))
                } else if !expected.is_empty()
                    && req_token.as_deref() != Some(expected.as_str())
                {
                    Response::from_data(b"Unauthorized".to_vec())
                        .with_status_code(StatusCode(401))
                } else {
                    let path = query_param(query, "path").unwrap_or_else(|| "/".to_string());
                    let human = query_param(query, "human").as_deref() == Some("1");
                    let summarize = query_param(query, "summarize").as_deref() == Some("1");
                    let out = format_du_output(&zfs, &path, human, summarize);
                    Response::from_data(out.into_bytes()).with_status_code(StatusCode(200))
                };
                Ok(resp)
            }) {
                Ok(r) => r,
                Err(e) => Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500)),
            },
            (Method::Get, "/cluster/count") => match ZilogFs::with_cached_readonly(cfg_path.as_path(), |zfs| {
                let expected = &zfs.config().cluster_token;
                let resp = if !remote_ip.is_empty() && zfs.config().is_host_revoked(&remote_ip) {
                    Response::from_data(
                        format!("Forbidden: host '{remote_ip}' was removed from the cluster")
                            .into_bytes(),
                    )
                    .with_status_code(StatusCode(403))
                } else if !expected.is_empty()
                    && req_token.as_deref() != Some(expected.as_str())
                {
                    Response::from_data(b"Unauthorized".to_vec())
                        .with_status_code(StatusCode(401))
                } else {
                    let path = query_param(query, "path").unwrap_or_else(|| "/".to_string());
                    let human = query_param(query, "human").as_deref() == Some("1");
                    let out = format_count_output(&zfs, &path, human);
                    Response::from_data(out.into_bytes()).with_status_code(StatusCode(200))
                };
                Ok(resp)
            }) {
                Ok(r) => r,
                Err(e) => Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500)),
            },
            (Method::Get, "/cluster/stat") => match ZilogFs::with_cached_readonly(cfg_path.as_path(), |zfs| {
                let expected = &zfs.config().cluster_token;
                let resp = if !remote_ip.is_empty() && zfs.config().is_host_revoked(&remote_ip) {
                    Response::from_data(
                        format!("Forbidden: host '{remote_ip}' was removed from the cluster")
                            .into_bytes(),
                    )
                    .with_status_code(StatusCode(403))
                } else if !expected.is_empty()
                    && req_token.as_deref() != Some(expected.as_str())
                {
                    Response::from_data(b"Unauthorized".to_vec())
                        .with_status_code(StatusCode(401))
                } else {
                    let path = query_param(query, "path").unwrap_or_else(|| "/".to_string());
                    match format_stat_output(&zfs, &path) {
                        Ok(out) => Response::from_data(out.into_bytes())
                            .with_status_code(StatusCode(200)),
                        Err(e) => Response::from_data(e.to_string().into_bytes())
                            .with_status_code(StatusCode(404)),
                    }
                };
                Ok(resp)
            }) {
                Ok(r) => r,
                Err(e) => Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500)),
            },
            (Method::Get, "/cluster/meta") => match ZilogFs::open_readonly(cfg_path.as_path()) {
                Ok(zfs) => {
                    let expected = &zfs.config().cluster_token;
                    if !remote_ip.is_empty() && zfs.config().is_host_revoked(&remote_ip) {
                        Response::from_data(
                            format!("Forbidden: host '{remote_ip}' was removed from the cluster")
                                .into_bytes(),
                        )
                        .with_status_code(StatusCode(403))
                    } else if !expected.is_empty()
                        && req_token.as_deref() != Some(expected.as_str())
                    {
                        Response::from_data(b"Unauthorized".to_vec())
                            .with_status_code(StatusCode(401))
                    } else {
                        match zfs.export_snapshot() {
                            Ok((cfg_toml, db_bytes)) => {
                                let frame = crate::fs::encode_snapshot_frame(&cfg_toml, &db_bytes);
                                Response::from_data(frame)
                                    .with_status_code(StatusCode(200))
                                    .with_header(
                                        Header::from_bytes(
                                            "Content-Type",
                                            "application/octet-stream",
                                        )
                                        .unwrap(),
                                    )
                                    .with_header(
                                        Header::from_bytes(
                                            "X-Zilog-Epoch",
                                            crate::fs::read_epoch(cfg_path.as_path()).to_string(),
                                        )
                                        .unwrap(),
                                    )
                            }
                            Err(e) => Response::from_data(e.to_string().into_bytes())
                                .with_status_code(StatusCode(500)),
                        }
                    }
                }
                Err(e) => Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500)),
            },
            (Method::Post, "/v2/alloc") | (Method::Post, "/v2/commit") => {
                let mut raw = Vec::new();
                let _ = req.as_reader().read_to_end(&mut raw);
                let expected = ZilogFs::with_cached_readonly(cfg_path.as_path(), |z| {
                    Ok(z.config().cluster_token.clone())
                })
                .unwrap_or_default();
                if !expected.is_empty() && req_token.as_deref() != Some(expected.as_str()) {
                    Response::from_data(b"Unauthorized".to_vec()).with_status_code(StatusCode(401))
                } else {
                    let r = serde_json::from_slice::<serde_json::Value>(&raw)
                        .map_err(|e| crate::error::ZilogError::RemoteError(e.to_string()))
                        .and_then(|v| {
                            if path == "/v2/alloc" {
                                ZilogFs::direct_alloc(cfg_path.as_path(), &v)
                            } else {
                                ZilogFs::direct_commit(cfg_path.as_path(), &v)
                            }
                        });
                    match r {
                        Ok(v) => Response::from_data(v.to_string().into_bytes())
                            .with_status_code(StatusCode(200)),
                        Err(e) => Response::from_data(e.to_string().into_bytes())
                            .with_status_code(StatusCode(500)),
                    }
                }
            }
            (Method::Post, "/cluster/meta") => {
                let mut frame = Vec::new();
                if let Err(e) = req.as_reader().read_to_end(&mut frame) {
                    Response::from_data(format!("Read error: {e}").into_bytes())
                        .with_status_code(StatusCode(400))
                } else {
                    match ZilogFs::open(cfg_path.as_path()) {
                        Ok(mut zfs) => {
                            let expected = &zfs.config().cluster_token;
                            if !remote_ip.is_empty() && zfs.config().is_host_revoked(&remote_ip) {
                                Response::from_data(
                                    format!(
                                        "Forbidden: host '{remote_ip}' was removed from the cluster"
                                    )
                                    .into_bytes(),
                                )
                                .with_status_code(StatusCode(403))
                            } else if !expected.is_empty()
                                && req_token.as_deref() != Some(expected.as_str())
                            {
                                Response::from_data(b"Unauthorized".to_vec())
                                    .with_status_code(StatusCode(401))
                            } else {
                                let in_epoch: u64 = req
                                    .headers()
                                    .iter()
                                    .find(|h| h.field.equiv("X-Zilog-Epoch"))
                                    .and_then(|h| h.value.as_str().parse().ok())
                                    .unwrap_or(0);
                                let local_epoch = crate::fs::read_epoch(cfg_path.as_path());
                                if in_epoch < local_epoch {
                                    Response::from_data(
                                        format!("FENCED: epoch {in_epoch} < {local_epoch}")
                                            .into_bytes(),
                                    )
                                    .with_status_code(StatusCode(409))
                                } else {
                                if in_epoch > local_epoch {
                                    let _ = crate::fs::write_epoch(cfg_path.as_path(), in_epoch);
                                }
                                match crate::fs::decode_snapshot_frame(&frame)
                                    .and_then(|(cfg, db)| zfs.apply_peer_snapshot(&cfg, &db))
                                {
                                    Ok(applied) => Response::from_data(if applied {
                                        b"APPLIED".to_vec()
                                    } else {
                                        b"IGNORED_OLDER".to_vec()
                                    })
                                    .with_status_code(StatusCode(200)),
                                    Err(e) => Response::from_data(e.to_string().into_bytes())
                                        .with_status_code(StatusCode(400)),
                                }
                                }
                            }
                        }
                        Err(e) => Response::from_data(e.to_string().into_bytes())
                            .with_status_code(StatusCode(500)),
                    }
                }
            }
            (Method::Get, "/cluster/link/manifest") => {
                let prefix = query_param(query, "prefix").unwrap_or_default();
                match ZilogFs::with_cached_readonly(cfg_path.as_path(), |zfs| {
                    let expected = &zfs.config().cluster_token;
                    if !remote_ip.is_empty() && zfs.config().is_host_revoked(&remote_ip) {
                        Ok(Response::from_data(
                            format!("Forbidden: host '{remote_ip}' was removed from the cluster")
                                .into_bytes(),
                        )
                        .with_status_code(StatusCode(403)))
                    } else if !expected.is_empty()
                        && req_token.as_deref() != Some(expected.as_str())
                    {
                        Ok(Response::from_data(b"Unauthorized".to_vec())
                            .with_status_code(StatusCode(401)))
                    } else {
                        let manifest = crate::link::build_manifest(zfs, &prefix);
                        let json = serde_json::to_vec(&manifest).unwrap_or_default();
                        Ok(Response::from_data(json)
                            .with_status_code(StatusCode(200))
                            .with_header(
                                Header::from_bytes("Content-Type", "application/json").unwrap(),
                            ))
                    }
                }) {
                    Ok(resp) => resp,
                    Err(e) => Response::from_data(e.to_string().into_bytes())
                        .with_status_code(StatusCode(500)),
                }
            }
            (Method::Post, "/cluster/link/apply") => {
                let mut body = String::new();
                if let Err(e) = req.as_reader().read_to_string(&mut body) {
                    Response::from_data(format!("Read error: {e}").into_bytes())
                        .with_status_code(StatusCode(400))
                } else {
                    match ZilogFs::open(cfg_path.as_path()) {
                        Ok(mut zfs) => {
                            let expected = &zfs.config().cluster_token;
                            if !remote_ip.is_empty() && zfs.config().is_host_revoked(&remote_ip) {
                                Response::from_data(
                                    format!(
                                        "Forbidden: host '{remote_ip}' was removed from the cluster"
                                    )
                                    .into_bytes(),
                                )
                                .with_status_code(StatusCode(403))
                            } else if !expected.is_empty()
                                && req_token.as_deref() != Some(expected.as_str())
                            {
                                Response::from_data(b"Unauthorized".to_vec())
                                    .with_status_code(StatusCode(401))
                            } else {
                                match serde_json::from_str::<crate::link::LinkApplyOp>(&body)
                                    .map_err(|e| crate::error::ZilogError::RemoteError(e.to_string()))
                                    .and_then(|op| crate::link::apply_remote_op(&mut zfs, op))
                                {
                                    Ok(()) => Response::from_data(b"OK".to_vec())
                                        .with_status_code(StatusCode(200)),
                                    Err(e) => Response::from_data(e.to_string().into_bytes())
                                        .with_status_code(StatusCode(400)),
                                }
                            }
                        }
                        Err(e) => Response::from_data(e.to_string().into_bytes())
                            .with_status_code(StatusCode(500)),
                    }
                }
            }
            (Method::Get, "/cluster/tls") => match ZilogFs::open_readonly(cfg_path.as_path()) {
                Ok(zfs) => {
                    let expected = &zfs.config().cluster_token;
                    if !remote_ip.is_empty() && zfs.config().is_host_revoked(&remote_ip) {
                        Response::from_data(
                            format!("Forbidden: host '{remote_ip}' was removed from the cluster")
                                .into_bytes(),
                        )
                        .with_status_code(StatusCode(403))
                    } else if !expected.is_empty()
                        && req_token.as_deref() != Some(expected.as_str())
                    {
                        Response::from_data(b"Unauthorized".to_vec())
                            .with_status_code(StatusCode(401))
                    } else if let (Some(cp), Some(kp)) =
                        (zfs.config().tls_cert.as_deref(), zfs.config().tls_key.as_deref())
                        && cp.exists()
                        && kp.exists()
                    {
                        match crate::tls::load_tls_bundle(cp, kp) {
                            Ok(bundle) => {
                                let json = serde_json::to_vec(&bundle).unwrap_or_default();
                                Response::from_data(json)
                                    .with_status_code(StatusCode(200))
                                    .with_header(
                                        Header::from_bytes("Content-Type", "application/json")
                                            .unwrap(),
                                    )
                            }
                            Err(e) => Response::from_data(e.to_string().into_bytes())
                                .with_status_code(StatusCode(500)),
                        }
                    } else {
                        Response::from_data(b"TLS not configured".to_vec())
                            .with_status_code(StatusCode(404))
                    }
                }
                Err(e) => Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500)),
            },
            (Method::Post, "/cluster/tls/push") => match ZilogFs::open_readonly(cfg_path.as_path()) {
                Ok(zfs) => {
                    let expected = &zfs.config().cluster_token;
                    if !expected.is_empty() && req_token.as_deref() != Some(expected.as_str()) {
                        Response::from_data(b"Unauthorized".to_vec())
                            .with_status_code(StatusCode(401))
                    } else if let (Some(cp), Some(kp)) =
                        (zfs.config().tls_cert.as_deref(), zfs.config().tls_key.as_deref())
                        && cp.exists()
                        && kp.exists()
                    {
                        match crate::tls::load_tls_bundle(cp, kp) {
                            Ok(bundle) => {
                                let res = crate::tls::distribute_tls_to_workers(zfs.config(), &bundle);
                                let report: Vec<serde_json::Value> = res
                                    .into_iter()
                                    .map(|(w, r)| match r {
                                        Ok(msg) => serde_json::json!({ "worker": w, "ok": true, "msg": msg }),
                                        Err(e) => serde_json::json!({ "worker": w, "ok": false, "error": e }),
                                    })
                                    .collect();
                                let json = serde_json::to_vec(&report).unwrap_or_default();
                                Response::from_data(json)
                                    .with_status_code(StatusCode(200))
                                    .with_header(
                                        Header::from_bytes("Content-Type", "application/json")
                                            .unwrap(),
                                    )
                            }
                            Err(e) => Response::from_data(e.to_string().into_bytes())
                                .with_status_code(StatusCode(500)),
                        }
                    } else {
                        Response::from_data(b"TLS not configured".to_vec())
                            .with_status_code(StatusCode(404))
                    }
                }
                Err(e) => Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500)),
            },
            (Method::Get, "/cluster/binary") => match ZilogFs::open_readonly(cfg_path.as_path()) {
                Ok(zfs) => {
                    let expected = &zfs.config().cluster_token;
                    if !remote_ip.is_empty() && zfs.config().is_host_revoked(&remote_ip) {
                        Response::from_data(
                            format!("Forbidden: host '{remote_ip}' was removed from the cluster")
                                .into_bytes(),
                        )
                        .with_status_code(StatusCode(403))
                    } else if !expected.is_empty()
                        && req_token.as_deref() != Some(expected.as_str())
                    {
                        Response::from_data(b"Unauthorized".to_vec())
                            .with_status_code(StatusCode(401))
                    } else {
                        match std::env::current_exe().and_then(std::fs::read) {
                            Ok(bytes) => Response::from_data(bytes)
                                .with_status_code(StatusCode(200))
                                .with_header(
                                    Header::from_bytes("Content-Type", "application/octet-stream")
                                        .unwrap(),
                                ),
                            Err(e) => Response::from_data(e.to_string().into_bytes())
                                .with_status_code(StatusCode(500)),
                        }
                    }
                }
                Err(e) => Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500)),
            },
            _ => Response::from_data(b"Not Found".to_vec()).with_status_code(StatusCode(404)),
        };
        let _ = req.respond(resp);
        });
    }

    Ok(())
}

/// Runs a standalone background scrub/auto-heal daemon that periodically syncs replicas.
pub fn run_scrub_daemon(config_path: &Path, interval_secs: u64) -> Result<()> {
    println!(
        "zilog-FS scrub daemon started (config={}, interval={}s)",
        config_path.display(),
        interval_secs
    );
    loop {
        match ZilogFs::open(config_path).and_then(|mut z| z.sync()) {
            Ok(report) => {
                if report.replicas_created > 0 || !report.unrecoverable_files.is_empty() {
                    println!(
                        "scrub: checked={} repaired={} bytes={} unrecoverable={}",
                        report.files_checked,
                        report.replicas_created,
                        report.bytes_synced,
                        report.unrecoverable_files.len()
                    );
                }
            }
            Err(e) => eprintln!("scrub error: {e}"),
        }
        crate::fs::trim_heap();
        thread::sleep(Duration::from_secs(interval_secs.max(1)));
    }
}

fn handle_list_buckets(cfg_path: &Path) -> Response<std::io::Cursor<Vec<u8>>> {
    let buckets = match ZilogFs::with_cached_readonly(cfg_path, |zfs| {
        let mut buckets = BTreeSet::new();
        for d in zfs.list_dirs() {
            if let Some(first) = d.virtual_path.split('/').next()
                && !first.is_empty()
                && first != ".Trash"
            {
                buckets.insert(first.to_string());
            }
        }
        for entry in zfs.list() {
            if let Some((b, _)) = entry.virtual_path.split_once('/')
                && b != ".Trash"
            {
                buckets.insert(b.to_string());
            }
        }
        Ok(buckets)
    }) {
        Ok(b) => b,
        Err(e) => {
            return Response::from_data(e.to_string().into_bytes())
                .with_status_code(StatusCode(500));
        }
    };

    let mut xml = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?><ListAllMyBucketsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner><ID>zilog-fs</ID><DisplayName>zilog-fs</DisplayName></Owner><Buckets>"#,
    );
    for b in buckets {
        xml.push_str(&format!(
            "<Bucket><Name>{}</Name><CreationDate>2026-12-17T00:00:00.000Z</CreationDate></Bucket>",
            xml_escape(&b)
        ));
    }
    xml.push_str("</Buckets></ListAllMyBucketsResult>");
    xml_response(xml, 200)
}

fn handle_bucket_op(
    method: Method,
    bucket: &str,
    query: &str,
    reader: &mut dyn Read,
    cfg_path: &Path,
) -> Response<std::io::Cursor<Vec<u8>>> {
    match method {
        Method::Put => {
            if let Ok(mut zfs) = ZilogFs::open(cfg_path) {
                let _ = zfs.mkdir(bucket);
            }
            Response::from_data(Vec::new()).with_status_code(StatusCode(200))
        }
        Method::Head => Response::from_data(Vec::new()).with_status_code(StatusCode(200)),
        Method::Delete => Response::from_data(Vec::new()).with_status_code(StatusCode(204)),
        Method::Post => {
            // S3A Multi-Object Delete: POST /<bucket>?delete
            if query == "delete" || query.starts_with("delete&") || query.contains("&delete") {
                let mut body = String::new();
                if let Err(e) = reader.read_to_string(&mut body) {
                    return Response::from_data(format!("Read error: {e}").into_bytes())
                        .with_status_code(StatusCode(400));
                }
                let keys = extract_xml_tags(&body, "Key");
                let mut deleted_xml = String::new();
                if let Ok(mut zfs) = ZilogFs::open(cfg_path) {
                    for k in keys {
                        let vpath = format!("{bucket}/{}", k.trim_start_matches('/'));
                        let _ = zfs.delete(&vpath);
                        deleted_xml.push_str(&format!(
                            "<Deleted><Key>{}</Key></Deleted>",
                            xml_escape(&k)
                        ));
                    }
                }
                let xml = format!(
                    r#"<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{deleted_xml}</DeleteResult>"#
                );
                xml_response(xml, 200)
            } else {
                Response::from_data(Vec::new()).with_status_code(StatusCode(400))
            }
        }
        Method::Get => {
            let prefix_param = query_param(query, "prefix").unwrap_or_default();
            let delimiter = query_param(query, "delimiter").unwrap_or_default();
            let bucket_prefix = format!("{bucket}/");
            let full_prefix = format!("{bucket_prefix}{prefix_param}");

            let listing = ZilogFs::with_cached_readonly(cfg_path, |zfs| {
                let mut contents = String::new();
                let mut common_prefixes = BTreeSet::new();
                let mut count = 0usize;

                for entry in zfs.list() {
                    if let Some(rest) = entry.virtual_path.strip_prefix(&bucket_prefix)
                        && entry.virtual_path.starts_with(&full_prefix)
                    {
                        if !delimiter.is_empty()
                            && let Some(after_prefix) = rest.strip_prefix(&prefix_param)
                            && let Some((sub, _)) = after_prefix.split_once(&delimiter)
                        {
                            common_prefixes.insert(format!("{prefix_param}{sub}{delimiter}"));
                            continue;
                        }
                        count += 1;
                        contents.push_str(&format!(
                            "<Contents><Key>{}</Key><LastModified>2026-12-17T00:00:00.000Z</LastModified><ETag>\"{}\"</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                            xml_escape(rest),
                            entry.sha256,
                            entry.size
                        ));
                    }
                }

                if !delimiter.is_empty() {
                    for d in zfs.list_dirs() {
                        if let Some(rest) = d.virtual_path.strip_prefix(&bucket_prefix) {
                            let as_prefix = format!("{rest}/");
                            if as_prefix.starts_with(&prefix_param)
                                && let Some(after_prefix) = as_prefix.strip_prefix(&prefix_param)
                                && let Some((sub, _)) = after_prefix.split_once(&delimiter)
                                && !sub.is_empty()
                            {
                                common_prefixes.insert(format!("{prefix_param}{sub}{delimiter}"));
                            }
                        }
                    }
                }
                Ok((contents, common_prefixes, count))
            });
            let (contents, common_prefixes, mut count) = match listing {
                Ok(v) => v,
                Err(e) => {
                    return Response::from_data(e.to_string().into_bytes())
                        .with_status_code(StatusCode(500));
                }
            };

            let mut cp_xml = String::new();
            for cp in &common_prefixes {
                count += 1;
                cp_xml.push_str(&format!(
                    "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                    xml_escape(cp)
                ));
            }

            let xml = format!(
                r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>{}</Name><Prefix>{}</Prefix><KeyCount>{}</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{}{}</ListBucketResult>"#,
                xml_escape(bucket),
                xml_escape(&prefix_param),
                count,
                contents,
                cp_xml
            );
            xml_response(xml, 200)
        }
        _ => Response::from_data(Vec::new()).with_status_code(StatusCode(405)),
    }
}

fn handle_object_get(
    vpath: &str,
    range_hdr: Option<&str>,
    cfg_path: &Arc<PathBuf>,
) -> Response<Box<dyn Read + Send>> {
    let meta = ZilogFs::with_cached_readonly(cfg_path.as_path(), |zfs| {
        let e = zfs.get_entry(vpath)?;
        Ok((e.size, e.sha256.clone()))
    });
    let (total_size, sha256) = match meta {
        Ok(m) => m,
        Err(ZilogError::FileNotFound(_)) => {
            return Response::from_data(b"NoSuchKey".to_vec())
                .with_status_code(StatusCode(404))
                .boxed();
        }
        Err(e) => {
            return Response::from_data(e.to_string().into_bytes())
                .with_status_code(StatusCode(500))
                .boxed();
        }
    };

    let etag = format!("\"{sha256}\"");

    if let Some(rh) = range_hdr {
        let Some((start, end)) = parse_byte_range(rh, total_size) else {
            return Response::from_data(Vec::new())
                .with_status_code(StatusCode(416))
                .with_header(
                    Header::from_bytes("Content-Range", format!("bytes */{total_size}")).unwrap(),
                )
                .with_header(Header::from_bytes("Accept-Ranges", "bytes").unwrap())
                .boxed();
        };
        let len = end - start + 1;
        let headers = vec![
            Header::from_bytes(
                "Content-Range",
                format!("bytes {start}-{end}/{total_size}"),
            )
            .unwrap(),
            Header::from_bytes("Accept-Ranges", "bytes").unwrap(),
            Header::from_bytes("ETag", etag).unwrap(),
            Header::from_bytes("Content-Type", "application/octet-stream").unwrap(),
        ];

        if len <= S3_DIRECT_READ_THRESHOLD {
            match ZilogFs::with_cached_readonly(cfg_path.as_path(), |zfs| {
                zfs.read_range(vpath, start, len as usize)
            }) {
                Ok(slice) => {
                    let mut resp = Response::from_data(slice).with_status_code(StatusCode(206));
                    for h in headers {
                        resp = resp.with_header(h);
                    }
                    return resp.boxed();
                }
                Err(e) => {
                    return Response::from_data(e.to_string().into_bytes())
                        .with_status_code(StatusCode(500))
                        .boxed();
                }
            }
        }

        let reader = ZilogS3RangeReader {
            cfg_path: Arc::clone(cfg_path),
            vpath: vpath.to_string(),
            pos: start,
            end: end + 1,
            buf: Vec::new(),
            buf_pos: 0,
        };
        return Response::new(
            StatusCode(206),
            headers,
            Box::new(reader) as Box<dyn Read + Send>,
            Some(len as usize),
            None,
        );
    }

    let headers = vec![
        Header::from_bytes("Accept-Ranges", "bytes").unwrap(),
        Header::from_bytes("ETag", etag).unwrap(),
        Header::from_bytes("Content-Type", "application/octet-stream").unwrap(),
    ];

    if total_size == 0 {
        let mut resp = Response::from_data(Vec::new()).with_status_code(StatusCode(200));
        for h in headers {
            resp = resp.with_header(h);
        }
        return resp.boxed();
    }

    if total_size <= S3_DIRECT_READ_THRESHOLD {
        match ZilogFs::with_cached_readonly(cfg_path.as_path(), |zfs| {
            zfs.read_range(vpath, 0, total_size as usize)
        }) {
            Ok(bytes) => {
                let mut resp = Response::from_data(bytes).with_status_code(StatusCode(200));
                for h in headers {
                    resp = resp.with_header(h);
                }
                return resp.boxed();
            }
            Err(e) => {
                return Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500))
                    .boxed();
            }
        }
    }

    let reader = ZilogS3RangeReader {
        cfg_path: Arc::clone(cfg_path),
        vpath: vpath.to_string(),
        pos: 0,
        end: total_size,
        buf: Vec::new(),
        buf_pos: 0,
    };
    Response::new(
        StatusCode(200),
        headers,
        Box::new(reader) as Box<dyn Read + Send>,
        Some(total_size as usize),
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn handle_object_op(
    method: Method,
    bucket: &str,
    key: &str,
    vpath: &str,
    query: &str,
    copy_src: Option<&str>,
    content_len: Option<u64>,
    reader: &mut dyn Read,
    cfg_path: &Path,
    mpu: &Arc<MultipartState>,
) -> Response<std::io::Cursor<Vec<u8>>> {
    // S3A Multipart Upload: POST /bucket/key?uploads -> Initiate
    if method == Method::Post && (query == "uploads" || query.starts_with("uploads&")) {
        let upload_id = format!(
            "mpu-{}-{}",
            std::process::id(),
            MPU_COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        let stage_dir = s3_mpu_root(cfg_path).join(&upload_id);
        if let Err(e) = fs::create_dir_all(&stage_dir) {
            return Response::from_data(e.to_string().into_bytes())
                .with_status_code(StatusCode(500));
        }
        mpu.uploads.lock().unwrap().insert(upload_id.clone(), stage_dir);
        let xml = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>{}</Bucket><Key>{}</Key><UploadId>{}</UploadId></InitiateMultipartUploadResult>"#,
            xml_escape(bucket),
            xml_escape(key),
            xml_escape(&upload_id)
        );
        return xml_response(xml, 200);
    }

    // S3A Multipart Upload: PUT /bucket/key?partNumber=N&uploadId=ID -> UploadPart
    if method == Method::Put
        && let (Some(part_str), Some(upload_id)) =
            (query_param(query, "partNumber"), query_param(query, "uploadId"))
    {
        let Ok(part_num) = part_str.parse::<u32>() else {
            return Response::from_data(b"Invalid partNumber".to_vec())
                .with_status_code(StatusCode(400));
        };
        let stage_dir = match mpu.uploads.lock().unwrap().get(&upload_id).cloned() {
            Some(d) => d,
            None => {
                return Response::from_data(b"NoSuchUpload".to_vec())
                    .with_status_code(StatusCode(404));
            }
        };
        let part_path = stage_dir.join(format!("part_{part_num:08}"));
        let mut f = match fs::File::create(&part_path) {
            Ok(f) => f,
            Err(e) => {
                return Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500));
            }
        };
        let mut buf = [0u8; 64 * 1024];
        let mut received = 0u64;
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    if let Err(e) = f.write_all(&buf[..n]) {
                        let _ = fs::remove_file(&part_path);
                        return Response::from_data(e.to_string().into_bytes())
                            .with_status_code(StatusCode(500));
                    }
                    received += n as u64;
                }
                Err(e) => {
                    let _ = fs::remove_file(&part_path);
                    return Response::from_data(e.to_string().into_bytes())
                        .with_status_code(StatusCode(400));
                }
            }
        }
        if let Some(expected) = content_len
            && received != expected
        {
            let _ = fs::remove_file(&part_path);
            return s3_error_xml(
                "IncompleteBody",
                &format!("Expected {expected} bytes, received {received} bytes"),
                400,
            );
        }
        let etag = format!("\"{upload_id}-{part_num}\"");
        return Response::from_data(Vec::new())
            .with_status_code(StatusCode(200))
            .with_header(Header::from_bytes("ETag", etag).unwrap());
    }

    // S3A Multipart Upload: POST /bucket/key?uploadId=ID -> Complete
    if method == Method::Post
        && let Some(upload_id) = query_param(query, "uploadId")
    {
        let mut drain = Vec::new();
        let _ = reader.read_to_end(&mut drain);
        let stage_dir = match mpu.uploads.lock().unwrap().remove(&upload_id) {
            Some(d) => d,
            None => {
                return Response::from_data(b"NoSuchUpload".to_vec())
                    .with_status_code(StatusCode(404));
            }
        };
        let mut parts: Vec<PathBuf> = match fs::read_dir(&stage_dir) {
            Ok(rd) => rd.filter_map(|e| e.ok().map(|x| x.path())).collect(),
            Err(e) => {
                return Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500));
            }
        };
        parts.sort();
        // Stream all parts directly into SharedStreamWriter without creating a 2x `assembled.bin`
        // copy on local disk, deleting each part file as soon as it has been read.
        let res = (|| -> Result<crate::metadata::FileEntry> {
            let mut writer = SharedStreamWriter::begin(cfg_path, vpath)?;
            let chunk_bytes = writer.chunk_bytes();
            let mut buf: Vec<u8> = Vec::new();
            let mut scratch = [0u8; 64 * 1024];
            for p in &parts {
                let mut pf = fs::File::open(p)?;
                loop {
                    let want = (chunk_bytes - buf.len()).min(scratch.len());
                    let n = pf.read(&mut scratch[..want])?;
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&scratch[..n]);
                    if buf.len() >= chunk_bytes {
                        writer.write_chunk(&buf)?;
                        buf.clear();
                    }
                }
                drop(pf);
                let _ = fs::remove_file(p);
            }
            if !buf.is_empty() {
                writer.write_chunk(&buf)?;
                buf.clear();
            }
            writer.commit(vpath, 0, 0, 0o644)
        })();
        let _ = fs::remove_dir_all(&stage_dir);
        return match res {
            Ok(entry) => {
                let xml = format!(
                    r#"<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Location>/{}</Location><Bucket>{}</Bucket><Key>{}</Key><ETag>"{}"</ETag></CompleteMultipartUploadResult>"#,
                    xml_escape(vpath),
                    xml_escape(bucket),
                    xml_escape(key),
                    entry.sha256
                );
                xml_response(xml, 200)
            }
            Err(e) => Response::from_data(e.to_string().into_bytes())
                .with_status_code(StatusCode(500)),
        };
    }

    // S3A Multipart Upload: DELETE /bucket/key?uploadId=ID -> Abort
    if method == Method::Delete
        && let Some(upload_id) = query_param(query, "uploadId")
    {
        if let Some(dir) = mpu.uploads.lock().unwrap().remove(&upload_id) {
            let _ = fs::remove_dir_all(dir);
        }
        return Response::from_data(Vec::new()).with_status_code(StatusCode(204));
    }

    match method {
        Method::Put => {
            // S3A CopyObject (`x-amz-copy-source`) used for rename()
            if let Some(src_raw) = copy_src {
                let src_vpath = src_raw.trim_start_matches('/').to_string();
                let res = ZilogFs::lock_cluster(cfg_path).and_then(|_lock| {
                    ZilogFs::with_cached_mut(cfg_path, |zfs| {
                        zfs.get(&src_vpath).and_then(|bytes| zfs.put(vpath, &bytes))
                    })
                });
                return match res {
                    Ok(entry) => {
                        let xml = format!(
                            r#"<?xml version="1.0" encoding="UTF-8"?><CopyObjectResult><LastModified>2026-12-17T00:00:00.000Z</LastModified><ETag>"{}"</ETag></CopyObjectResult>"#,
                            entry.sha256
                        );
                        xml_response(xml, 200)
                    }
                    Err(ZilogError::FileNotFound(_)) => {
                        Response::from_data(b"NoSuchKey".to_vec()).with_status_code(StatusCode(404))
                    }
                    Err(e) => Response::from_data(e.to_string().into_bytes())
                        .with_status_code(StatusCode(500)),
                };
            }

            // S3A directory marker (PUT /bucket/dir/)
            if key.ends_with('/') {
                let mut drain = Vec::new();
                let _ = reader.read_to_end(&mut drain);
                if let Ok(_lock) = ZilogFs::lock_cluster(cfg_path) {
                    let _ = ZilogFs::with_cached_mut(cfg_path, |zfs| {
                        let _ = zfs.mkdir(vpath);
                        Ok(())
                    });
                }
                return Response::from_data(Vec::new())
                    .with_status_code(StatusCode(200))
                    .with_header(Header::from_bytes("ETag", "\"d41d8cd98f00b204e9800998ecf8427e\"").unwrap());
            }

            // Stream single-PUT body directly to cluster disks/workers via SharedStreamWriter:
            // 0 bytes local staging, at most 1 chunk (`batch_size_mb`) in RAM, lock-free I/O,
            // and automatic block rollback on read error or `IncompleteBody`.
            let mut writer = match SharedStreamWriter::begin(cfg_path, vpath) {
                Ok(w) => w,
                Err(e) => {
                    return Response::from_data(e.to_string().into_bytes())
                        .with_status_code(StatusCode(500));
                }
            };
            let chunk_bytes = writer.chunk_bytes();
            let mut buf: Vec<u8> = Vec::new();
            let mut scratch = [0u8; 64 * 1024];
            let mut received = 0u64;
            loop {
                let want = (chunk_bytes - buf.len()).min(scratch.len());
                match reader.read(&mut scratch[..want]) {
                    Ok(0) => break,
                    Ok(n) => {
                        received += n as u64;
                        buf.extend_from_slice(&scratch[..n]);
                        if buf.len() >= chunk_bytes {
                            if let Err(e) = writer.write_chunk(&buf) {
                                return Response::from_data(e.to_string().into_bytes())
                                    .with_status_code(StatusCode(500));
                            }
                            buf.clear();
                        }
                    }
                    Err(e) => {
                        // Dropping `writer` automatically rolls back any uploaded chunks.
                        return Response::from_data(format!("Read error: {e}").into_bytes())
                            .with_status_code(StatusCode(400));
                    }
                }
            }
            if let Some(expected) = content_len
                && received != expected
            {
                // Dropping `writer` rolls back any uploaded chunks before returning 400.
                return s3_error_xml(
                    "IncompleteBody",
                    &format!("Expected {expected} bytes, received {received} bytes"),
                    400,
                );
            }
            if !buf.is_empty()
                && let Err(e) = writer.write_chunk(&buf)
            {
                return Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500));
            }
            let res = writer.commit(vpath, 0, 0, 0o644);
            match res {
                Ok(entry) => Response::from_data(Vec::new())
                    .with_status_code(StatusCode(200))
                    .with_header(
                        Header::from_bytes("ETag", format!("\"{}\"", entry.sha256)).unwrap(),
                    ),
                Err(e) => Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500)),
            }
        }
        Method::Head => {
            if key.ends_with('/') {
                let norm = vpath.trim_matches('/');
                let exists = ZilogFs::with_cached_readonly(cfg_path, |zfs| {
                    Ok(zfs.list_dirs().iter().any(|d| d.virtual_path == norm)
                        || zfs
                            .list()
                            .iter()
                            .any(|f| f.virtual_path.starts_with(&format!("{norm}/"))))
                });
                return match exists {
                    Ok(true) => Response::from_data(Vec::new())
                        .with_status_code(StatusCode(200))
                        .with_header(Header::from_bytes("Content-Length", "0").unwrap()),
                    Ok(false) => {
                        Response::from_data(Vec::new()).with_status_code(StatusCode(404))
                    }
                    Err(_) => Response::from_data(Vec::new()).with_status_code(StatusCode(500)),
                };
            }
            match ZilogFs::with_cached_readonly(cfg_path, |zfs| {
                let e = zfs.get_entry(vpath)?;
                Ok((e.size, e.sha256.clone()))
            }) {
                Ok((size, sha256)) => Response::from_data(Vec::new())
                    .with_status_code(StatusCode(200))
                    .with_header(Header::from_bytes("Content-Length", size.to_string()).unwrap())
                    .with_header(Header::from_bytes("Accept-Ranges", "bytes").unwrap())
                    .with_header(Header::from_bytes("ETag", format!("\"{sha256}\"")).unwrap()),
                Err(ZilogError::FileNotFound(_)) => {
                    Response::from_data(Vec::new()).with_status_code(StatusCode(404))
                }
                Err(_) => Response::from_data(Vec::new()).with_status_code(StatusCode(500)),
            }
        }
        Method::Delete => {
            let res = ZilogFs::lock_cluster(cfg_path)
                .and_then(|_lock| ZilogFs::with_cached_mut(cfg_path, |zfs| zfs.delete(vpath)));
            match res {
                Ok(_) | Err(ZilogError::FileNotFound(_)) => {
                    Response::from_data(Vec::new()).with_status_code(StatusCode(204))
                }
                Err(e) => Response::from_data(e.to_string().into_bytes())
                    .with_status_code(StatusCode(500)),
            }
        }
        _ => Response::from_data(Vec::new()).with_status_code(StatusCode(405)),
    }
}

fn parse_byte_range(hdr: &str, total_len: u64) -> Option<(u64, u64)> {
    if total_len == 0 {
        return None;
    }
    let spec = hdr.trim().strip_prefix("bytes=")?;
    let (s, e) = spec.split_once('-')?;
    let s = s.trim();
    let e = e.trim();
    if s.is_empty() {
        // Suffix range: bytes=-N
        let suffix = e.parse::<u64>().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total_len.saturating_sub(suffix);
        return Some((start, total_len - 1));
    }
    let start = s.parse::<u64>().ok()?;
    let end = if e.is_empty() {
        total_len - 1
    } else {
        e.parse::<u64>().ok()?.min(total_len - 1)
    };
    (start <= end && start < total_len).then_some((start, end))
}

fn extract_xml_tags(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(i) = rest.find(&open) {
        let after = &rest[i + open.len()..];
        if let Some(j) = after.find(&close) {
            out.push(after[..j].to_string());
            rest = &after[j + close.len()..];
        } else {
            break;
        }
    }
    out
}

fn xml_response(xml: String, status: u16) -> Response<std::io::Cursor<Vec<u8>>> {
    Response::from_data(xml.into_bytes())
        .with_status_code(StatusCode(status))
        .with_header(Header::from_bytes("Content-Type", "application/xml").unwrap())
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn query_param(query: &str, key: &str) -> Option<String> {
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k == key
        {
            return Some(percent_decode(v));
        }
    }
    None
}

fn s3_error_xml(code: &str, message: &str, status: u16) -> Response<std::io::Cursor<Vec<u8>>> {
    let xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>{}</Code><Message>{}</Message></Error>"#,
        xml_escape(code),
        xml_escape(message)
    );
    xml_response(xml, status)
}

fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    hex_encode(&digest)
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    const BLOCK_SIZE: usize = 64;
    let mut k = [0u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        let hashed = Sha256::digest(key);
        k[..32].copy_from_slice(&hashed);
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        ipad[i] ^= k[i];
        opad[i] ^= k[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(data);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    let out = outer.finalize();
    let mut res = [0u8; 32];
    res.copy_from_slice(&out);
    res
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn canonical_query_string_excluding(query: &str, exclude_key: Option<&str>) -> String {
    if query.is_empty() {
        return String::new();
    }
    let mut pairs: Vec<(&str, &str)> = query
        .split('&')
        .filter(|s| !s.is_empty())
        .map(|pair| pair.split_once('=').unwrap_or((pair, "")))
        .filter(|(k, _)| exclude_key != Some(*k))
        .collect();
    pairs.sort();
    pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn canonical_query_string(query: &str) -> String {
    canonical_query_string_excluding(query, None)
}

/// Parses an AWS SigV4 compact UTC timestamp (`YYYYMMDDTHHMMSSZ`) into Unix epoch seconds.
fn parse_amz_date_unix(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() != 16 || b[8] != b'T' || b[15] != b'Z' {
        return None;
    }
    let year: i64 = s[0..4].parse().ok()?;
    let month: u32 = s[4..6].parse().ok()?;
    let day: u32 = s[6..8].parse().ok()?;
    let hour: i64 = s[9..11].parse().ok()?;
    let min: i64 = s[11..13].parse().ok()?;
    let sec: i64 = s[13..15].parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || min > 59 || sec > 59 {
        return None;
    }
    // Howard Hinnant's days_from_civil algorithm.
    let y = year - if month <= 2 { 1 } else { 0 };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = month as i64;
    let d = day as i64;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(days * 86_400 + hour * 3_600 + min * 60 + sec)
}

fn verify_sigv4_signature(
    method: &Method,
    raw_path: &str,
    canonical_qs: &str,
    headers: &[Header],
    signed_headers: &str,
    payload_hash: &str,
    amz_date: &str,
    date: &str,
    region: &str,
    service: &str,
    expected_sk: &str,
    provided_sig: &str,
) -> std::result::Result<(), (&'static str, &'static str)> {
    let canonical_uri = if raw_path.is_empty() { "/" } else { raw_path };
    let mut canonical_headers = String::new();
    for hname in signed_headers.split(';') {
        let hname_lc = hname.trim().to_ascii_lowercase();
        let vals: Vec<String> = headers
            .iter()
            .filter(|h| h.field.as_str().as_str().eq_ignore_ascii_case(&hname_lc))
            .map(|h| collapse_ws(h.value.as_str().trim()))
            .collect();
        if vals.is_empty() {
            return Err((
                "SignatureDoesNotMatch",
                "Signed header missing from request",
            ));
        }
        canonical_headers.push_str(&hname_lc);
        canonical_headers.push(':');
        canonical_headers.push_str(&vals.join(","));
        canonical_headers.push('\n');
    }

    let method_str = method.as_str().to_ascii_uppercase();
    let canonical_request = format!(
        "{method_str}\n{canonical_uri}\n{canonical_qs}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let scope = format!("{date}/{region}/{service}/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );

    let k_date = hmac_sha256(format!("AWS4{expected_sk}").as_bytes(), date.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let expected_sig = hex_encode(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    if !constant_time_eq(
        expected_sig.as_bytes(),
        provided_sig.to_ascii_lowercase().as_bytes(),
    ) {
        return Err((
            "SignatureDoesNotMatch",
            "The request signature we calculated does not match the signature you provided.",
        ));
    }

    Ok(())
}

fn verify_s3_presigned(
    method: &Method,
    raw_path: &str,
    query: &str,
    headers: &[Header],
    expected_ak: &str,
    expected_sk: &str,
) -> std::result::Result<(), (&'static str, &'static str)> {
    let algo = query_param(query, "X-Amz-Algorithm")
        .ok_or(("AccessDenied", "Missing X-Amz-Algorithm"))?;
    if algo != "AWS4-HMAC-SHA256" {
        return Err(("AccessDenied", "Unsupported X-Amz-Algorithm"));
    }
    let credential = query_param(query, "X-Amz-Credential")
        .ok_or(("AuthorizationQueryParametersError", "Missing X-Amz-Credential"))?;
    let amz_date = query_param(query, "X-Amz-Date")
        .ok_or(("AuthorizationQueryParametersError", "Missing X-Amz-Date"))?;
    let signed_headers = query_param(query, "X-Amz-SignedHeaders")
        .ok_or(("AuthorizationQueryParametersError", "Missing X-Amz-SignedHeaders"))?;
    let signature = query_param(query, "X-Amz-Signature")
        .ok_or(("AuthorizationQueryParametersError", "Missing X-Amz-Signature"))?;

    let cred_parts: Vec<&str> = credential.split('/').collect();
    if cred_parts.len() != 5 || cred_parts[4] != "aws4_request" {
        return Err(("AuthorizationQueryParametersError", "Invalid X-Amz-Credential scope"));
    }
    let ak = cred_parts[0];
    let date = cred_parts[1];
    let region = cred_parts[2];
    let service = cred_parts[3];

    if !constant_time_eq(ak.as_bytes(), expected_ak.as_bytes()) {
        return Err((
            "InvalidAccessKeyId",
            "The AWS Access Key Id you provided does not exist in our records.",
        ));
    }

    if let Some(expires_str) = query_param(query, "X-Amz-Expires") {
        let expires: i64 = expires_str
            .parse()
            .map_err(|_| ("AuthorizationQueryParametersError", "Invalid X-Amz-Expires"))?;
        let signed_ts = parse_amz_date_unix(&amz_date)
            .ok_or(("AuthorizationQueryParametersError", "Invalid X-Amz-Date"))?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        if expires < 0 || now > signed_ts.saturating_add(expires) {
            return Err(("AccessDenied", "Request has expired"));
        }
    }

    let payload_hash = headers
        .iter()
        .find(|h| h.field.equiv("x-amz-content-sha256"))
        .map(|h| h.value.as_str().trim())
        .unwrap_or("UNSIGNED-PAYLOAD");

    let canonical_qs = canonical_query_string_excluding(query, Some("X-Amz-Signature"));
    verify_sigv4_signature(
        method,
        raw_path,
        &canonical_qs,
        headers,
        &signed_headers,
        payload_hash,
        &amz_date,
        date,
        region,
        service,
        expected_sk,
        &signature,
    )
}

fn collapse_ws(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn extract_s3_access_key(headers: &[Header], query: &str) -> Option<String> {
    if let Some(cred) = query_param(query, "X-Amz-Credential") {
        let decoded = percent_decode(&cred);
        if let Some(ak) = decoded.split('/').next()
            && !ak.is_empty()
        {
            return Some(ak.to_string());
        }
    }
    let auth_hdr = headers
        .iter()
        .find(|h| h.field.equiv("Authorization"))
        .map(|h| h.value.as_str().trim())?;
    let rest = auth_hdr.strip_prefix("AWS4-HMAC-SHA256 ")?;
    for part in rest.split(',') {
        let part = part.trim();
        if let Some(v) = part.strip_prefix("Credential=")
            && let Some(ak) = v.trim().split('/').next()
            && !ak.is_empty()
        {
            return Some(ak.to_string());
        }
    }
    None
}

fn verify_s3_auth(
    method: &Method,
    raw_path: &str,
    query: &str,
    headers: &[Header],
    expected_ak: &str,
    expected_sk: &str,
    cluster_token: &str,
) -> std::result::Result<(), (&'static str, &'static str)> {
    // Allow internal cluster-link replication authenticated with cluster_token.
    if !cluster_token.is_empty()
        && let Some(tok) = headers
            .iter()
            .find(|h| h.field.equiv("X-Zilog-Token"))
            .map(|h| h.value.as_str())
        && constant_time_eq(tok.as_bytes(), cluster_token.as_bytes())
    {
        return Ok(());
    }

    // Support SigV4 presigned URLs (query-string authentication).
    if query_param(query, "X-Amz-Algorithm").is_some()
        || query_param(query, "X-Amz-Signature").is_some()
    {
        return verify_s3_presigned(method, raw_path, query, headers, expected_ak, expected_sk);
    }

    let auth_hdr = headers
        .iter()
        .find(|h| h.field.equiv("Authorization"))
        .map(|h| h.value.as_str().trim())
        .ok_or(("AccessDenied", "Missing Authorization header"))?;

    let rest = auth_hdr
        .strip_prefix("AWS4-HMAC-SHA256 ")
        .ok_or(("AccessDenied", "Unsupported Authorization scheme (expected AWS4-HMAC-SHA256)"))?;

    let mut credential = None;
    let mut signed_headers = None;
    let mut signature = None;
    for part in rest.split(',') {
        let part = part.trim();
        if let Some(v) = part.strip_prefix("Credential=") {
            credential = Some(v.trim());
        } else if let Some(v) = part.strip_prefix("SignedHeaders=") {
            signed_headers = Some(v.trim());
        } else if let Some(v) = part.strip_prefix("Signature=") {
            signature = Some(v.trim());
        }
    }

    let credential = credential.ok_or(("AuthorizationHeaderMalformed", "Missing Credential"))?;
    let signed_headers =
        signed_headers.ok_or(("AuthorizationHeaderMalformed", "Missing SignedHeaders"))?;
    let signature = signature.ok_or(("AuthorizationHeaderMalformed", "Missing Signature"))?;

    let cred_parts: Vec<&str> = credential.split('/').collect();
    if cred_parts.len() != 5 || cred_parts[4] != "aws4_request" {
        return Err(("AuthorizationHeaderMalformed", "Invalid Credential scope"));
    }
    let ak = cred_parts[0];
    let date = cred_parts[1];
    let region = cred_parts[2];
    let service = cred_parts[3];

    if !constant_time_eq(ak.as_bytes(), expected_ak.as_bytes()) {
        return Err((
            "InvalidAccessKeyId",
            "The AWS Access Key Id you provided does not exist in our records.",
        ));
    }

    let amz_date = headers
        .iter()
        .find(|h| h.field.equiv("x-amz-date"))
        .or_else(|| headers.iter().find(|h| h.field.equiv("date")))
        .map(|h| h.value.as_str().trim())
        .ok_or(("AccessDenied", "Missing x-amz-date header"))?;

    let payload_hash = headers
        .iter()
        .find(|h| h.field.equiv("x-amz-content-sha256"))
        .map(|h| h.value.as_str().trim())
        .unwrap_or("UNSIGNED-PAYLOAD");

    let canonical_qs = canonical_query_string(query);
    verify_sigv4_signature(
        method,
        raw_path,
        &canonical_qs,
        headers,
        signed_headers,
        payload_hash,
        amz_date,
        date,
        region,
        service,
        expected_sk,
        signature,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_percent_decode() {
        assert_eq!(
            percent_decode("hdd-immich/%5BICLOUD%5D%20MY-DOCUMENTS/a%20b.pdf"),
            "hdd-immich/[ICLOUD] MY-DOCUMENTS/a b.pdf"
        );
        assert_eq!(percent_decode("plain/path.txt"), "plain/path.txt");
        assert_eq!(percent_decode("bad%ZZpct"), "bad%ZZpct");
    }

    #[test]
    fn test_hmac_sha256_rfc4231() {
        // Test case 2 from RFC 4231
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            hex_encode(&mac),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    fn sign_test_headers(
        method: &str,
        raw_path: &str,
        query: &str,
        ak: &str,
        sk: &str,
        host: &str,
        amz_date: &str,
        payload_hash: &str,
    ) -> Vec<Header> {
        let date = &amz_date[..8];
        let scope = format!("{date}/us-east-1/s3/aws4_request");
        let canonical_qs = canonical_query_string(query);
        let canonical_headers = format!(
            "host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
        );
        let signed_headers = "host;x-amz-content-sha256;x-amz-date";
        let canonical_request = format!(
            "{method}\n{raw_path}\n{canonical_qs}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
        );
        let sts = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            sha256_hex(canonical_request.as_bytes())
        );
        let k_date = hmac_sha256(format!("AWS4{sk}").as_bytes(), date.as_bytes());
        let k_region = hmac_sha256(&k_date, b"us-east-1");
        let k_service = hmac_sha256(&k_region, b"s3");
        let k_signing = hmac_sha256(&k_service, b"aws4_request");
        let sig = hex_encode(&hmac_sha256(&k_signing, sts.as_bytes()));
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={signed_headers}, Signature={sig}"
        );
        vec![
            Header::from_bytes("Host", host).unwrap(),
            Header::from_bytes("x-amz-content-sha256", payload_hash).unwrap(),
            Header::from_bytes("x-amz-date", amz_date).unwrap(),
            Header::from_bytes("Authorization", auth).unwrap(),
        ]
    }

    #[test]
    fn test_verify_s3_auth_sigv4() {
        let (ak, sk) = crate::config::ZilogConfig::generate_s3_credentials();
        assert!(ak.starts_with("ZLOG") && ak.len() == 20);
        assert_eq!(sk.len(), 40);

        let payload_hash = sha256_hex(b"hello");
        let headers = sign_test_headers(
            "PUT",
            "/mybucket/file.txt",
            "partNumber=1&uploadId=abc",
            &ak,
            &sk,
            "127.0.0.1:9000",
            "20261223T025417Z",
            &payload_hash,
        );

        assert!(verify_s3_auth(
            &Method::Put,
            "/mybucket/file.txt",
            "uploadId=abc&partNumber=1",
            &headers,
            &ak,
            &sk,
            "cluster-tok",
        )
        .is_ok());

        // Wrong secret key
        assert_eq!(
            verify_s3_auth(
                &Method::Put,
                "/mybucket/file.txt",
                "uploadId=abc&partNumber=1",
                &headers,
                &ak,
                "wrong-secret",
                "cluster-tok",
            ),
            Err((
                "SignatureDoesNotMatch",
                "The request signature we calculated does not match the signature you provided."
            ))
        );

        // Wrong access key
        assert_eq!(
            verify_s3_auth(
                &Method::Put,
                "/mybucket/file.txt",
                "uploadId=abc&partNumber=1",
                &headers,
                "ZLOGWRONGKEY00000000",
                &sk,
                "cluster-tok",
            ),
            Err((
                "InvalidAccessKeyId",
                "The AWS Access Key Id you provided does not exist in our records."
            ))
        );

        // Missing Authorization header
        assert_eq!(
            verify_s3_auth(&Method::Get, "/", "", &[], &ak, &sk, "cluster-tok"),
            Err(("AccessDenied", "Missing Authorization header"))
        );

        // Internal cluster token bypass
        let tok_headers = vec![Header::from_bytes("X-Zilog-Token", "cluster-tok").unwrap()];
        assert!(verify_s3_auth(&Method::Put, "/b/k", "", &tok_headers, &ak, &sk, "cluster-tok").is_ok());
    }
}
