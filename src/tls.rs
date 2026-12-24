use crate::config::ZilogConfig;
use crate::error::{Result, ZilogError};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs1KeyDer, PrivatePkcs8KeyDer, PrivateSec1KeyDer};
use rustls::ServerConfig;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::Duration;
use tiny_http::Server;

pub const DEFAULT_TLS_CERT: &str = "/etc/ssl/zilog/zilog.cer";
pub const DEFAULT_TLS_KEY: &str = "/etc/ssl/zilog/zilog.key";

/// Serializable TLS certificate + private key bundle distributed from master to workers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TlsBundle {
    pub cert_pem: String,
    pub key_pem: String,
    pub fingerprint: String,
}

/// Live-reloadable TLS server configuration shared across listener threads.
#[derive(Clone)]
pub struct LiveTlsConfig {
    inner: Arc<RwLock<Arc<ServerConfig>>>,
}

impl LiveTlsConfig {
    pub fn new(cfg: Arc<ServerConfig>) -> Self {
        Self {
            inner: Arc::new(RwLock::new(cfg)),
        }
    }

    pub fn new_from_files(cert_path: &Path, key_path: &Path) -> Result<Self> {
        let cert_pem = fs::read(cert_path)?;
        let key_pem = fs::read(key_path)?;
        let cfg = build_server_config(&cert_pem, &key_pem)?;
        Ok(Self::new(cfg))
    }

    pub fn current(&self) -> Arc<ServerConfig> {
        self.inner.read().unwrap().clone()
    }

    pub fn reload_from_bundle(&self, bundle: &TlsBundle) -> Result<()> {
        let cfg = build_server_config(bundle.cert_pem.as_bytes(), bundle.key_pem.as_bytes())?;
        *self.inner.write().unwrap() = cfg;
        Ok(())
    }

    pub fn reload_from_files(&self, cert_path: &Path, key_path: &Path) -> Result<String> {
        let bundle = load_tls_bundle(cert_path, key_path)?;
        self.reload_from_bundle(&bundle)?;
        Ok(bundle.fingerprint)
    }
}

/// Returns a human-readable lowercase hex SHA-256 fingerprint of a certificate PEM payload.
pub fn cert_fingerprint_sha256(cert_pem: &[u8]) -> String {
    let digest = Sha256::digest(cert_pem);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Loads a `TlsBundle` from disk.
pub fn load_tls_bundle(cert_path: &Path, key_path: &Path) -> Result<TlsBundle> {
    let cert_pem = fs::read_to_string(cert_path)?;
    let key_pem = fs::read_to_string(key_path)?;
    // Validate that the PEM pair can build a rustls ServerConfig before returning.
    let _ = build_server_config(cert_pem.as_bytes(), key_pem.as_bytes())?;
    let fingerprint = cert_fingerprint_sha256(cert_pem.as_bytes());
    Ok(TlsBundle {
        cert_pem,
        key_pem,
        fingerprint,
    })
}

/// Writes cert (`0644`) and key (`0600`) atomically, creating parent directories if needed.
pub fn write_tls_files_atomic(
    cert_path: &Path,
    key_path: &Path,
    cert_pem: &str,
    key_pem: &str,
) -> Result<()> {
    if let Some(parent) = cert_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    if let Some(parent) = key_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }

    let cert_tmp = cert_path.with_extension("cer.tmp");
    let key_tmp = key_path.with_extension("key.tmp");
    fs::write(&cert_tmp, cert_pem)?;
    fs::write(&key_tmp, key_pem)?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&cert_tmp, fs::Permissions::from_mode(0o644));
        let _ = fs::set_permissions(&key_tmp, fs::Permissions::from_mode(0o600));
    }

    fs::rename(&key_tmp, key_path)?;
    fs::rename(&cert_tmp, cert_path)?;
    Ok(())
}

/// Generates a self-signed RSA-2048 X.509 certificate using `openssl` and writes it atomically.
pub fn generate_self_signed_cert(
    cert_path: &Path,
    key_path: &Path,
    cn: &str,
    san: &str,
    days: u32,
) -> Result<TlsBundle> {
    if let Some(parent) = cert_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    if let Some(parent) = key_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }

    let pid = std::process::id();
    let cert_tmp = cert_path.with_extension(format!("cer.{pid}.tmp"));
    let key_tmp = key_path.with_extension(format!("key.{pid}.tmp"));

    let subj = format!("/CN={cn}");
    let days_str = days.max(1).to_string();
    let mut cmd = Command::new("openssl");
    cmd.args([
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-sha256",
        "-days",
        &days_str,
        "-keyout",
    ])
    .arg(&key_tmp)
    .arg("-out")
    .arg(&cert_tmp)
    .args(["-subj", &subj]);

    if !san.trim().is_empty() {
        cmd.args(["-addext", &format!("subjectAltName={}", san.trim())]);
    }

    let output = cmd.output().map_err(|e| {
        ZilogError::RemoteError(format!("Failed to execute openssl to generate TLS cert: {e}"))
    })?;
    if !output.status.success() {
        let _ = fs::remove_file(&cert_tmp);
        let _ = fs::remove_file(&key_tmp);
        return Err(ZilogError::RemoteError(format!(
            "openssl failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }

    let cert_pem = fs::read_to_string(&cert_tmp)?;
    let key_pem = fs::read_to_string(&key_tmp)?;
    let _ = fs::remove_file(&cert_tmp);
    let _ = fs::remove_file(&key_tmp);

    // Validate before committing into target paths.
    let _ = build_server_config(cert_pem.as_bytes(), key_pem.as_bytes())?;
    write_tls_files_atomic(cert_path, key_path, &cert_pem, &key_pem)?;

    Ok(TlsBundle {
        fingerprint: cert_fingerprint_sha256(cert_pem.as_bytes()),
        cert_pem,
        key_pem,
    })
}

/// Builds a `rustls::ServerConfig` from PEM-encoded certificate chain and private key bytes.
pub fn build_server_config(cert_pem: &[u8], key_pem: &[u8]) -> Result<Arc<ServerConfig>> {
    let certs = load_certs_from_pem(cert_pem)?;
    if certs.is_empty() {
        return Err(ZilogError::InvalidPath(
            "No CERTIFICATE blocks found in tls_cert".to_string(),
        ));
    }
    let key = load_private_key_from_pem(key_pem)?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| ZilogError::RemoteError(format!("TLS protocol error: {e}")))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| ZilogError::RemoteError(format!("Invalid TLS certificate/key: {e}")))?;
    Ok(Arc::new(cfg))
}

fn parse_pem_blocks(pem: &[u8]) -> Vec<(String, Vec<u8>)> {
    let text = String::from_utf8_lossy(pem);
    let mut blocks = Vec::new();
    let mut label: Option<String> = None;
    let mut b64 = String::new();

    for line in text.lines() {
        let t = line.trim();
        if let Some(rest) = t.strip_prefix("-----BEGIN ")
            && let Some(lbl) = rest.strip_suffix("-----")
        {
            label = Some(lbl.trim().to_string());
            b64.clear();
        } else if let Some(rest) = t.strip_prefix("-----END ")
            && let Some(end_lbl) = rest.strip_suffix("-----")
        {
            if let Some(ref cur) = label
                && cur == end_lbl.trim()
                && let Ok(der) = base64_decode(&b64)
            {
                blocks.push((cur.clone(), der));
            }
            label = None;
            b64.clear();
        } else if label.is_some() {
            b64.push_str(t);
        }
    }
    blocks
}

pub fn load_certs_from_pem(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    let mut out = Vec::new();
    for (lbl, der) in parse_pem_blocks(pem) {
        if lbl == "CERTIFICATE" {
            out.push(CertificateDer::from(der));
        }
    }
    Ok(out)
}

pub fn load_private_key_from_pem(pem: &[u8]) -> Result<PrivateKeyDer<'static>> {
    for (lbl, der) in parse_pem_blocks(pem) {
        match lbl.as_str() {
            "PRIVATE KEY" => {
                return Ok(PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(der)));
            }
            "RSA PRIVATE KEY" => {
                return Ok(PrivateKeyDer::Pkcs1(PrivatePkcs1KeyDer::from(der)));
            }
            "EC PRIVATE KEY" => {
                return Ok(PrivateKeyDer::Sec1(PrivateSec1KeyDer::from(der)));
            }
            _ => {}
        }
    }
    Err(ZilogError::InvalidPath(
        "No supported PRIVATE KEY block found in tls_key".to_string(),
    ))
}

fn base64_decode(input: &str) -> std::result::Result<Vec<u8>, &'static str> {
    fn val(b: u8) -> std::result::Result<u8, &'static str> {
        match b {
            b'A'..=b'Z' => Ok(b - b'A'),
            b'a'..=b'z' => Ok(b - b'a' + 26),
            b'0'..=b'9' => Ok(b - b'0' + 52),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err("invalid base64 char"),
        }
    }
    let clean: Vec<u8> = input
        .bytes()
        .filter(|b| !b.is_ascii_whitespace())
        .collect();
    if clean.len() % 4 != 0 {
        return Err("invalid base64 length");
    }
    let mut out = Vec::with_capacity(clean.len() / 4 * 3);
    for chunk in clean.chunks_exact(4) {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        out.push((a << 2) | (b >> 4));
        if chunk[2] != b'=' {
            let c = val(chunk[2])?;
            out.push((b << 4) | (c >> 2));
            if chunk[3] != b'=' {
                let d = val(chunk[3])?;
                out.push((c << 6) | d);
            }
        }
    }
    Ok(out)
}

/// Binds a `tiny_http::Server` on `listen`. If both `tls_cert` and `tls_key` are configured
/// and exist on disk, terminates TLS with `rustls` on `listen` and forwards traffic over a
/// local loopback socket so certificates can be hot-reloaded without restarting the server.
pub fn bind_with_optional_tls(
    listen: &str,
    tls_cert: Option<&Path>,
    tls_key: Option<&Path>,
    service_label: &str,
) -> Result<(Server, Option<LiveTlsConfig>, &'static str)> {
    if let (Some(cert_path), Some(key_path)) = (tls_cert, tls_key)
        && cert_path.exists()
        && key_path.exists()
    {
        let live_tls = LiveTlsConfig::new_from_files(cert_path, key_path)?;
        let backend_server = Server::http("127.0.0.1:0").map_err(|e| {
            ZilogError::RemoteError(format!(
                "Failed to bind internal loopback backend for {service_label}: {e}"
            ))
        })?;
        let backend_addr = backend_server.server_addr().to_string();
        let listener = TcpListener::bind(listen).map_err(|e| {
            ZilogError::RemoteError(format!(
                "Failed to bind TLS listener for {service_label} on {listen}: {e}"
            ))
        })?;
        let acceptor_tls = live_tls.clone();
        thread::spawn(move || {
            for incoming in listener.incoming() {
                let Ok(client_tcp) = incoming else {
                    continue;
                };
                let cfg = acceptor_tls.current();
                let backend = backend_addr.clone();
                thread::spawn(move || {
                    let _ = handle_tls_connection(client_tcp, &backend, cfg);
                });
            }
        });
        return Ok((backend_server, Some(live_tls), "https"));
    }

    let server = Server::http(listen).map_err(|e| {
        ZilogError::RemoteError(format!("Failed to bind {service_label} on {listen}: {e}"))
    })?;
    Ok((server, None, "http"))
}

fn handle_tls_connection(
    mut client_tcp: TcpStream,
    backend_addr: &str,
    cfg: Arc<ServerConfig>,
) -> io::Result<()> {
    let _ = client_tcp.set_nodelay(true);
    let _ = client_tcp.set_read_timeout(Some(Duration::from_secs(60)));
    let _ = client_tcp.set_write_timeout(Some(Duration::from_secs(60)));

    let mut tls_conn =
        rustls::ServerConnection::new(cfg).map_err(|e| io::Error::other(e.to_string()))?;
    tls_conn.complete_io(&mut client_tcp)?;

    let mut backend_tcp = TcpStream::connect(backend_addr)?;
    let _ = backend_tcp.set_nodelay(true);
    let _ = backend_tcp.set_read_timeout(Some(Duration::from_secs(60)));
    let _ = backend_tcp.set_write_timeout(Some(Duration::from_secs(60)));

    // Relay TLS client <-> plaintext loopback backend using rustls StreamOwned-like manual loop
    // so both directions stay non-deadlocking.
    client_tcp.set_nonblocking(true)?;
    backend_tcp.set_nonblocking(true)?;

    let mut plain_buf = [0u8; 32 * 1024];
    let mut from_backend = [0u8; 32 * 1024];
    let mut client_eof = false;
    let mut backend_eof = false;

    loop {
        let mut progressed = false;

        if !client_eof {
            match tls_conn.read_tls(&mut client_tcp) {
                Ok(0) => {
                    client_eof = true;
                    progressed = true;
                }
                Ok(_) => {
                    progressed = true;
                    let _ = tls_conn.process_new_packets();
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(_) => break,
            }
        }

        loop {
            match io::Read::read(&mut tls_conn.reader(), &mut plain_buf) {
                Ok(0) => break,
                Ok(n) => {
                    progressed = true;
                    write_all_blocking(&mut backend_tcp, &plain_buf[..n])?;
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(_) => {
                    client_eof = true;
                    break;
                }
            }
        }

        if !backend_eof {
            match io::Read::read(&mut backend_tcp, &mut from_backend) {
                Ok(0) => {
                    backend_eof = true;
                    tls_conn.send_close_notify();
                    progressed = true;
                }
                Ok(n) => {
                    progressed = true;
                    write_all_blocking(&mut tls_conn.writer(), &from_backend[..n])?;
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(_) => {
                    backend_eof = true;
                    tls_conn.send_close_notify();
                }
            }
        }

        if tls_conn.wants_write() {
            match tls_conn.write_tls(&mut client_tcp) {
                Ok(0) => {}
                Ok(_) => progressed = true,
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(_) => break,
            }
        }

        if (client_eof || backend_eof) && !tls_conn.wants_write() {
            break;
        }
        if !progressed {
            thread::sleep(Duration::from_millis(1));
        }
    }

    Ok(())
}

fn write_all_blocking(writer: &mut impl io::Write, mut data: &[u8]) -> io::Result<()> {
    while !data.is_empty() {
        match writer.write(data) {
            Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero)),
            Ok(n) => data = &data[n..],
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(1));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Extracts the base URL (`http://host:port`) from a disk endpoint (`http://host:port/disks/<id>`).
pub fn worker_base_url(disk_endpoint: &str) -> String {
    let ep = disk_endpoint.trim_end_matches('/');
    if let Some((base, _)) = ep.split_once("/disks/") {
        base.to_string()
    } else {
        ep.to_string()
    }
}

/// Pushes a TLS bundle from master to all unique active remote workers.
pub fn distribute_tls_to_workers(
    cfg: &ZilogConfig,
    bundle: &TlsBundle,
) -> Vec<(String, std::result::Result<String, String>)> {
    let mut bases = BTreeSet::new();
    for disk in cfg.active_disks() {
        if let Some(ep) = disk.endpoint() {
            bases.insert(worker_base_url(ep));
        }
    }

    let payload = serde_json::to_string(bundle).unwrap_or_default();
    let agent = ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(5))
        .timeout(Duration::from_secs(15))
        .build();

    let mut results = Vec::new();
    for base in bases {
        let url = format!("{base}/internal/tls");
        let mut req = agent.post(&url).set("Content-Type", "application/json");
        if !cfg.cluster_token.is_empty() {
            req = req.set("X-Zilog-Token", &cfg.cluster_token);
        }
        match req.send_string(&payload) {
            Ok(resp) => {
                let body = resp.into_string().unwrap_or_else(|_| "OK".to_string());
                results.push((base, Ok(body)));
            }
            Err(e) => results.push((base, Err(e.to_string()))),
        }
    }
    results
}

/// Pulls the master's current TLS bundle via `GET {master_url}/cluster/tls`.
pub fn pull_tls_from_master(
    master_url: &str,
    token: Option<&str>,
) -> Result<Option<TlsBundle>> {
    let url = format!("{}/cluster/tls", master_url.trim_end_matches('/'));
    let mut req = ureq::get(&url).timeout(Duration::from_secs(10));
    if let Some(tok) = token
        && !tok.is_empty()
    {
        req = req.set("X-Zilog-Token", tok);
    }
    match req.call() {
        Ok(resp) => {
            let body = resp
                .into_string()
                .map_err(|e| ZilogError::RemoteError(e.to_string()))?;
            let bundle: TlsBundle = serde_json::from_str(&body)
                .map_err(|e| ZilogError::RemoteError(format!("Bad TLS bundle JSON: {e}")))?;
            Ok(Some(bundle))
        }
        Err(ureq::Error::Status(404, _)) => Ok(None),
        Err(e) => Err(ZilogError::RemoteError(format!("{url}: {e}"))),
    }
}

/// Resolves the effective `(cert_path, key_path)` using configured values or defaults.
pub fn resolve_tls_paths(cert: Option<&Path>, key: Option<&Path>) -> (PathBuf, PathBuf) {
    (
        cert.map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from(DEFAULT_TLS_CERT)),
        key.map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from(DEFAULT_TLS_KEY)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_base64_decode() {
        assert_eq!(base64_decode("aGVsbG8=").unwrap(), b"hello");
        assert_eq!(base64_decode("emlsb2ctZnM=").unwrap(), b"zilog-fs");
    }

    #[test]
    fn test_generate_load_and_reload_self_signed_cert() {
        let tmp = TempDir::new().unwrap();
        let cert_path = tmp.path().join("zilog.cer");
        let key_path = tmp.path().join("zilog.key");

        let b1 = generate_self_signed_cert(
            &cert_path,
            &key_path,
            "zilog-test",
            "DNS:localhost,IP:127.0.0.1",
            30,
        )
        .unwrap();
        assert!(cert_path.exists());
        assert!(key_path.exists());
        assert_eq!(b1.fingerprint.len(), 64);

        let loaded = load_tls_bundle(&cert_path, &key_path).unwrap();
        assert_eq!(loaded.fingerprint, b1.fingerprint);

        let live = LiveTlsConfig::new_from_files(&cert_path, &key_path).unwrap();
        let b2 = generate_self_signed_cert(
            &cert_path,
            &key_path,
            "zilog-test-rotated",
            "DNS:localhost,IP:127.0.0.1",
            30,
        )
        .unwrap();
        assert_ne!(b1.fingerprint, b2.fingerprint);
        live.reload_from_bundle(&b2).unwrap();
    }

    #[test]
    fn test_worker_base_url() {
        assert_eq!(
            worker_base_url("http://192.168.100.179:7001/disks/d-68f2e3af"),
            "http://192.168.100.179:7001"
        );
        assert_eq!(
            worker_base_url("http://192.168.100.179:7001/"),
            "http://192.168.100.179:7001"
        );
    }
}
