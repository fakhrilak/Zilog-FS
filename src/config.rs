use crate::error::{Result, ZilogError};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

/// Operational state of a disk in the zilog-FS pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiskState {
    Active,
    Decommissioned,
}

/// Configuration for a single backing disk (local directory or remote worker URL).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskConfig {
    pub id: String,
    pub path: PathBuf,
    pub state: DiskState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl DiskConfig {
    /// Returns the remote worker HTTP endpoint if this disk is a remote worker.
    pub fn endpoint(&self) -> Option<&str> {
        let s = self.path.to_str()?;
        if s.starts_with("http://") || s.starts_with("https://") {
            Some(s.trim_end_matches('/'))
        } else {
            None
        }
    }

    pub fn is_remote(&self) -> bool {
        self.endpoint().is_some()
    }

    /// Returns a host identifier for anti-affinity placement:
    /// `"local"` for local paths, or the hostname/IP for remote worker URLs.
    pub fn host_key(&self) -> String {
        if let Some(ep) = self.endpoint() {
            let without_scheme = ep
                .trim_start_matches("http://")
                .trim_start_matches("https://");
            let authority = without_scheme.split('/').next().unwrap_or("");
            if let Some((host, _port)) = authority.rsplit_once(':') {
                return host.to_string();
            }
            return authority.to_string();
        }
        "local".to_string()
    }
}

/// Top-level zilog-FS configuration persisted as TOML.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZilogConfig {
    pub replication_factor: usize,
    pub min_replication: usize,
    #[serde(default = "default_block_size")]
    pub block_size: usize,
    #[serde(default = "default_batch_size_mb")]
    pub batch_size_mb: usize,
    #[serde(default = "default_offline_grace_secs")]
    pub offline_grace_secs: u64,
    #[serde(default)]
    pub cluster_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub s3_access_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub s3_secret_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_cert: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_key: Option<PathBuf>,
    #[serde(default)]
    pub peers: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub revoked_hosts: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vip: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vip_interface: Option<String>,
    #[serde(default = "default_vip_priority")]
    pub vip_priority: u32,
    /// Optional staging/temp directory for NFSv3 uploads (defaults to system `TMPDIR`/`/tmp`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tmp_dir: Option<String>,
    /// Optional directory for execution logs (`zilog-fs.sync.YYYY-MM-DD.log`, `zilog-fs.link.YYYY-MM-DD.log`).
    /// Defaults to `/var/log/zilog-fs` for configs under `/etc/zilog-fs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_dir: Option<String>,
    /// Number of days to retain daily rotated log files (default: 3).
    #[serde(default = "default_log_retention_days")]
    pub log_retention_days: u64,
    /// Optional Reed-Solomon Erasure Coding data shard count (0 disables EC, e.g. 2 for EC 2+1).
    #[serde(default)]
    pub ec_data_shards: usize,
    /// Optional Reed-Solomon Erasure Coding parity shard count (0 disables EC, e.g. 1 for EC 2+1).
    #[serde(default)]
    pub ec_parity_shards: usize,
    /// Minimum chunk/file size in MiB eligible for EC encoding (smaller files use replication).
    #[serde(default = "default_ec_min_size_mb")]
    pub ec_min_size_mb: usize,
    /// When true, prefer disks with the largest remaining free space (adjusted for in-flight
    /// `extra_load`) instead of purely lowest block count. Useful for mixed-size disks
    /// (e.g. 500GB + 2TB + 3TB) so smaller disks do not fill up prematurely.
    #[serde(default)]
    pub balance_by_free_space: bool,
    /// Optional global RAM cap (in MiB) for in-flight NFSv3 direct-streaming write buffers
    /// (default: 512 MiB; env `ZILOG_NFS_MAX_STREAM_RAM_MB` overrides when set).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nfs_max_stream_ram_mb: Option<usize>,
    /// Optional max concurrent NFSv3 background chunk/file flushes to worker disks
    /// (default: 3; env `ZILOG_NFS_MAX_CONCURRENT_FLUSHES` overrides when set).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nfs_max_concurrent_flushes: Option<usize>,
    /// Optional idle debounce delay (in seconds) before flushing an open NFSv3 write stream
    /// when no further WRITE RPCs arrive (default: 15s; env `ZILOG_NFS_FLUSH_IDLE_SECS` overrides
    /// when set). `rename()` still flushes promptly in 100 ms. Live-reloaded from `zilog-fs.toml`
    /// without needing a rebuild or restart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nfs_flush_idle_secs: Option<u64>,
    /// Optional bandwidth throttle (in MiB/s) for online `zilog-fs rebalance` replica moves
    /// (default: 0 = unlimited; `--max-mb-per-sec` or env `ZILOG_REBALANCE_MAX_MB_PER_SEC`
    /// overrides when set). Live-reloaded from `zilog-fs.toml` during rebalance without restart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rebalance_max_mb_per_sec: Option<u64>,
    #[serde(default)]
    pub disks: Vec<DiskConfig>,
}

fn default_vip_priority() -> u32 {
    100
}

fn default_block_size() -> usize {
    4096
}

fn default_batch_size_mb() -> usize {
    128
}

fn default_offline_grace_secs() -> u64 {
    300
}

fn default_log_retention_days() -> u64 {
    3
}

fn default_ec_min_size_mb() -> usize {
    4
}

impl ZilogConfig {
    fn random_bytes(out: &mut [u8]) {
        if let Ok(mut f) = fs::File::open("/dev/urandom") {
            use std::io::Read;
            if f.read_exact(out).is_ok() {
                return;
            }
        }
        let mut seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(1);
        for chunk in out.chunks_mut(16) {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let bytes = seed.to_le_bytes();
            let n = chunk.len();
            chunk.copy_from_slice(&bytes[..n]);
        }
    }

    fn random_chars(len: usize, charset: &[u8]) -> String {
        let mut buf = vec![0u8; len];
        Self::random_bytes(&mut buf);
        buf.into_iter()
            .map(|b| charset[(b as usize) % charset.len()] as char)
            .collect()
    }

    /// Generates a random 32-character hex cluster join token.
    pub fn generate_token() -> String {
        let mut buf = [0u8; 16];
        Self::random_bytes(&mut buf);
        let mut hex = String::with_capacity(32);
        for b in buf {
            use std::fmt::Write;
            let _ = write!(&mut hex, "{:02x}", b);
        }
        hex
    }

    /// Generates a random AWS-style S3 access key ID (20 chars: `ZLOG` + 16 uppercase alphanumeric).
    pub fn generate_s3_access_key() -> String {
        const ALNUM_UPPER: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        format!("ZLOG{}", Self::random_chars(16, ALNUM_UPPER))
    }

    /// Generates a random AWS-style S3 secret access key (40 alphanumeric chars).
    pub fn generate_s3_secret_key() -> String {
        const ALNUM: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        Self::random_chars(40, ALNUM)
    }

    /// Generates a new `(access_key, secret_key)` pair for the S3 gateway.
    pub fn generate_s3_credentials() -> (String, String) {
        (Self::generate_s3_access_key(), Self::generate_s3_secret_key())
    }

    /// Creates and validates a new configuration.
    pub fn new(
        replication_factor: usize,
        min_replication: usize,
        disks: Vec<DiskConfig>,
    ) -> Result<Self> {
        let cfg = Self {
            replication_factor,
            min_replication,
            block_size: default_block_size(),
            batch_size_mb: default_batch_size_mb(),
            offline_grace_secs: default_offline_grace_secs(),
            cluster_token: Self::generate_token(),
            s3_access_key: None,
            s3_secret_key: None,
            tls_cert: None,
            tls_key: None,
            peers: Vec::new(),
            revoked_hosts: Vec::new(),
            vip: None,
            vip_interface: None,
            vip_priority: default_vip_priority(),
            tmp_dir: None,
            log_dir: None,
            log_retention_days: default_log_retention_days(),
            ec_data_shards: 0,
            ec_parity_shards: 0,
            ec_min_size_mb: default_ec_min_size_mb(),
            balance_by_free_space: false,
            nfs_max_stream_ram_mb: None,
            nfs_max_concurrent_flushes: None,
            nfs_flush_idle_secs: None,
            rebalance_max_mb_per_sec: None,
            disks,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Returns true if `host_or_ip` was evicted/revoked from the cluster.
    pub fn is_host_revoked(&self, host_or_ip: &str) -> bool {
        let h = host_or_ip.trim();
        !h.is_empty() && self.revoked_hosts.iter().any(|r| r == h)
    }

    /// Loads configuration from a TOML file and validates it.
    pub fn load(path: &Path) -> Result<Self> {
        let content = fs::read_to_string(path)?;
        let cfg: Self = toml::from_str(&content)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Saves configuration atomically to a TOML file.
    pub fn save(&self, path: &Path) -> Result<()> {
        self.validate()?;
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let serialized = toml::to_string_pretty(self)?;
        let tmp_path = path.with_extension("toml.tmp");
        fs::write(&tmp_path, serialized)?;
        fs::rename(&tmp_path, path)?;
        Ok(())
    }

    /// Validates replication invariants and disk uniqueness.
    pub fn validate(&self) -> Result<()> {
        if self.min_replication < 1 {
            return Err(ZilogError::InvalidReplication {
                requested: self.min_replication,
                min: 1,
            });
        }
        if self.replication_factor < self.min_replication {
            return Err(ZilogError::InvalidReplication {
                requested: self.replication_factor,
                min: self.min_replication,
            });
        }
        if self.block_size < 512 {
            return Err(ZilogError::InvalidPath(format!(
                "block_size {} must be at least 512 bytes",
                self.block_size
            )));
        }
        if self.batch_size_mb < 1 {
            return Err(ZilogError::InvalidPath(format!(
                "batch_size_mb {} must be at least 1",
                self.batch_size_mb
            )));
        }

        let mut seen = HashSet::new();
        let mut seen_paths: Vec<(PathBuf, &str)> = Vec::new();
        for disk in &self.disks {
            if !seen.insert(disk.id.clone()) {
                return Err(ZilogError::DiskAlreadyExists(disk.id.clone()));
            }
            let norm = fs::canonicalize(&disk.path).unwrap_or_else(|_| disk.path.clone());
            if let Some((_, existing_id)) = seen_paths.iter().find(|(p, _)| *p == norm) {
                return Err(ZilogError::DiskPathAlreadyInUse {
                    path: disk.path.clone(),
                    disk_id: (*existing_id).to_string(),
                });
            }
            seen_paths.push((norm, &disk.id));
        }
        Ok(())
    }

    /// Returns all currently active disks.
    pub fn active_disks(&self) -> Vec<&DiskConfig> {
        self.disks
            .iter()
            .filter(|d| d.state == DiskState::Active)
            .collect()
    }

    /// Finds a disk index by its ID or path string.
    pub fn find_disk_index(&self, id_or_path: &str) -> Option<usize> {
        let needle_path = Path::new(id_or_path);
        self.disks
            .iter()
            .position(|d| d.id == id_or_path || d.path == needle_path)
    }

    /// Looks up a disk by ID.
    pub fn disk_by_id(&self, id: &str) -> Option<&DiskConfig> {
        self.disks.iter().find(|d| d.id == id)
    }
}
