use crate::error::{Result, ZilogError};
use serde::{Deserialize, Serialize};
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static CANCEL_REQUESTED: AtomicBool = AtomicBool::new(false);

#[cfg(unix)]
extern "C" fn handle_cancel_signal(_sig: libc::c_int) {
    CANCEL_REQUESTED.store(true, Ordering::SeqCst);
}

/// Installs graceful SIGINT/SIGTERM handlers that set an atomic cancel flag instead of
/// terminating the process mid-relocation or mid-metadata-save.
pub fn install_cancel_handler() {
    #[cfg(unix)]
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = handle_cancel_signal as *const () as usize;
        libc::sigemptyset(&mut sa.sa_mask);
        sa.sa_flags = libc::SA_RESTART;
        libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
    }
}

pub fn clear_cancel() {
    CANCEL_REQUESTED.store(false, Ordering::SeqCst);
}

pub fn request_cancel() {
    CANCEL_REQUESTED.store(true, Ordering::SeqCst);
}

pub fn is_cancel_requested() -> bool {
    CANCEL_REQUESTED.load(Ordering::SeqCst)
}

/// Saves a lightweight snapshot of the master metadata (`zilog-fs.meta`) before risky
/// operations like `rebalance`, keeping at most the 10 newest snapshots.
pub fn backup_metadata_snapshot(config_path: &Path, label: &str) -> Result<Option<PathBuf>> {
    let meta_path = crate::metadata::ClusterMetadata::master_meta_path(config_path);
    if !meta_path.exists() {
        return Ok(None);
    }
    let dir = jobs_dir(config_path).join("backups");
    fs::create_dir_all(&dir)?;
    let ts = now_epoch();
    let dest = dir.join(format!("{label}-{ts}.meta"));
    let tmp = dest.with_extension("meta.tmp");
    fs::copy(&meta_path, &tmp)?;
    fs::rename(&tmp, &dest)?;

    // Also snapshot the WAL/edits log if present so restoring recovers recent uncheckpointed writes.
    let edits_path = crate::metadata::ClusterMetadata::edits_path(config_path);
    if edits_path.exists() {
        let dest_edits = dir.join(format!("{label}-{ts}.meta.edits"));
        let tmp_edits = dir.join(format!("{label}-{ts}.meta.edits.tmp"));
        if fs::copy(&edits_path, &tmp_edits).is_ok() {
            let _ = fs::rename(&tmp_edits, &dest_edits);
        }
    }

    // Prune older snapshots beyond the 10 most recent.
    if let Ok(entries) = fs::read_dir(&dir) {
        let mut files: Vec<(std::time::SystemTime, PathBuf)> = entries
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|x| x.to_str()) == Some("meta"))
            .map(|p| {
                let m = fs::metadata(&p)
                    .and_then(|md| md.modified())
                    .unwrap_or(SystemTime::UNIX_EPOCH);
                (m, p)
            })
            .collect();
        files.sort_by(|a, b| b.0.cmp(&a.0));
        for (_, old) in files.into_iter().skip(10) {
            let old_edits = old.with_extension("meta.edits");
            let _ = fs::remove_file(old_edits);
            let _ = fs::remove_file(old);
        }
    }
    Ok(Some(dest))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum JobState {
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl std::fmt::Display for JobState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JobState::Running => write!(f, "running"),
            JobState::Completed => write!(f, "completed"),
            JobState::Failed => write!(f, "failed"),
            JobState::Cancelled => write!(f, "cancelled"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobRecord {
    pub id: String,
    pub kind: String,
    pub pid: Option<u32>,
    pub state: JobState,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub summary: Option<String>,
    pub error: Option<String>,
    pub log_path: PathBuf,
}

fn now_epoch() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub fn jobs_dir(config_path: &Path) -> PathBuf {
    let parent = config_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    parent.join("jobs")
}

pub fn job_json_path(config_path: &Path, id: &str) -> PathBuf {
    jobs_dir(config_path).join(format!("{id}.json"))
}

pub fn job_log_path(config_path: &Path, id: &str) -> PathBuf {
    crate::fs::peer::resolve_log_dir(config_path)
        .join("jobs")
        .join(format!("{id}.log"))
}

pub fn generate_job_id(prefix: &str) -> String {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos() & 0xffff)
        .unwrap_or(0);
    format!("{prefix}-{ts}-{nanos:04x}")
}

pub fn is_pid_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        if pid == 0 {
            return false;
        }
        unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        false
    }
}

pub fn save_job(config_path: &Path, rec: &JobRecord) -> Result<()> {
    let dir = jobs_dir(config_path);
    fs::create_dir_all(&dir)?;
    let path = job_json_path(config_path, &rec.id);
    let tmp = path.with_extension("json.tmp");
    let data = serde_json::to_vec_pretty(rec)?;
    fs::write(&tmp, data)?;
    fs::rename(&tmp, &path)?;
    Ok(())
}

pub fn load_job(config_path: &Path, id: &str) -> Result<JobRecord> {
    let path = job_json_path(config_path, id);
    if !path.exists() {
        return Err(ZilogError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("job '{id}' not found"),
        )));
    }
    let data = fs::read(&path)?;
    let mut rec: JobRecord = serde_json::from_slice(&data)?;
    if rec.state == JobState::Running
        && let Some(pid) = rec.pid
        && !is_pid_alive(pid)
    {
        rec.state = JobState::Failed;
        rec.finished_at = Some(now_epoch());
        if rec.error.is_none() {
            rec.error = Some("process exited unexpectedly (check log)".to_string());
        }
        let _ = save_job(config_path, &rec);
    }
    Ok(rec)
}

pub fn has_running_job_of_kind(config_path: &Path, kind: &str) -> bool {
    list_jobs(config_path)
        .map(|jobs| {
            jobs.iter()
                .any(|j| j.state == JobState::Running && j.kind == kind)
        })
        .unwrap_or(false)
}

pub fn list_jobs(config_path: &Path) -> Result<Vec<JobRecord>> {
    let dir = jobs_dir(config_path);
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for entry in fs::read_dir(&dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        if let Ok(rec) = load_job(config_path, stem) {
            out.push(rec);
        }
    }
    out.sort_by(|a, b| b.started_at.cmp(&a.started_at).then_with(|| b.id.cmp(&a.id)));
    Ok(out)
}

pub fn mark_completed(config_path: &Path, id: &str, summary: String) {
    if let Ok(mut rec) = load_job(config_path, id) {
        rec.state = JobState::Completed;
        rec.finished_at = Some(now_epoch());
        rec.summary = Some(summary);
        rec.error = None;
        let _ = save_job(config_path, &rec);
    }
}

pub fn mark_failed(config_path: &Path, id: &str, err: String) {
    if let Ok(mut rec) = load_job(config_path, id) {
        if rec.state != JobState::Cancelled {
            rec.state = JobState::Failed;
        }
        rec.finished_at = Some(now_epoch());
        rec.error = Some(err);
        let _ = save_job(config_path, &rec);
    }
}

pub fn mark_cancelled(config_path: &Path, id: &str, summary: String) {
    if let Ok(mut rec) = load_job(config_path, id) {
        rec.state = JobState::Cancelled;
        rec.finished_at = Some(now_epoch());
        rec.summary = Some(summary);
        rec.error = None;
        let _ = save_job(config_path, &rec);
    }
}

pub fn cancel_job(config_path: &Path, id: &str) -> Result<JobRecord> {
    let mut rec = load_job(config_path, id)?;
    if rec.state != JobState::Running {
        return Ok(rec);
    }
    if let Some(pid) = rec.pid
        && is_pid_alive(pid)
    {
        #[cfg(unix)]
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGINT);
        }
    }
    rec.state = JobState::Cancelled;
    rec.finished_at = Some(now_epoch());
    save_job(config_path, &rec)?;
    Ok(rec)
}

/// Spawns the current `zilog-fs` binary detached in the background for a long-running job,
/// returning immediately with the persisted `JobRecord`.
pub fn spawn_detached_job(
    config_path: &Path,
    kind: &str,
    prefix: &str,
    sub_args: &[String],
) -> Result<JobRecord> {
    let dir = jobs_dir(config_path);
    fs::create_dir_all(&dir)?;

    let id = generate_job_id(prefix);
    let log_path = job_log_path(config_path, &id);
    if let Some(log_parent) = log_path.parent() {
        fs::create_dir_all(log_parent)?;
    }
    let log_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)?;
    let log_err = log_file.try_clone()?;

    let mut rec = JobRecord {
        id: id.clone(),
        kind: kind.to_string(),
        pid: None,
        state: JobState::Running,
        started_at: now_epoch(),
        finished_at: None,
        summary: None,
        error: None,
        log_path: log_path.clone(),
    };
    save_job(config_path, &rec)?;

    let exe = std::env::current_exe()?;
    let abs_cfg = fs::canonicalize(config_path).unwrap_or_else(|_| config_path.to_path_buf());

    let mut cmd = Command::new(exe);
    cmd.arg("--config")
        .arg(&abs_cfg)
        .args(sub_args)
        .arg("--job-id")
        .arg(&id)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_err));

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }
    }

    let child = cmd.spawn().map_err(|e| {
        rec.state = JobState::Failed;
        rec.finished_at = Some(now_epoch());
        rec.error = Some(format!("failed to spawn job: {e}"));
        let _ = save_job(config_path, &rec);
        ZilogError::Io(e)
    })?;

    rec.pid = Some(child.id());
    save_job(config_path, &rec)?;
    Ok(rec)
}

pub fn print_started(rec: &JobRecord) {
    println!(
        "Started {} job: {} (pid {})",
        rec.kind,
        rec.id,
        rec.pid.map(|p| p.to_string()).unwrap_or_else(|| "?".into())
    );
    println!("  Log:    {}", rec.log_path.display());
    println!("  Status: zilog-fs job status {}", rec.id);
    println!("  Cancel: zilog-fs job cancel {}", rec.id);
}

pub fn read_log_tail(log_path: &Path, lines: usize) -> Vec<String> {
    let Ok(content) = fs::read_to_string(log_path) else {
        return Vec::new();
    };
    let all: Vec<&str> = content.lines().collect();
    let start = all.len().saturating_sub(lines);
    all[start..].iter().map(|s| (*s).to_string()).collect()
}

pub fn format_elapsed(started_at: u64, finished_at: Option<u64>) -> String {
    let end = finished_at.unwrap_or_else(now_epoch);
    let secs = end.saturating_sub(started_at);
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m{}s", secs / 60, secs % 60)
    } else {
        format!("{}h{}m", secs / 3600, (secs % 3600) / 60)
    }
}
