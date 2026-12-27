use crate::error::{Result, ZilogError};
use crate::fs::io::SharedStreamWriter;
use crate::fs::ZilogFs;
use crate::metadata::ClusterMetadata;
use async_trait::async_trait;
use nfsserve::nfs::{
    fattr3, fileid3, filename3, ftype3, nfs_fh3, nfspath3, nfsstat3, nfstime3, sattr3, set_gid3,
    set_mode3, set_size3, set_uid3, specdata3,
};
use nfsserve::tcp::{NFSTcp, NFSTcpListener};
use nfsserve::vfs::{DirEntry as NfsDirEntry, NFSFileSystem, ReadDirResult, VFSCapabilities};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{Mutex as AsyncMutex, RwLock as AsyncRwLock};
use std::time::{Duration, SystemTime};

static STAGE_INSTANCE_SEQ: AtomicU64 = AtomicU64::new(1);
static FS_CHANGE_SEQ: AtomicU64 = AtomicU64::new(1);

/// Default limit for concurrent background/rename `ZilogFs::put_file_shared` flushes.
/// Prevents burst writes (e.g. `rsync`) from allocating dozens of `batch_size_mb` + EC buffers
/// simultaneously and triggering OOM-kill on the master/worker.
pub const DEFAULT_MAX_CONCURRENT_FLUSHES: usize = 3;

/// Default total RAM cap (in MiB) across all active in-flight NFS stream buffers.
/// Prevents thousands of concurrent small/medium NFS uploads from exhausting host RAM.
/// Can be configured via `nfs_max_stream_ram_mb` in `zilog-fs.toml` or env `ZILOG_NFS_MAX_STREAM_RAM_MB`.
pub const DEFAULT_MAX_STREAM_RAM_MB: usize = 512;

/// Default idle debounce delay (in seconds) before flushing an open NFSv3 write stream when
/// no further WRITE RPCs arrive. Prevents brief network or checkpoint stalls (>3s) during large
/// file transfers from triggering premature commits and local-disk hydration.
/// Can be configured via `nfs_flush_idle_secs` in `zilog-fs.toml` (live-reloaded) or env
/// `ZILOG_NFS_FLUSH_IDLE_SECS`. `rename()` still flushes promptly in 100 ms.
pub const DEFAULT_FLUSH_IDLE_SECS: u64 = 15;

fn env_max_concurrent_flushes_override() -> Option<usize> {
    std::env::var("ZILOG_NFS_MAX_CONCURRENT_FLUSHES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n >= 1)
}

fn env_max_stream_ram_mb_override() -> Option<usize> {
    std::env::var("ZILOG_NFS_MAX_STREAM_RAM_MB")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n >= 16)
}

fn env_flush_idle_secs_override() -> Option<u64> {
    std::env::var("ZILOG_NFS_FLUSH_IDLE_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n >= 1)
}

fn bump_fs_change_seq() {
    FS_CHANGE_SEQ.fetch_add(1, Ordering::Relaxed);
}

const DEFAULT_EPOCH_SECS: u32 = 1_797_465_600;

fn current_nfstime() -> nfstime3 {
    let base = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(DEFAULT_EPOCH_SECS as u64)
        .max(DEFAULT_EPOCH_SECS as u64);
    let seq = FS_CHANGE_SEQ.load(Ordering::Relaxed);
    nfstime3 {
        seconds: base as u32,
        nseconds: (seq % 1_000_000_000) as u32,
    }
}

fn stable_default_nfstime() -> nfstime3 {
    nfstime3 {
        seconds: DEFAULT_EPOCH_SECS,
        nseconds: 0,
    }
}

/// Directory mtime/ctime derived from metadata version + staged change sequence.
/// Stable when idle (so client caching works), but changes on every create/remove/rename so
/// Linux NFS invalidates stale readdir pages instead of re-unlinking already-deleted entries.
fn dir_nfstime(meta_ver: u64) -> nfstime3 {
    let ver = meta_ver.wrapping_add(FS_CHANGE_SEQ.load(Ordering::Relaxed));
    nfstime3 {
        seconds: DEFAULT_EPOCH_SECS.wrapping_add((ver / 1_000_000_000) as u32),
        nseconds: (ver % 1_000_000_000) as u32,
    }
}

fn path_to_fileid(vpath: &str) -> fileid3 {
    crate::metadata::stable_path_fileid(vpath)
}

#[derive(Default)]
struct InodeTable {
    path_to_id: HashMap<String, fileid3>,
    id_to_path: HashMap<fileid3, (String, bool)>,
}

impl InodeTable {
    fn new() -> Self {
        let mut t = Self {
            path_to_id: HashMap::new(),
            id_to_path: HashMap::new(),
        };
        t.path_to_id.insert(String::new(), 1);
        t.id_to_path.insert(1, (String::new(), true));
        t
    }

    fn get_or_alloc(&mut self, vpath: &str, is_dir: bool) -> fileid3 {
        let id = path_to_fileid(vpath);
        self.register_with_id(vpath, id, is_dir)
    }

    fn register_with_id(&mut self, vpath: &str, id: fileid3, is_dir: bool) -> fileid3 {
        self.path_to_id.insert(vpath.to_string(), id);
        self.id_to_path.insert(id, (vpath.to_string(), is_dir));
        id
    }

    fn remove_path(&mut self, vpath: &str) {
        let id = self
            .path_to_id
            .remove(vpath)
            .unwrap_or_else(|| path_to_fileid(vpath));
        if self
            .id_to_path
            .get(&id)
            .is_some_and(|(p, _)| p == vpath)
        {
            self.id_to_path.remove(&id);
        }
    }

    fn rename_path(&mut self, src: &str, dst: &str) {
        let src_id = self
            .path_to_id
            .remove(src)
            .unwrap_or_else(|| path_to_fileid(src));
        let is_dir = self
            .id_to_path
            .remove(&src_id)
            .map(|(_, d)| d)
            .unwrap_or(false);
        let dst_id = path_to_fileid(dst);
        self.path_to_id.insert(dst.to_string(), dst_id);
        self.id_to_path.insert(dst_id, (dst.to_string(), is_dir));
    }
}

/// Tracks written byte intervals `[start, end)` so parallel/out-of-order NFSv3 WRITE RPCs
/// can be safely coalesced before streaming contiguous full chunks straight to workers.
#[derive(Default)]
struct IntervalSet {
    ranges: BTreeMap<u64, u64>,
}

impl IntervalSet {
    fn insert(&mut self, mut start: u64, mut end: u64) {
        if start >= end {
            return;
        }
        let to_merge: Vec<(u64, u64)> = self
            .ranges
            .range(..=end)
            .rev()
            .take_while(|&(_, &e)| e >= start)
            .map(|(&s, &e)| (s, e))
            .collect();
        for (s, e) in to_merge {
            self.ranges.remove(&s);
            start = start.min(s);
            end = end.max(e);
        }
        self.ranges.insert(start, end);
    }

    fn contiguous_len_from(&self, base: u64) -> u64 {
        if let Some((&s, &e)) = self.ranges.range(..=base).next_back()
            && s <= base
            && e > base
        {
            e - base
        } else {
            0
        }
    }

    fn advance_to(&mut self, new_base: u64) {
        let drop_keys: Vec<(u64, u64)> = self
            .ranges
            .range(..new_base)
            .map(|(&s, &e)| (s, e))
            .collect();
        for (s, e) in drop_keys {
            self.ranges.remove(&s);
            if e > new_base {
                self.ranges.insert(new_base, e);
            }
        }
    }

    fn clear(&mut self) {
        self.ranges.clear();
    }
}

struct StreamState {
    /// Bytes already persisted to cluster disks via `writer`.
    uploaded_bytes: u64,
    /// Bytes already uploaded OR queued in `in_flight_chunk` + `pending_chunks`.
    /// `buf[0]` corresponds to logical file offset `queued_bytes`.
    queued_bytes: u64,
    /// Full chunks waiting for background upload (strict FIFO order).
    pending_chunks: VecDeque<Vec<u8>>,
    /// Chunk currently being transferred by the background uploader task.
    in_flight_chunk: Option<Arc<Vec<u8>>>,
    /// True while a background chunk uploader task is active for this file.
    uploader_active: bool,
    /// Signaled whenever the background uploader completes a chunk or exits.
    uploader_done: Arc<tokio::sync::Notify>,
    buf: Vec<u8>,
    written: IntervalSet,
    writer: Option<SharedStreamWriter>,
    chunk_bytes: usize,
    spilled_path: Option<PathBuf>,
    /// True once `schedule_flush` has successfully committed this stream to `ZilogFs`.
    /// Prevents a concurrent `read()` holding a snapshot of `state_arc` from reading an
    /// emptied `st.buf` as zeroes in the microsecond before `self.staged.remove(&vpath)`.
    committed: bool,
    ram_counter: Arc<AtomicU64>,
    tracked_buf_bytes: usize,
}

impl StreamState {
    fn new(chunk_bytes: usize, ram_counter: Arc<AtomicU64>) -> Self {
        Self {
            uploaded_bytes: 0,
            queued_bytes: 0,
            pending_chunks: VecDeque::new(),
            in_flight_chunk: None,
            uploader_active: false,
            uploader_done: Arc::new(tokio::sync::Notify::new()),
            buf: Vec::new(),
            written: IntervalSet::default(),
            writer: None,
            chunk_bytes: chunk_bytes.max(4096),
            spilled_path: None,
            committed: false,
            ram_counter,
            tracked_buf_bytes: 0,
        }
    }

    fn current_ram_bytes(&self) -> usize {
        let pending: usize = self.pending_chunks.iter().map(|c| c.len()).sum();
        let inflight = self.in_flight_chunk.as_ref().map(|c| c.len()).unwrap_or(0);
        self.buf.len() + pending + inflight
    }

    fn sync_ram(&mut self) {
        let cur = self.current_ram_bytes();
        if cur > self.tracked_buf_bytes {
            self.ram_counter
                .fetch_add((cur - self.tracked_buf_bytes) as u64, Ordering::Relaxed);
        } else if self.tracked_buf_bytes > cur {
            self.ram_counter
                .fetch_sub((self.tracked_buf_bytes - cur) as u64, Ordering::Relaxed);
        }
        self.tracked_buf_bytes = cur;
    }
}

impl Drop for StreamState {
    fn drop(&mut self) {
        if self.tracked_buf_bytes > 0 {
            self.ram_counter
                .fetch_sub(self.tracked_buf_bytes as u64, Ordering::Relaxed);
            self.tracked_buf_bytes = 0;
        }
        if let Some(p) = self.spilled_path.take() {
            let _ = fs::remove_file(p);
        }
        // Dropping `self.writer` automatically rolls back any uncommitted cluster blocks.
    }
}

#[derive(Clone)]
enum StagedBacking {
    /// Direct-to-cluster chunk streaming: buffers only up to 1 chunk in RAM (grown
    /// dynamically from 0) and streams full chunks straight to worker disks with zero
    /// local disk staging.
    Stream(Arc<AsyncMutex<StreamState>>),
    /// Fallback local temp file (used only when modifying pre-existing non-empty files
    /// in-place or on random-offset overwrites below already-streamed bytes).
    LocalFile(PathBuf),
}

#[derive(Clone)]
struct StagedFile {
    backing: StagedBacking,
    size: u64,
    uid: u32,
    gid: u32,
    mode: u32,
    seq: u64,
    mtime: nfstime3,
}

impl StagedFile {
    fn cleanup_local_file(&self) {
        if let StagedBacking::LocalFile(p) = &self.backing {
            let _ = fs::remove_file(p);
        }
    }

    fn describe_backing(&self) -> String {
        match &self.backing {
            StagedBacking::Stream(_) => "<stream>".to_string(),
            StagedBacking::LocalFile(p) => p.display().to_string(),
        }
    }
}

type FileStamp = (Option<SystemTime>, u64);
type ClusterStamp = (FileStamp, FileStamp, FileStamp);

struct CachedReadState {
    meta_stamp: ClusterStamp,
    edits_offset: u64,
    zfs: ZilogFs,
}

#[derive(Clone)]
struct CachedDirEntry {
    fileid: fileid3,
    name: Vec<u8>,
    attr: fattr3,
}

type DirListingCache = HashMap<String, Arc<Vec<CachedDirEntry>>>;

/// Pure-Rust NFSv3 filesystem adapter backed by `ZilogFs`.
///
/// Streams sequential NFS `WRITE`s directly to ZilogFs disks/workers per chunk (`batch_size_mb`)
/// without staging full files on local disk, falling back to a local temp file only for
/// in-place random overwrites of existing/already-streamed data. All `ZilogFs` I/O runs on
/// `tokio::task::spawn_blocking` gated by `flush_sem` so `ls`/`read` stay fast during uploads.
pub struct ZilogNfs {
    config_path: PathBuf,
    inodes: Arc<Mutex<InodeTable>>,
    stage_dir: PathBuf,
    staged: Arc<Mutex<HashMap<String, StagedFile>>>,
    next_stage_file: Arc<AtomicU64>,
    stream_chunk_bytes: usize,
    stream_ram_bytes: Arc<AtomicU64>,
    max_stream_ram_bytes: u64,
    flush_idle_cache: Arc<Mutex<(std::time::Instant, Duration)>>,
    read_cache: Arc<AsyncRwLock<Option<CachedReadState>>>,
    dir_cache: Arc<Mutex<(u64, DirListingCache)>>,
    id_index: Arc<Mutex<(u64, HashMap<fileid3, (String, bool)>)>>,
    hardlink_counts: Arc<Mutex<(u64, HashMap<u64, u32>)>>,
    flush_sem: Arc<tokio::sync::Semaphore>,
}

impl ZilogNfs {
    pub fn new(config_path: impl AsRef<Path>) -> Self {
        let loaded = crate::config::ZilogConfig::load(config_path.as_ref()).ok();
        let max_flushes = env_max_concurrent_flushes_override()
            .or_else(|| loaded.as_ref().and_then(|c| c.nfs_max_concurrent_flushes))
            .filter(|&n| n >= 1)
            .unwrap_or(DEFAULT_MAX_CONCURRENT_FLUSHES);
        Self::new_with_max_flushes(config_path, max_flushes)
    }

    pub fn new_with_max_flushes(config_path: impl AsRef<Path>, max_concurrent_flushes: usize) -> Self {
        let max_flushes = max_concurrent_flushes.max(1);
        let inst = STAGE_INSTANCE_SEQ.fetch_add(1, Ordering::Relaxed);
        let loaded_cfg = crate::config::ZilogConfig::load(config_path.as_ref()).ok();
        let stream_chunk_bytes = loaded_cfg
            .as_ref()
            .map(|c| {
                let bs = c.block_size.max(4096);
                let blocks = ((c.batch_size_mb.max(1) * 1024 * 1024) / bs).max(1);
                blocks * bs
            })
            .unwrap_or(32 * 1024 * 1024);
        let max_stream_ram_mb = env_max_stream_ram_mb_override()
            .or_else(|| loaded_cfg.as_ref().and_then(|c| c.nfs_max_stream_ram_mb))
            .filter(|&n| n >= 16)
            .unwrap_or(DEFAULT_MAX_STREAM_RAM_MB);
        let max_stream_ram_bytes = (max_stream_ram_mb as u64) * 1024 * 1024;
        let flush_idle_secs = env_flush_idle_secs_override()
            .or_else(|| loaded_cfg.as_ref().and_then(|c| c.nfs_flush_idle_secs))
            .filter(|&n| n >= 1)
            .unwrap_or(DEFAULT_FLUSH_IDLE_SECS);
        let flush_idle_delay = Duration::from_secs(flush_idle_secs);
        let base_tmp = loaded_cfg
            .and_then(|c| c.tmp_dir)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let my_pid = std::process::id();
        // Clean up stale `zilog-nfs-stage-<pid>-*` directories left behind by crashed/restarted processes.
        if let Ok(entries) = fs::read_dir(&base_tmp) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(name_str) = name.to_str() else {
                    continue;
                };
                let Some(rest) = name_str.strip_prefix("zilog-nfs-stage-") else {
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
        let stage_dir = base_tmp.join(format!("zilog-nfs-stage-{my_pid}-{inst}"));
        let _ = fs::create_dir_all(&stage_dir);
        Self {
            config_path: config_path.as_ref().to_path_buf(),
            inodes: Arc::new(Mutex::new(InodeTable::new())),
            stage_dir,
            staged: Arc::new(Mutex::new(HashMap::new())),
            next_stage_file: Arc::new(AtomicU64::new(1)),
            stream_chunk_bytes,
            stream_ram_bytes: Arc::new(AtomicU64::new(0)),
            max_stream_ram_bytes,
            flush_idle_cache: Arc::new(Mutex::new((
                std::time::Instant::now(),
                flush_idle_delay,
            ))),
            read_cache: Arc::new(AsyncRwLock::new(None)),
            dir_cache: Arc::new(Mutex::new((0, HashMap::new()))),
            id_index: Arc::new(Mutex::new((u64::MAX, HashMap::new()))),
            hardlink_counts: Arc::new(Mutex::new((u64::MAX, HashMap::new()))),
            flush_sem: Arc::new(tokio::sync::Semaphore::new(max_flushes)),
        }
    }

    pub fn available_flush_permits(&self) -> usize {
        self.flush_sem.available_permits()
    }

    fn meta_stamp(cfg: &Path) -> ClusterStamp {
        let meta_path = ClusterMetadata::master_meta_path(cfg);
        let edits_path = ClusterMetadata::edits_path(cfg);
        let m0 = match fs::metadata(cfg) {
            Ok(m) => (m.modified().ok(), m.len()),
            Err(_) => (None, 0),
        };
        let m1 = match fs::metadata(&meta_path) {
            Ok(m) => (m.modified().ok(), m.len()),
            Err(_) => (None, 0),
        };
        let m2 = match fs::metadata(&edits_path) {
            Ok(m) => (m.modified().ok(), m.len()),
            Err(_) => (None, 0),
        };
        (m0, m1, m2)
    }

    fn refresh_cached_state(
        cfg: &Path,
        guard: &mut Option<CachedReadState>,
        cur_stamp: ClusterStamp,
    ) -> std::result::Result<(), nfsstat3> {
        if let Some(c) = guard.as_mut() {
            if c.meta_stamp == cur_stamp {
                return Ok(());
            }
            // Fast path (HDFS NameNode style): base SQLite snapshot unchanged and edits only grew.
            if c.meta_stamp.1 == cur_stamp.1 && cur_stamp.2.1 >= c.edits_offset {
                let reload_cfg = c.meta_stamp.0 != cur_stamp.0;
                if let Ok(new_off) = c.zfs.catch_up_edits(c.edits_offset, reload_cfg) {
                    c.edits_offset = new_off;
                    c.meta_stamp = cur_stamp;
                    return Ok(());
                }
            }
        }
        let zfs = ZilogFs::open_readonly(cfg).map_err(|_| nfsstat3::NFS3ERR_IO)?;
        let new_stamp = Self::meta_stamp(cfg);
        *guard = Some(CachedReadState {
            edits_offset: new_stamp.2.1,
            meta_stamp: new_stamp,
            zfs,
        });
        Ok(())
    }

    async fn with_readonly<F, R>(&self, f: F) -> std::result::Result<R, nfsstat3>
    where
        F: FnOnce(&ZilogFs) -> std::result::Result<R, nfsstat3> + Send + 'static,
        R: Send + 'static,
    {
        let cfg = self.config_path.clone();
        tokio::task::spawn_blocking(move || {
            let mut inner: Option<std::result::Result<R, nfsstat3>> = None;
            match ZilogFs::with_cached_readonly(&cfg, |zfs| {
                inner = Some(f(zfs));
                Ok(())
            }) {
                Ok(()) => inner.unwrap_or(Err(nfsstat3::NFS3ERR_IO)),
                Err(_) => Err(nfsstat3::NFS3ERR_IO),
            }
        })
        .await
        .map_err(|_| nfsstat3::NFS3ERR_IO)?
    }

    fn run_locked_write<F, R>(
        cfg: &Path,
        _cache: &Arc<AsyncRwLock<Option<CachedReadState>>>,
        f: F,
    ) -> std::result::Result<R, nfsstat3>
    where
        F: FnOnce(&mut ZilogFs) -> std::result::Result<R, nfsstat3>,
    {
        let _lock = ZilogFs::lock_cluster(cfg).map_err(|_| nfsstat3::NFS3ERR_IO)?;
        let mut inner: Option<std::result::Result<R, nfsstat3>> = None;
        match ZilogFs::with_cached_mut(cfg, |zfs| {
            inner = Some(f(zfs));
            Ok(())
        }) {
            Ok(()) => inner.unwrap_or(Err(nfsstat3::NFS3ERR_IO)),
            Err(_) => Err(nfsstat3::NFS3ERR_IO),
        }
    }

    async fn resolve_id(&self, id: fileid3) -> std::result::Result<(String, bool), nfsstat3> {
        if let Some(hit) = self.inodes.lock().unwrap().id_to_path.get(&id).cloned() {
            return Ok(hit);
        }
        {
            let staged = self.staged.lock().unwrap();
            for vpath in staged.keys() {
                if path_to_fileid(vpath) == id {
                    let mut inodes = self.inodes.lock().unwrap();
                    inodes.get_or_alloc(vpath, false);
                    return Ok((vpath.clone(), false));
                }
            }
        }
        let index = self.id_index.clone();
        let found = self
            .with_readonly(move |zfs| {
                // O(1) after one O(N) rebuild per metadata version (was O(N) per miss).
                let mut idx = index.lock().unwrap();
                if idx.0 != zfs.metadata_version() || !idx.1.contains_key(&id) {
                    if idx.0 != zfs.metadata_version() {
                        idx.1.clear();
                        for d in zfs.list_dirs() {
                            idx.1.insert(path_to_fileid(&d.virtual_path), (d.virtual_path.clone(), true));
                        }
                        for f in zfs.list() {
                            let fid = f
                                .hardlink_id
                                .unwrap_or_else(|| path_to_fileid(&f.virtual_path));
                            idx.1.entry(fid).or_insert((f.virtual_path.clone(), false));
                        }
                        idx.0 = zfs.metadata_version();
                    }
                }
                Ok(idx.1.get(&id).cloned())
            })
            .await?;
        if let Some((vpath, is_dir)) = found {
            let mut inodes = self.inodes.lock().unwrap();
            inodes.register_with_id(&vpath, id, is_dir);
            return Ok((vpath, is_dir));
        }
        Err(nfsstat3::NFS3ERR_NOENT)
    }

    /// O(1) cached `nlink` lookup for hardlinked files, rebuilt at most once per metadata version.
    fn hardlink_nlink(
        counts: &Arc<Mutex<(u64, HashMap<u64, u32>)>>,
        zfs: &ZilogFs,
        hl_id: u64,
    ) -> u32 {
        let ver = zfs.metadata_version();
        let mut guard = counts.lock().unwrap();
        if guard.0 != ver {
            guard.1.clear();
            for f in zfs.list() {
                if let Some(id) = f.hardlink_id {
                    *guard.1.entry(id).or_insert(0) += 1;
                }
            }
            guard.0 = ver;
        }
        guard.1.get(&hl_id).copied().unwrap_or(1).max(1)
    }

    fn make_attr(
        id: fileid3,
        is_dir: bool,
        size: u64,
        uid: u32,
        gid: u32,
        mode: u32,
        mtime: nfstime3,
    ) -> fattr3 {
        Self::make_attr_ext(
            id,
            if is_dir { ftype3::NF3DIR } else { ftype3::NF3REG },
            if is_dir { 2 } else { 1 },
            size,
            uid,
            gid,
            mode,
            mtime,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn make_attr_ext(
        id: fileid3,
        ftype: ftype3,
        nlink: u32,
        size: u64,
        uid: u32,
        gid: u32,
        mode: u32,
        mtime: nfstime3,
    ) -> fattr3 {
        fattr3 {
            ftype,
            mode,
            nlink,
            uid,
            gid,
            size,
            used: size,
            rdev: specdata3::default(),
            fsid: 1,
            fileid: id,
            atime: mtime,
            mtime,
            ctime: mtime,
        }
    }

    async fn attr_for_path(&self, vpath: &str, id: fileid3) -> std::result::Result<fattr3, nfsstat3> {
        if let Some(s) = self.staged.lock().unwrap().get(vpath).cloned() {
            return Ok(Self::make_attr(id, false, s.size, s.uid, s.gid, s.mode, s.mtime));
        }
        let vp = vpath.to_string();
        let counts = self.hardlink_counts.clone();
        self.with_readonly(move |zfs| Self::attr_for_path_with_zfs(zfs, &vp, id, Some(&counts)))
            .await
    }

    fn attr_for_path_with_zfs(
        zfs: &ZilogFs,
        vpath: &str,
        id: fileid3,
        hl_counts: Option<&Arc<Mutex<(u64, HashMap<u64, u32>)>>>,
    ) -> std::result::Result<fattr3, nfsstat3> {
        let file_mtime = stable_default_nfstime();
        let d_mtime = dir_nfstime(zfs.metadata_version());
        if vpath.is_empty() {
            let d = zfs.get_dir_entry("/");
            return Ok(Self::make_attr(id, true, 4096, d.uid, d.gid, d.mode, d_mtime));
        }
        if let Ok(f) = zfs.get_entry(vpath) {
            let ftype = if f.symlink_target.is_some() {
                ftype3::NF3LNK
            } else {
                ftype3::NF3REG
            };
            let fid = f.hardlink_id.unwrap_or(id);
            let nlink = match (f.hardlink_id, hl_counts) {
                (Some(hl_id), Some(counts)) => Self::hardlink_nlink(counts, zfs, hl_id),
                (Some(hl_id), None) => zfs
                    .list()
                    .into_iter()
                    .filter(|e| e.hardlink_id == Some(hl_id))
                    .count()
                    .max(1) as u32,
                (None, _) => 1,
            };
            return Ok(Self::make_attr_ext(
                fid, ftype, nlink, f.size, f.uid, f.gid, f.mode, file_mtime,
            ));
        }
        if zfs.has_dir(vpath) {
            let d = zfs.get_dir_entry(vpath);
            return Ok(Self::make_attr(id, true, 4096, d.uid, d.gid, d.mode, d_mtime));
        }
        Err(nfsstat3::NFS3ERR_NOENT)
    }

    /// Synchronously flushes a staged file to ZilogFs (bounded by `flush_sem`) so operations
    /// like `link()` can immediately reference its committed blocks/chunks.
    async fn flush_staged_now(&self, vpath: &str) -> std::result::Result<(), nfsstat3> {
        let Some(s) = self.staged.lock().unwrap().get(vpath).cloned() else {
            return Ok(());
        };
        let _permit = self
            .flush_sem
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| nfsstat3::NFS3ERR_IO)?;
        match &s.backing {
            StagedBacking::LocalFile(tp) => {
                let cfg_cl = self.config_path.clone();
                let vp = vpath.to_string();
                let tp_cl = tp.clone();
                let uid = s.uid;
                let gid = s.gid;
                let mode = s.mode;
                tokio::task::spawn_blocking(move || {
                    ZilogFs::put_file_shared(&cfg_cl, &vp, &tp_cl, uid, gid, mode)
                })
                .await
                .map_err(|_| nfsstat3::NFS3ERR_IO)?
                .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                let mut guard = self.staged.lock().unwrap();
                if let Some(cur) = guard.get(vpath)
                    && cur.seq == s.seq
                    && let Some(removed) = guard.remove(vpath)
                {
                    removed.cleanup_local_file();
                }
            }
            StagedBacking::Stream(state_arc) => {
                Self::wait_for_uploader(state_arc).await;
                let mut st = state_arc.lock().await;
                if st.committed {
                    return Ok(());
                }
                if let Some(tp) = st.spilled_path.clone() {
                    let cfg_cl = self.config_path.clone();
                    let vp = vpath.to_string();
                    let uid = s.uid;
                    let gid = s.gid;
                    let mode = s.mode;
                    tokio::task::spawn_blocking(move || {
                        ZilogFs::put_file_shared(&cfg_cl, &vp, &tp, uid, gid, mode)
                    })
                    .await
                    .map_err(|_| nfsstat3::NFS3ERR_IO)?
                    .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                    let _ = fs::remove_file(st.spilled_path.take().unwrap());
                } else {
                    let mut writer = match st.writer.take() {
                        Some(w) => w,
                        None => {
                            let cfg_cl = self.config_path.clone();
                            let vp = vpath.to_string();
                            tokio::task::spawn_blocking(move || {
                                crate::fs::io::SharedStreamWriter::begin(&cfg_cl, &vp)
                            })
                            .await
                            .map_err(|_| nfsstat3::NFS3ERR_IO)?
                            .map_err(|_| nfsstat3::NFS3ERR_IO)?
                        }
                    };
                    let pending: Vec<Vec<u8>> = st.pending_chunks.drain(..).collect();
                    let tail = std::mem::take(&mut st.buf);
                    st.sync_ram();
                    let vp = vpath.to_string();
                    let uid = s.uid;
                    let gid = s.gid;
                    let mode = s.mode;
                    tokio::task::spawn_blocking(move || {
                        for chunk in pending {
                            writer.write_chunk(&chunk)?;
                        }
                        if !tail.is_empty() {
                            writer.write_chunk(&tail)?;
                        }
                        writer.commit(&vp, uid, gid, mode)
                    })
                    .await
                    .map_err(|_| nfsstat3::NFS3ERR_IO)?
                    .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                }
                st.committed = true;
                drop(st);
                let mut guard = self.staged.lock().unwrap();
                if let Some(cur) = guard.get(vpath)
                    && let StagedBacking::Stream(cur_arc) = &cur.backing
                    && Arc::ptr_eq(cur_arc, state_arc)
                {
                    guard.remove(vpath);
                }
            }
        }
        Ok(())
    }

    fn alloc_stage_path(&self) -> PathBuf {
        let n = self.next_stage_file.fetch_add(1, Ordering::Relaxed);
        self.stage_dir.join(format!("stage-{n}.bin"))
    }

    async fn wait_for_uploader(state_arc: &Arc<AsyncMutex<StreamState>>) {
        loop {
            let notify = {
                let st = state_arc.lock().await;
                if !st.uploader_active {
                    return;
                }
                st.uploader_done.clone()
            };
            notify.notified().await;
        }
    }

    fn spawn_chunk_uploader(
        cfg: PathBuf,
        vpath: String,
        state_arc: Arc<AsyncMutex<StreamState>>,
        flush_sem: Arc<tokio::sync::Semaphore>,
    ) {
        tokio::spawn(async move {
            const MAX_CHUNK_RETRIES: u32 = 5;
            let mut consecutive_failures = 0u32;
            loop {
                let (chunk, writer_opt) = {
                    let mut st = state_arc.lock().await;
                    if st.spilled_path.is_some() || st.pending_chunks.is_empty() {
                        st.uploader_active = false;
                        st.uploader_done.notify_waiters();
                        return;
                    }
                    let c = Arc::new(st.pending_chunks.pop_front().unwrap());
                    st.in_flight_chunk = Some(Arc::clone(&c));
                    let w = st.writer.take();
                    st.sync_ram();
                    (c, w)
                };

                let Ok(permit) = flush_sem.clone().acquire_owned().await else {
                    let mut st = state_arc.lock().await;
                    st.writer = writer_opt;
                    st.in_flight_chunk = None;
                    st.pending_chunks.push_front((*chunk).clone());
                    st.uploader_active = false;
                    st.sync_ram();
                    st.uploader_done.notify_waiters();
                    return;
                };

                let cfg_cl = cfg.clone();
                let vp_cl = vpath.clone();
                let chunk_cl = Arc::clone(&chunk);
                let chunk_len = chunk.len();
                let join_res = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let mut w = match writer_opt {
                        Some(w) => w,
                        None => match SharedStreamWriter::begin(&cfg_cl, &vp_cl) {
                            Ok(w) => w,
                            Err(e) => return (Err(e.to_string()), None),
                        },
                    };
                    match w.write_chunk(&chunk_cl) {
                        Ok(()) => (Ok(()), Some(w)),
                        Err(e) => (Err(e.to_string()), Some(w)),
                    }
                })
                .await;

                match join_res {
                    Ok((Ok(()), w_back)) => {
                        consecutive_failures = 0;
                        let mut st = state_arc.lock().await;
                        st.writer = w_back;
                        st.in_flight_chunk = None;
                        st.uploaded_bytes += chunk_len as u64;
                        st.sync_ram();
                        st.uploader_done.notify_waiters();
                    }
                    Ok((Err(e), w_back)) => {
                        consecutive_failures += 1;
                        eprintln!(
                            "NFS async stream chunk upload failed for {vpath} (attempt {consecutive_failures}/{MAX_CHUNK_RETRIES}): {e}"
                        );
                        let mut st = state_arc.lock().await;
                        st.writer = w_back;
                        st.in_flight_chunk = None;
                        st.pending_chunks.push_front((*chunk).clone());
                        st.sync_ram();
                        if consecutive_failures >= MAX_CHUNK_RETRIES {
                            st.uploader_active = false;
                            st.uploader_done.notify_waiters();
                            return;
                        }
                        drop(st);
                        tokio::time::sleep(Duration::from_secs(1u64 << (consecutive_failures - 1).min(3))).await;
                    }
                    Err(e) => {
                        eprintln!("NFS async stream chunk task panicked for {vpath}: {e}");
                        let mut st = state_arc.lock().await;
                        st.in_flight_chunk = None;
                        st.pending_chunks.push_front((*chunk).clone());
                        st.uploader_active = false;
                        st.sync_ram();
                        st.uploader_done.notify_waiters();
                        return;
                    }
                }
            }
        });
    }

    /// Checks whether a write at `offset < queued_bytes` is an identical NFSv3 retransmission
    /// of bytes already received in this stream. Avoids triggering an expensive `spill_stream_to_local`
    /// (and RPC timeout) when the Linux NFS client retransmits an already-processed WRITE RPC.
    /// Returns `Err(NFS3ERR_JUKEBOX)` if the background uploader still owns `writer` past the
    /// brief wait window, so the client retries cleanly instead of spilling gigabytes to disk.
    async fn is_identical_stream_retransmit(
        state_arc: &Arc<AsyncMutex<StreamState>>,
        offset: u64,
        data: &[u8],
    ) -> std::result::Result<bool, nfsstat3> {
        if data.is_empty() {
            return Ok(true);
        }
        let end = offset.saturating_add(data.len() as u64);
        // Wait briefly if uploader currently owns `writer` and we need to read uploaded bytes.
        let needs_writer = {
            let st = state_arc.lock().await;
            st.spilled_path.is_none() && offset < st.uploaded_bytes && st.writer.is_none()
        };
        if needs_writer {
            let _ = tokio::time::timeout(
                Duration::from_millis(250),
                Self::wait_for_uploader(state_arc),
            )
            .await;
        }

        let mut st = state_arc.lock().await;
        if st.spilled_path.is_some() || end > st.queued_bytes + st.buf.len() as u64 {
            return Ok(false);
        }
        let mut existing = Vec::with_capacity(data.len());
        if offset < st.uploaded_bytes {
            let uploaded_end = end.min(st.uploaded_bytes);
            let want = (uploaded_end - offset) as usize;
            let Some(w) = st.writer.take() else {
                if st.uploader_active {
                    return Err(nfsstat3::NFS3ERR_JUKEBOX);
                }
                return Ok(false);
            };
            let (res, w_back) = match tokio::task::spawn_blocking(move || {
                let r = w.read_uploaded_range(offset, want);
                (r, w)
            })
            .await
            {
                Ok(pair) => pair,
                Err(_) => return Ok(false),
            };
            st.writer = Some(w_back);
            match res {
                Ok(part) if part.len() == want => existing.extend_from_slice(&part),
                _ => return Ok(false),
            }
        }
        let mut cursor = st.uploaded_bytes;
        if let Some(inflight) = &st.in_flight_chunk {
            let c_end = cursor + inflight.len() as u64;
            if c_end > offset && cursor < end {
                let rs = offset.saturating_sub(cursor) as usize;
                let re = (end.min(c_end) - cursor) as usize;
                existing.extend_from_slice(&inflight[rs..re]);
            }
            cursor = c_end;
        }
        for chunk in &st.pending_chunks {
            let c_end = cursor + chunk.len() as u64;
            if c_end > offset && cursor < end {
                let rs = offset.saturating_sub(cursor) as usize;
                let re = (end.min(c_end) - cursor) as usize;
                existing.extend_from_slice(&chunk[rs..re]);
            }
            cursor = c_end;
        }
        if end > st.queued_bytes {
            let bs = offset.saturating_sub(st.queued_bytes) as usize;
            let be = (end - st.queued_bytes) as usize;
            if be > st.buf.len() {
                return Ok(false);
            }
            existing.extend_from_slice(&st.buf[bs..be]);
        }
        Ok(existing.len() == data.len() && existing.as_slice() == data)
    }

    async fn spill_stream_to_local(
        &self,
        state_arc: &Arc<AsyncMutex<StreamState>>,
    ) -> std::result::Result<PathBuf, nfsstat3> {
        // Wait for any active background chunk uploader so we own `writer` cleanly.
        Self::wait_for_uploader(state_arc).await;
        let mut st = state_arc.lock().await;
        if let Some(p) = &st.spilled_path {
            return Ok(p.clone());
        }
        let temp_path = self.alloc_stage_path();
        let tp = temp_path.clone();
        let writer = st.writer.take();
        let pending: Vec<Vec<u8>> = st.pending_chunks.drain(..).collect();
        let tail = std::mem::take(&mut st.buf);
        st.sync_ram();
        let spill_res = tokio::task::spawn_blocking(move || {
            let mut f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&tp)
                .map_err(|_| nfsstat3::NFS3ERR_IO)?;
            if let Some(w) = &writer {
                w.spill_to_writer(&mut f).map_err(|_| nfsstat3::NFS3ERR_IO)?;
            }
            for c in &pending {
                f.write_all(c).map_err(|_| nfsstat3::NFS3ERR_IO)?;
            }
            if !tail.is_empty() {
                f.write_all(&tail).map_err(|_| nfsstat3::NFS3ERR_IO)?;
            }
            // Drop `writer` here so uncommitted cluster blocks are freed immediately.
            drop(writer);
            Ok::<_, nfsstat3>(())
        })
        .await
        .map_err(|_| nfsstat3::NFS3ERR_IO)?;

        if let Err(e) = spill_res {
            let _ = fs::remove_file(&temp_path);
            return Err(e);
        }
        st.uploaded_bytes = 0;
        st.queued_bytes = 0;
        st.written.clear();
        st.spilled_path = Some(temp_path.clone());
        Ok(temp_path)
    }

    /// Returns the effective NFSv3 idle flush debounce delay, live-reloading `nfs_flush_idle_secs`
    /// from `zilog-fs.toml` at most once every 2 seconds so config edits take effect without
    /// rebuilding or restarting.
    pub fn flush_idle_delay(&self) -> Duration {
        if let Some(secs) = env_flush_idle_secs_override() {
            return Duration::from_secs(secs);
        }
        let mut cache = self.flush_idle_cache.lock().unwrap();
        if cache.0.elapsed() >= Duration::from_secs(2) {
            if let Ok(cfg) = crate::config::ZilogConfig::load(&self.config_path) {
                let secs = cfg
                    .nfs_flush_idle_secs
                    .filter(|&n| n >= 1)
                    .unwrap_or(DEFAULT_FLUSH_IDLE_SECS);
                cache.1 = Duration::from_secs(secs);
            }
            cache.0 = std::time::Instant::now();
        }
        cache.1
    }

    fn schedule_flush(&self, vpath: String, seq: u64) {
        let delay = self.flush_idle_delay();
        self.schedule_flush_with_delay(vpath, seq, delay);
    }

    fn schedule_flush_with_delay(&self, vpath: String, seq: u64, delay: Duration) {
        // All files (including dotfiles like `.cargo-lock`) flush after the debounce delay.
        // A later RENAME of an already-flushed file is handled by `zfs.rename`.
        const MAX_FLUSH_ATTEMPTS: u32 = 5;
        let cfg = self.config_path.clone();
        let staged_map = self.staged.clone();
        let write_cache = self.read_cache.clone();
        let flush_sem = self.flush_sem.clone();
        tokio::spawn(async move {
            let mut wait = delay;
            for attempt in 1..=MAX_FLUSH_ATTEMPTS {
                if !wait.is_zero() {
                    tokio::time::sleep(wait).await;
                }
                let still_current = {
                    let guard = staged_map.lock().unwrap();
                    matches!(guard.get(&vpath), Some(s) if s.seq == seq)
                };
                if !still_current {
                    return;
                }
                // Limit concurrent uploads/commits so bulk writes (e.g. rsync) cannot OOM
                // or saturate worker disks during concurrent reads.
                let Ok(permit) = flush_sem.clone().acquire_owned().await else {
                    return;
                };
                let snapshot = {
                    let guard = staged_map.lock().unwrap();
                    match guard.get(&vpath) {
                        Some(s) if s.seq == seq => Some(s.clone()),
                        _ => None,
                    }
                };
                let Some(s) = snapshot else {
                    return;
                };
                let _wc = &write_cache;
                let flush_result: std::result::Result<(), String> = match &s.backing {
                    StagedBacking::LocalFile(tp) => {
                        let vp = vpath.clone();
                        let tp_cl = tp.clone();
                        let cfg_cl = cfg.clone();
                        match tokio::task::spawn_blocking(move || {
                            let _permit = permit;
                            ZilogFs::put_file_shared(&cfg_cl, &vp, &tp_cl, s.uid, s.gid, s.mode)
                                .map(|_| ())
                                .map_err(|e| e.to_string())
                        })
                        .await
                        {
                            Ok(r) => r,
                            Err(e) => Err(format!("task panicked: {e}")),
                        }
                    }
                    StagedBacking::Stream(state_arc) => {
                        // Wait for any in-flight background chunk uploader to finish BEFORE
                        // holding `permit` or `st` lock, preventing permit deadlocks.
                        drop(permit);
                        Self::wait_for_uploader(state_arc).await;
                        let Ok(permit) = flush_sem.clone().acquire_owned().await else {
                            return;
                        };
                        let mut st = state_arc.lock().await;
                        // Re-check seq after acquiring per-file stream lock.
                        let still_same = {
                            let guard = staged_map.lock().unwrap();
                            matches!(guard.get(&vpath), Some(cur) if cur.seq == seq)
                        };
                        if !still_same {
                            return;
                        }
                        if st.uploader_active {
                            // A newer chunk uploader started; retry on next loop iteration.
                            Err("chunk uploader still active".to_string())
                        } else if let Some(tp) = st.spilled_path.clone() {
                            let vp = vpath.clone();
                            let cfg_cl = cfg.clone();
                            let r = match tokio::task::spawn_blocking(move || {
                                let _permit = permit;
                                ZilogFs::put_file_shared(&cfg_cl, &vp, &tp, s.uid, s.gid, s.mode)
                                    .map(|_| ())
                                    .map_err(|e| e.to_string())
                            })
                            .await
                            {
                                Ok(r) => r,
                                Err(e) => Err(format!("task panicked: {e}")),
                            };
                            if r.is_ok() {
                                let still_same = {
                                    let guard = staged_map.lock().unwrap();
                                    matches!(guard.get(&vpath), Some(cur) if cur.seq == seq)
                                };
                                if still_same && let Some(p) = st.spilled_path.take() {
                                    let _ = fs::remove_file(p);
                                }
                            }
                            r
                        } else {
                            let vp = vpath.clone();
                            let cfg_cl = cfg.clone();
                            let writer_opt = st.writer.take();
                            let pending: Vec<Vec<u8>> = st.pending_chunks.drain(..).collect();
                            let tail = std::mem::take(&mut st.buf);
                            st.sync_ram();
                            let uid = s.uid;
                            let gid = s.gid;
                            let mode = s.mode;
                            match tokio::task::spawn_blocking(move || {
                                let _permit = permit;
                                let mut writer = match writer_opt {
                                    Some(w) => w,
                                    None => match SharedStreamWriter::begin(&cfg_cl, &vp) {
                                        Ok(w) => w,
                                        Err(e) => return (Err(e.to_string()), None, pending, tail),
                                    },
                                };
                                for (idx, chunk) in pending.iter().enumerate() {
                                    if let Err(e) = writer.write_chunk(chunk) {
                                        return (
                                            Err(e.to_string()),
                                            Some(writer),
                                            pending[idx..].to_vec(),
                                            tail,
                                        );
                                    }
                                }
                                if !tail.is_empty()
                                    && let Err(e) = writer.write_chunk(&tail)
                                {
                                    return (Err(e.to_string()), Some(writer), Vec::new(), tail);
                                }
                                match writer.commit(&vp, uid, gid, mode) {
                                    Ok(_) => (Ok(()), None, Vec::new(), Vec::new()),
                                    Err(e) => (Err(e.to_string()), None, Vec::new(), Vec::new()),
                                }
                            })
                            .await
                            {
                                Ok((Ok(()), _, _, _)) => {
                                    st.committed = true;
                                    // ALWAYS remove this committed StreamState from `staged_map`
                                    // (matched by Arc pointer identity) even if a concurrent WRITE
                                    // bumped `cur.seq` while `commit()` was running. Leaving a
                                    // `committed = true` StreamState in `staged_map` would cause
                                    // all subsequent WRITEs to livelock on `NFS3ERR_JUKEBOX`.
                                    let mut guard = staged_map.lock().unwrap();
                                    if let Some(cur) = guard.get(&vpath)
                                        && matches!(&cur.backing, StagedBacking::Stream(arc) if Arc::ptr_eq(arc, state_arc))
                                    {
                                        guard.remove(&vpath);
                                    }
                                    Ok(())
                                }
                                Ok((Err(e), w_back, pending_back, tail_back)) => {
                                    if let Some(w) = w_back {
                                        st.writer = Some(w);
                                    }
                                    for c in pending_back.into_iter().rev() {
                                        st.pending_chunks.push_front(c);
                                    }
                                    if !tail_back.is_empty() {
                                        st.buf = tail_back;
                                    }
                                    st.sync_ram();
                                    Err(e)
                                }
                                Err(e) => Err(format!("task panicked: {e}")),
                            }
                        }
                    }
                };

                match flush_result {
                    Ok(()) => {
                        let removed = {
                            let mut guard = staged_map.lock().unwrap();
                            if let Some(cur) = guard.get(&vpath)
                                && cur.seq == seq
                            {
                                guard.remove(&vpath)
                            } else {
                                None
                            }
                        };
                        if let Some(old) = removed {
                            old.cleanup_local_file();
                        }
                        return;
                    }
                    Err(e) => {
                        eprintln!(
                            "NFS flush failed for {vpath} (attempt {attempt}/{MAX_FLUSH_ATTEMPTS}): {e}"
                        );
                    }
                }
                // Retry with exponential backoff if this revision is still staged.
                let backoff_secs = 1u64 << (attempt - 1).min(4);
                wait = Duration::from_secs(backoff_secs);
            }
            eprintln!(
                "NFS flush gave up for {vpath} (seq={seq}); staged backing kept at {}",
                staged_map
                    .lock()
                    .unwrap()
                    .get(&vpath)
                    .map(|s| s.describe_backing())
                    .unwrap_or_else(|| "<removed>".to_string())
            );
        });
    }
}

impl Drop for ZilogNfs {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.stage_dir);
    }
}

#[async_trait]
impl NFSFileSystem for ZilogNfs {
    fn capabilities(&self) -> VFSCapabilities {
        VFSCapabilities::ReadWrite
    }

    fn root_dir(&self) -> fileid3 {
        1
    }

    fn id_to_fh(&self, id: fileid3) -> nfs_fh3 {
        const ZILOG_FH_MAGIC: u64 = 0x5A49_4C4F_4746_5331; // "ZILOGFS1"
        let mut data = Vec::with_capacity(16);
        data.extend_from_slice(&ZILOG_FH_MAGIC.to_le_bytes());
        data.extend_from_slice(&id.to_le_bytes());
        nfs_fh3 { data }
    }

    fn fh_to_id(&self, fh: &nfs_fh3) -> std::result::Result<fileid3, nfsstat3> {
        const ZILOG_FH_MAGIC: u64 = 0x5A49_4C4F_4746_5331;
        if fh.data.len() != 16 {
            return Err(nfsstat3::NFS3ERR_BADHANDLE);
        }
        let magic = u64::from_le_bytes(fh.data[0..8].try_into().unwrap());
        if magic != ZILOG_FH_MAGIC {
            return Err(nfsstat3::NFS3ERR_STALE);
        }
        Ok(u64::from_le_bytes(fh.data[8..16].try_into().unwrap()))
    }

    async fn lookup(
        &self,
        dirid: fileid3,
        filename: &filename3,
    ) -> std::result::Result<fileid3, nfsstat3> {
        let (dir_path, is_dir) = self.resolve_id(dirid).await?;
        if !is_dir {
            return Err(nfsstat3::NFS3ERR_NOTDIR);
        }
        let name = std::str::from_utf8(filename.as_ref()).map_err(|_| nfsstat3::NFS3ERR_INVAL)?;
        if name == "." {
            return Ok(dirid);
        }
        if name == ".." {
            if dir_path.is_empty() {
                return Ok(1);
            }
            let parent = Path::new(&dir_path)
                .parent()
                .map(|p| p.to_string_lossy().to_string())
                .unwrap_or_default();
            let mut guard = self.inodes.lock().unwrap();
            return Ok(guard.get_or_alloc(&parent, true));
        }

        let child = if dir_path.is_empty() {
            name.to_string()
        } else {
            format!("{dir_path}/{name}")
        };

        if self.staged.lock().unwrap().contains_key(&child) {
            let mut guard = self.inodes.lock().unwrap();
            return Ok(guard.get_or_alloc(&child, false));
        }

        let child_cl = child.clone();
        let found = self
            .with_readonly(move |zfs| {
                if let Ok(f) = zfs.get_entry(&child_cl) {
                    return Ok(Some((false, f.hardlink_id)));
                }
                if zfs.has_dir(&child_cl) {
                    Ok(Some((true, None)))
                } else {
                    Ok(None)
                }
            })
            .await?;

        match found {
            Some((is_d, Some(hl_id))) => {
                let mut guard = self.inodes.lock().unwrap();
                Ok(guard.register_with_id(&child, hl_id, is_d))
            }
            Some((is_d, None)) => {
                let mut guard = self.inodes.lock().unwrap();
                Ok(guard.get_or_alloc(&child, is_d))
            }
            None => Err(nfsstat3::NFS3ERR_NOENT),
        }
    }

    async fn getattr(&self, id: fileid3) -> std::result::Result<fattr3, nfsstat3> {
        let (vpath, _) = self.resolve_id(id).await?;
        self.attr_for_path(&vpath, id).await
    }

    async fn setattr(&self, id: fileid3, setattr: sattr3) -> std::result::Result<fattr3, nfsstat3> {
        let (vpath, is_dir) = self.resolve_id(id).await?;
        let new_uid = match setattr.uid {
            set_uid3::uid(u) => Some(u),
            set_uid3::Void => None,
        };
        let new_gid = match setattr.gid {
            set_gid3::gid(g) => Some(g),
            set_gid3::Void => None,
        };
        let new_mode = match setattr.mode {
            set_mode3::mode(m) => Some(m),
            set_mode3::Void => None,
        };
        let new_size = match setattr.size {
            set_size3::size(sz) => Some(sz),
            set_size3::Void => None,
        };

        // Fast path if file is currently staged.
        let existing_staged = self.staged.lock().unwrap().get(&vpath).cloned();
        if let Some(s) = existing_staged {
            if !is_dir && let Some(sz) = new_size {
                match &s.backing {
                    StagedBacking::LocalFile(tp) => {
                        if let Ok(f) = OpenOptions::new().write(true).open(tp) {
                            let _ = f.set_len(sz);
                        }
                    }
                    StagedBacking::Stream(state_arc) => {
                        let need_spill = {
                            let mut st = state_arc.lock().await;
                            if let Some(tp) = &st.spilled_path {
                                if let Ok(f) = OpenOptions::new().write(true).open(tp) {
                                    let _ = f.set_len(sz);
                                }
                                false
                            } else if sz == 0 {
                                drop(st);
                                Self::wait_for_uploader(state_arc).await;
                                let mut st = state_arc.lock().await;
                                st.writer = None;
                                st.pending_chunks.clear();
                                st.in_flight_chunk = None;
                                st.buf.clear();
                                st.written.clear();
                                st.uploaded_bytes = 0;
                                st.queued_bytes = 0;
                                st.sync_ram();
                                false
                            } else if sz >= st.queued_bytes {
                                let new_len = (sz - st.queued_bytes) as usize;
                                st.buf.resize(new_len, 0);
                                st.sync_ram();
                                false
                            } else {
                                true
                            }
                        };
                        if need_spill {
                            let tp = self.spill_stream_to_local(state_arc).await?;
                            if let Ok(f) = OpenOptions::new().write(true).open(&tp) {
                                let _ = f.set_len(sz);
                            }
                        }
                    }
                }
            }
            let staged_res = {
                let mut guard = self.staged.lock().unwrap();
                if let Some(cur) = guard.get_mut(&vpath) {
                    if let Some(u) = new_uid {
                        cur.uid = u;
                    }
                    if let Some(g) = new_gid {
                        cur.gid = g;
                    }
                    if let Some(m) = new_mode {
                        cur.mode = m;
                    }
                    if !is_dir && let Some(sz) = new_size {
                        cur.size = sz;
                    }
                    cur.seq += 1;
                    cur.mtime = current_nfstime();
                    Some((
                        cur.seq,
                        Self::make_attr(id, false, cur.size, cur.uid, cur.gid, cur.mode, cur.mtime),
                    ))
                } else {
                    None
                }
            };
            if let Some((seq, attr)) = staged_res {
                self.schedule_flush(vpath, seq);
                return Ok(attr);
            }
        }

        // Fast path for truncating an existing file to 0 bytes (e.g. `cat big.iso > existing`):
        // stage it directly as an empty direct stream so subsequent WRITEs never hit local disk.
        if !is_dir && new_size == Some(0) {
            let vp_cl = vpath.clone();
            let existing_meta = self
                .with_readonly(move |zfs| {
                    Ok(zfs.get_entry(&vp_cl).ok().map(|e| (e.uid, e.gid, e.mode)))
                })
                .await?;
            if let Some((orig_uid, orig_gid, orig_mode)) = existing_meta {
                let uid = new_uid.unwrap_or(orig_uid);
                let gid = new_gid.unwrap_or(orig_gid);
                let mode = new_mode.unwrap_or(orig_mode);
                let mtime = current_nfstime();
                let (seq, replaced) = {
                    let mut guard = self.staged.lock().unwrap();
                    let s = StagedFile {
                        backing: StagedBacking::Stream(Arc::new(AsyncMutex::new(
                            StreamState::new(
                                self.stream_chunk_bytes,
                                self.stream_ram_bytes.clone(),
                            ),
                        ))),
                        size: 0,
                        uid,
                        gid,
                        mode,
                        seq: 1,
                        mtime,
                    };
                    let old = guard.insert(vpath.clone(), s);
                    (1, old)
                };
                if let Some(old) = replaced {
                    old.cleanup_local_file();
                }
                bump_fs_change_seq();
                self.schedule_flush(vpath, seq);
                return Ok(Self::make_attr(id, false, 0, uid, gid, mode, mtime));
            }
        }

        if new_uid.is_none() && new_gid.is_none() && new_mode.is_none() && new_size.is_none() {
            return self.attr_for_path(&vpath, id).await;
        }

        let cfg = self.config_path.clone();
        let cache = self.read_cache.clone();
        let vp = vpath.clone();
        tokio::task::spawn_blocking(move || {
            Self::run_locked_write(&cfg, &cache, |zfs| {
                let target = if vp.is_empty() { "/" } else { &vp };

                if new_uid.is_some() || new_gid.is_some() {
                    let _ = zfs.chown(target, new_uid, new_gid);
                }
                if let Some(m) = new_mode {
                    let _ = zfs.chmod(target, m);
                }
                if !is_dir && let Some(sz) = new_size {
                    if sz == 0 {
                        zfs.put(target, &[]).map_err(|_| nfsstat3::NFS3ERR_IO)?;
                    } else {
                        let mut bytes = zfs.get(target).unwrap_or_default();
                        bytes.resize(sz as usize, 0);
                        zfs.put(target, &bytes).map_err(|_| nfsstat3::NFS3ERR_IO)?;
                    }
                }
                Self::attr_for_path_with_zfs(zfs, &vp, id, None)
            })
        })
        .await
        .map_err(|_| nfsstat3::NFS3ERR_IO)?
    }

    async fn read(
        &self,
        id: fileid3,
        offset: u64,
        count: u32,
    ) -> std::result::Result<(Vec<u8>, bool), nfsstat3> {
        let (vpath, is_dir) = self.resolve_id(id).await?;
        if is_dir {
            return Err(nfsstat3::NFS3ERR_ISDIR);
        }

        let staged_opt = self.staged.lock().unwrap().get(&vpath).cloned();
        if let Some(s) = staged_opt {
            if offset >= s.size {
                return Ok((Vec::new(), true));
            }
            let to_read = (count as u64).min(s.size - offset) as usize;
            let eof = offset + to_read as u64 >= s.size;
            match &s.backing {
                StagedBacking::LocalFile(tp) => {
                    let tp = tp.clone();
                    let buf = tokio::task::spawn_blocking(move || {
                        let mut file = File::open(&tp).map_err(|_| nfsstat3::NFS3ERR_IO)?;
                        let mut buf = vec![0u8; to_read];
                        file.seek(SeekFrom::Start(offset))
                            .and_then(|_| file.read_exact(&mut buf))
                            .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                        Ok::<_, nfsstat3>(buf)
                    })
                    .await
                    .map_err(|_| nfsstat3::NFS3ERR_IO)??;
                    return Ok((buf, eof));
                }
                StagedBacking::Stream(state_arc) => {
                    // If reading bytes that are already uploaded to cluster disks while the
                    // background uploader owns `writer`, wait briefly for the current chunk.
                    let needs_writer = {
                        let st = state_arc.lock().await;
                        st.spilled_path.is_none() && offset < st.uploaded_bytes && st.writer.is_none()
                    };
                    if needs_writer {
                        Self::wait_for_uploader(state_arc).await;
                    }
                    let mut st = state_arc.lock().await;
                    if st.committed {
                        drop(st);
                        // Stream just finished committing to ZilogFs; fall through to readonly read.
                    } else if let Some(tp) = st.spilled_path.clone() {
                        drop(st);
                        let buf = tokio::task::spawn_blocking(move || {
                            let mut file = File::open(&tp).map_err(|_| nfsstat3::NFS3ERR_IO)?;
                            let mut buf = vec![0u8; to_read];
                            file.seek(SeekFrom::Start(offset))
                                .and_then(|_| file.read_exact(&mut buf))
                                .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                            Ok::<_, nfsstat3>(buf)
                        })
                        .await
                        .map_err(|_| nfsstat3::NFS3ERR_IO)??;
                        return Ok((buf, eof));
                    } else {
                        let end = offset + to_read as u64;
                        let mut out = Vec::with_capacity(to_read);
                        // Region 1: already uploaded to cluster disks `[0 .. uploaded_bytes)`.
                        if offset < st.uploaded_bytes {
                            let uploaded_end = end.min(st.uploaded_bytes);
                            let want = (uploaded_end - offset) as usize;
                            if let Some(w) = st.writer.take() {
                                let (res, w_back) = tokio::task::spawn_blocking(move || {
                                    let r = w.read_uploaded_range(offset, want);
                                    (r, w)
                                })
                                .await
                                .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                                st.writer = Some(w_back);
                                let part = res.map_err(|_| nfsstat3::NFS3ERR_IO)?;
                                out.extend_from_slice(&part);
                            }
                        }
                        // Region 2: in-flight + pending chunks `[uploaded_bytes .. queued_bytes)`.
                        let mut cursor = st.uploaded_bytes;
                        if let Some(inflight) = &st.in_flight_chunk {
                            let c_end = cursor + inflight.len() as u64;
                            if c_end > offset && cursor < end {
                                let rs = offset.saturating_sub(cursor) as usize;
                                let re = (end.min(c_end) - cursor) as usize;
                                out.extend_from_slice(&inflight[rs..re]);
                            }
                            cursor = c_end;
                        }
                        for chunk in &st.pending_chunks {
                            let c_end = cursor + chunk.len() as u64;
                            if c_end > offset && cursor < end {
                                let rs = offset.saturating_sub(cursor) as usize;
                                let re = (end.min(c_end) - cursor) as usize;
                                out.extend_from_slice(&chunk[rs..re]);
                            }
                            cursor = c_end;
                        }
                        // Region 3: tail RAM buffer `[queued_bytes ..)`.
                        if end > st.queued_bytes {
                            let buf_start = offset.saturating_sub(st.queued_bytes) as usize;
                            let buf_end = (end - st.queued_bytes) as usize;
                            let avail_end = buf_end.min(st.buf.len());
                            if buf_start < avail_end {
                                out.extend_from_slice(&st.buf[buf_start..avail_end]);
                            }
                            if buf_end > avail_end {
                                out.resize(out.len() + (buf_end - avail_end), 0);
                            }
                        }
                        return Ok((out, eof));
                    }
                }
            }
        }

        self.with_readonly(move |zfs| {
            let total_size = zfs
                .get_entry(&vpath)
                .map_err(|_| nfsstat3::NFS3ERR_NOENT)?
                .size;
            let data = zfs
                .read_range(&vpath, offset, count as usize)
                .map_err(|_| nfsstat3::NFS3ERR_IO)?;
            let eof = offset.saturating_add(data.len() as u64) >= total_size;
            Ok((data, eof))
        })
        .await
    }

    async fn write(
        &self,
        id: fileid3,
        offset: u64,
        data: &[u8],
    ) -> std::result::Result<fattr3, nfsstat3> {
        let (vpath, is_dir) = self.resolve_id(id).await?;
        if is_dir {
            return Err(nfsstat3::NFS3ERR_ISDIR);
        }

        // Atomically look up `staged` and bump `seq` BEFORE doing any async work so an
        // in-flight `schedule_flush` cannot commit and remove `vpath` out from under this WRITE.
        let existing_stage = {
            let mut guard = self.staged.lock().unwrap();
            if let Some(s) = guard.get_mut(&vpath) {
                s.seq += 1;
                Some(s.clone())
            } else {
                None
            }
        };
        let stage = if let Some(s) = existing_stage {
            s
        } else {
            let cfg = self.config_path.clone();
            let vp = vpath.clone();
            let existing_meta = tokio::task::spawn_blocking(move || {
                let mut meta = (0u64, 0u32, 0u32, 0o644u32);
                ZilogFs::with_cached_readonly(&cfg, |zfs| {
                    if let Ok(entry) = zfs.get_entry(&vp) {
                        meta = (entry.size, entry.uid, entry.gid, entry.mode);
                    }
                    Ok(())
                })
                .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                Ok::<_, nfsstat3>(meta)
            })
            .await
            .map_err(|_| nfsstat3::NFS3ERR_IO)??;

            let (init_size, uid, gid, mode) = existing_meta;
            if init_size == 0 {
                // Brand-new or empty file: stream directly to cluster disks without local staging.
                let mut guard = self.staged.lock().unwrap();
                guard
                    .entry(vpath.clone())
                    .or_insert_with(|| StagedFile {
                        backing: StagedBacking::Stream(Arc::new(AsyncMutex::new(
                            StreamState::new(
                                self.stream_chunk_bytes,
                                self.stream_ram_bytes.clone(),
                            ),
                        ))),
                        size: 0,
                        uid,
                        gid,
                        mode,
                        seq: 1,
                        mtime: current_nfstime(),
                    })
                    .clone()
            } else {
                // Modifying an existing non-empty file in-place: hydrate to local staging file.
                let temp_path = self.alloc_stage_path();
                let cfg = self.config_path.clone();
                let vp = vpath.clone();
                let tp = temp_path.clone();
                tokio::task::spawn_blocking(move || {
                    let mut f = OpenOptions::new()
                        .create(true)
                        .truncate(true)
                        .read(true)
                        .write(true)
                        .open(&tp)
                        .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                    ZilogFs::with_cached_readonly(&cfg, |zfs| {
                        let _ = zfs.get_to_writer(&vp, &mut f);
                        Ok(())
                    })
                    .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                    Ok::<_, nfsstat3>(())
                })
                .await
                .map_err(|_| nfsstat3::NFS3ERR_IO)??;

                let (stage, lost_temp) = {
                    let mut guard = self.staged.lock().unwrap();
                    match guard.entry(vpath.clone()) {
                        std::collections::hash_map::Entry::Occupied(occ) => {
                            // Another concurrent WRITE raced to stage this file; discard our duplicate.
                            (occ.get().clone(), Some(temp_path))
                        }
                        std::collections::hash_map::Entry::Vacant(vac) => {
                            let s = vac.insert(StagedFile {
                                backing: StagedBacking::LocalFile(temp_path),
                                size: init_size,
                                uid,
                                gid,
                                mode,
                                seq: 1,
                                mtime: current_nfstime(),
                            });
                            (s.clone(), None)
                        }
                    }
                };
                if let Some(dup_path) = lost_temp {
                    let _ = fs::remove_file(&dup_path);
                }
                stage
            }
        };

        let new_end = offset + data.len() as u64;
        match &stage.backing {
            StagedBacking::LocalFile(tp) => {
                let tp = tp.clone();
                let data_owned = data.to_vec();
                tokio::task::spawn_blocking(move || {
                    // Do NOT use `.create(true)` here: if a concurrent flush just finished and
                    // removed the stage file, recreating it would leave an orphan file on disk.
                    let mut f = OpenOptions::new()
                        .read(true)
                        .write(true)
                        .open(&tp)
                        .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                    f.seek(SeekFrom::Start(offset))
                        .and_then(|_| f.write_all(&data_owned))
                        .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                    Ok::<_, nfsstat3>(())
                })
                .await
                .map_err(|_| nfsstat3::NFS3ERR_IO)??;
            }
            StagedBacking::Stream(state_arc) => {
                // Hard RAM & per-file queue backpressure without triggering unnecessary Linux
                // NFSv3 `NFS3ERR_JUKEBOX` 5-second backoff penalties:
                // - Allow up to 4 pending chunks and a 4-chunk window per file (still strictly
                //   bounded by `max_stream_ram_bytes`, e.g. 512 MiB).
                // - NEVER reject writes into the head chunk (`rel < chunk_bytes`), because those
                //   close out-of-order holes and unblock chunk draining!
                // - Wait up to 3000ms on `uploader_done` (well below the 10s `timeo=100` RPC
                //   timeout) so chunks drain smoothly; only return `NFS3ERR_JUKEBOX` as a true
                //   safety valve if still saturated after 3s.
                const MAX_PENDING_CHUNKS_PER_FILE: usize = 4;
                let deadline = tokio::time::Instant::now() + Duration::from_millis(3000);
                let action = loop {
                    let check = {
                        let mut st = state_arc.lock().await;
                        if st.committed {
                            return Err(nfsstat3::NFS3ERR_JUKEBOX);
                        }
                        if let Some(tp) = st.spilled_path.clone() {
                            Ok(Some(Ok(tp)))
                        } else if offset < st.queued_bytes {
                            // Random-offset overwrite into already-queued/streamed bytes: spill cleanly.
                            Ok(Some(Err(())))
                        } else {
                            let rel = (offset - st.queued_bytes) as usize;
                            let req_len = rel.saturating_add(data.len());
                            let max_buf_window = st.chunk_bytes.saturating_mul(4);
                            let grow_bytes = req_len.saturating_sub(st.buf.len()) as u64;
                            let cur_ram = self.stream_ram_bytes.load(Ordering::Relaxed);
                            let is_head_chunk = rel < st.chunk_bytes;
                            let over_global_ram = !is_head_chunk
                                && cur_ram.saturating_add(grow_bytes) > self.max_stream_ram_bytes;
                            let over_pending = !is_head_chunk
                                && st.pending_chunks.len() >= MAX_PENDING_CHUNKS_PER_FILE;
                            let over_window = req_len > max_buf_window;

                            if over_global_ram || over_pending || over_window {
                                Err(st.uploader_done.clone())
                            } else {
                                if req_len > st.buf.len() {
                                    st.buf.resize(req_len, 0);
                                }
                                st.buf[rel..req_len].copy_from_slice(data);
                                st.written.insert(offset, new_end);

                                // Queue every contiguous full chunk for async background upload
                                // so this WRITE RPC returns in < 1 ms without blocking on I/O.
                                while st.written.contiguous_len_from(st.queued_bytes)
                                    >= st.chunk_bytes as u64
                                {
                                    let chunk_len = st.chunk_bytes;
                                    let chunk: Vec<u8> = st.buf.drain(..chunk_len).collect();
                                    st.pending_chunks.push_back(chunk);
                                    let new_queued = st.queued_bytes + chunk_len as u64;
                                    st.queued_bytes = new_queued;
                                    st.written.advance_to(new_queued);
                                }
                                st.sync_ram();
                                if !st.pending_chunks.is_empty() && !st.uploader_active {
                                    st.uploader_active = true;
                                    Self::spawn_chunk_uploader(
                                        self.config_path.clone(),
                                        vpath.clone(),
                                        Arc::clone(state_arc),
                                        self.flush_sem.clone(),
                                    );
                                }
                                Ok(None)
                            }
                        }
                    };

                    match check {
                        Ok(res) => break res,
                        Err(notify) => {
                            let now = tokio::time::Instant::now();
                            if now >= deadline {
                                return Err(nfsstat3::NFS3ERR_JUKEBOX);
                            }
                            let _ = tokio::time::timeout(
                                (deadline - now).min(Duration::from_millis(50)),
                                notify.notified(),
                            )
                            .await;
                        }
                    }
                };

                if let Some(spill_or_tp) = action {
                    let tp = match spill_or_tp {
                        Ok(tp) => Some(tp),
                        Err(()) => {
                            if Self::is_identical_stream_retransmit(state_arc, offset, data).await? {
                                None
                            } else {
                                Some(self.spill_stream_to_local(state_arc).await?)
                            }
                        }
                    };
                    if let Some(tp) = tp {
                        let data_owned = data.to_vec();
                        tokio::task::spawn_blocking(move || {
                            let mut f = OpenOptions::new()
                                .read(true)
                                .write(true)
                                .open(&tp)
                                .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                            f.seek(SeekFrom::Start(offset))
                                .and_then(|_| f.write_all(&data_owned))
                                .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                            Ok::<_, nfsstat3>(())
                        })
                        .await
                        .map_err(|_| nfsstat3::NFS3ERR_IO)??;
                    }
                }
            }
        }

        let (seq, attr) = {
            let mut guard = self.staged.lock().unwrap();
            // If a concurrent flush already finished committing & removed `vpath` just before
            // we entered, ask the NFSv3 client to retry cleanly instead of failing with EIO.
            let Some(s) = guard.get_mut(&vpath) else {
                return Err(nfsstat3::NFS3ERR_JUKEBOX);
            };
            s.size = s.size.max(new_end);
            s.seq += 1;
            s.mtime = current_nfstime();
            (
                s.seq,
                Self::make_attr(id, false, s.size, s.uid, s.gid, s.mode, s.mtime),
            )
        };
        bump_fs_change_seq();
        self.schedule_flush(vpath, seq);
        Ok(attr)
    }

    async fn create(
        &self,
        dirid: fileid3,
        filename: &filename3,
        attr: sattr3,
    ) -> std::result::Result<(fileid3, fattr3), nfsstat3> {
        let (dir_path, is_dir) = self.resolve_id(dirid).await?;
        if !is_dir {
            return Err(nfsstat3::NFS3ERR_NOTDIR);
        }
        let name = std::str::from_utf8(filename.as_ref()).map_err(|_| nfsstat3::NFS3ERR_INVAL)?;
        let child = if dir_path.is_empty() {
            name.to_string()
        } else {
            format!("{dir_path}/{name}")
        };

        let mode = match attr.mode {
            set_mode3::mode(m) => m,
            set_mode3::Void => 0o644,
        };
        let uid = match attr.uid {
            set_uid3::uid(u) => u,
            set_uid3::Void => 0,
        };
        let gid = match attr.gid {
            set_gid3::gid(g) => g,
            set_gid3::Void => 0,
        };

        let mtime = current_nfstime();
        let (seq, replaced_stage) = {
            let mut guard = self.staged.lock().unwrap();
            let s = StagedFile {
                backing: StagedBacking::Stream(Arc::new(AsyncMutex::new(StreamState::new(
                    self.stream_chunk_bytes,
                    self.stream_ram_bytes.clone(),
                )))),
                size: 0,
                uid,
                gid,
                mode,
                seq: 1,
                mtime,
            };
            let old = guard.insert(child.clone(), s);
            (1, old)
        };
        if let Some(old) = replaced_stage {
            old.cleanup_local_file();
        }

        let fid = {
            let mut guard = self.inodes.lock().unwrap();
            guard.get_or_alloc(&child, false)
        };
        bump_fs_change_seq();
        self.schedule_flush(child, seq);
        Ok((fid, Self::make_attr(fid, false, 0, uid, gid, mode, mtime)))
    }

    async fn create_exclusive(
        &self,
        dirid: fileid3,
        filename: &filename3,
    ) -> std::result::Result<fileid3, nfsstat3> {
        let (fid, _) = self.create(dirid, filename, sattr3::default()).await?;
        Ok(fid)
    }

    async fn mkdir(
        &self,
        dirid: fileid3,
        dirname: &filename3,
    ) -> std::result::Result<(fileid3, fattr3), nfsstat3> {
        let (dir_path, is_dir) = self.resolve_id(dirid).await?;
        if !is_dir {
            return Err(nfsstat3::NFS3ERR_NOTDIR);
        }
        let name = std::str::from_utf8(dirname.as_ref()).map_err(|_| nfsstat3::NFS3ERR_INVAL)?;
        let child = if dir_path.is_empty() {
            name.to_string()
        } else {
            format!("{dir_path}/{name}")
        };

        let cfg = self.config_path.clone();
        let cache = self.read_cache.clone();
        let child_cl = child.clone();
        let dir_entry = tokio::task::spawn_blocking(move || {
            Self::run_locked_write(&cfg, &cache, |zfs| {
                zfs.mkdir(&child_cl).map_err(|_| nfsstat3::NFS3ERR_IO)
            })
        })
        .await
        .map_err(|_| nfsstat3::NFS3ERR_IO)??;

        bump_fs_change_seq();
        let fid = {
            let mut guard = self.inodes.lock().unwrap();
            guard.get_or_alloc(&child, true)
        };
        Ok((
            fid,
            Self::make_attr(
                fid,
                true,
                4096,
                dir_entry.uid,
                dir_entry.gid,
                dir_entry.mode,
                stable_default_nfstime(),
            ),
        ))
    }

    async fn remove(
        &self,
        dirid: fileid3,
        filename: &filename3,
    ) -> std::result::Result<(), nfsstat3> {
        let (dir_path, is_dir) = self.resolve_id(dirid).await?;
        if !is_dir {
            return Err(nfsstat3::NFS3ERR_NOTDIR);
        }
        let name = std::str::from_utf8(filename.as_ref()).map_err(|_| nfsstat3::NFS3ERR_INVAL)?;
        let child = if dir_path.is_empty() {
            name.to_string()
        } else {
            format!("{dir_path}/{name}")
        };

        let removed_stage = self.staged.lock().unwrap().remove(&child);
        if let Some(s) = &removed_stage {
            s.cleanup_local_file();
        }

        let cfg = self.config_path.clone();
        let cache = self.read_cache.clone();
        let child_cl = child.clone();
        let had_stage = removed_stage.is_some();
        tokio::task::spawn_blocking(move || {
            Self::run_locked_write(&cfg, &cache, |zfs| {
                if zfs.get_entry(&child_cl).is_ok() {
                    zfs.delete(&child_cl).map_err(|e| match e {
                        ZilogError::FileNotFound(_) => nfsstat3::NFS3ERR_NOENT,
                        ZilogError::PermissionDenied(_) => nfsstat3::NFS3ERR_ACCES,
                        _ => nfsstat3::NFS3ERR_IO,
                    })?;
                } else if !had_stage {
                    zfs.rmdir(&child_cl).map_err(|e| match e {
                        ZilogError::FileNotFound(_) => nfsstat3::NFS3ERR_NOENT,
                        ZilogError::InvalidPath(_) => nfsstat3::NFS3ERR_NOTEMPTY,
                        ZilogError::PermissionDenied(_) => nfsstat3::NFS3ERR_ACCES,
                        _ => nfsstat3::NFS3ERR_IO,
                    })?;
                }
                Ok(())
            })
        })
        .await
        .map_err(|_| nfsstat3::NFS3ERR_IO)??;

        bump_fs_change_seq();
        let mut guard = self.inodes.lock().unwrap();
        guard.remove_path(&child);
        Ok(())
    }

    async fn rename(
        &self,
        from_dirid: fileid3,
        from_filename: &filename3,
        to_dirid: fileid3,
        to_filename: &filename3,
    ) -> std::result::Result<(), nfsstat3> {
        let (from_dir, _) = self.resolve_id(from_dirid).await?;
        let (to_dir, _) = self.resolve_id(to_dirid).await?;
        let from_name =
            std::str::from_utf8(from_filename.as_ref()).map_err(|_| nfsstat3::NFS3ERR_INVAL)?;
        let to_name =
            std::str::from_utf8(to_filename.as_ref()).map_err(|_| nfsstat3::NFS3ERR_INVAL)?;

        let src = if from_dir.is_empty() {
            from_name.to_string()
        } else {
            format!("{from_dir}/{from_name}")
        };
        let dst = if to_dir.is_empty() {
            to_name.to_string()
        } else {
            format!("{to_dir}/{to_name}")
        };

        let staged_dst_removed = {
            let mut guard = self.staged.lock().unwrap();
            if let Some(mut s) = guard.remove(&src) {
                let old_dst = guard.remove(&dst);
                s.seq += 1;
                s.mtime = current_nfstime();
                let new_seq = s.seq;
                guard.insert(dst.clone(), s);
                drop(guard);
                if let Some(old) = old_dst {
                    old.cleanup_local_file();
                }
                bump_fs_change_seq();
                self.inodes.lock().unwrap().rename_path(&src, &dst);
                self.schedule_flush_with_delay(dst, new_seq, Duration::from_millis(100));
                return Ok(());
            }
            guard.remove(&dst)
        };
        if let Some(old_dst) = staged_dst_removed {
            old_dst.cleanup_local_file();
        }
        let cfg = self.config_path.clone();
        let write_cache = self.read_cache.clone();
        let src_cl = src.clone();
        let dst_cl = dst.clone();
        tokio::task::spawn_blocking(move || {
            Self::run_locked_write(&cfg, &write_cache, |zfs| {
                zfs.rename(&src_cl, &dst_cl).map_err(|e| {
                    eprintln!("NFS rename({src_cl} -> {dst_cl}) failed: {e}");
                    match e {
                        ZilogError::FileNotFound(_) => nfsstat3::NFS3ERR_NOENT,
                        ZilogError::PermissionDenied(_) => nfsstat3::NFS3ERR_ACCES,
                        _ => nfsstat3::NFS3ERR_IO,
                    }
                })?;
                Ok(())
            })
        })
        .await
        .map_err(|_| nfsstat3::NFS3ERR_IO)??;

        bump_fs_change_seq();
        let mut guard = self.inodes.lock().unwrap();
        guard.rename_path(&src, &dst);
        Ok(())
    }

    async fn readdir(
        &self,
        dirid: fileid3,
        start_after: fileid3,
        max_entries: usize,
    ) -> std::result::Result<ReadDirResult, nfsstat3> {
        let (dir_path, is_dir) = self.resolve_id(dirid).await?;
        if !is_dir {
            return Err(nfsstat3::NFS3ERR_NOTDIR);
        }

        let prefix = if dir_path.is_empty() {
            String::new()
        } else {
            format!("{dir_path}/")
        };

        // Only copy the staged entries that live directly in this directory.
        let staged_snapshot: Vec<(String, (u64, u32, u32, u32, Option<u64>, u32, bool))> = {
            let guard = self.staged.lock().unwrap();
            guard
                .iter()
                .filter_map(|(vpath, s)| {
                    let rel = if prefix.is_empty() {
                        vpath.as_str()
                    } else {
                        vpath.strip_prefix(&prefix)?
                    };
                    (!rel.contains('/') && !rel.is_empty())
                        .then(|| (rel.to_string(), (s.size, s.uid, s.gid, s.mode, None, 1, false)))
                })
                .collect()
        };
        let has_staged_here = !staged_snapshot.is_empty();

        let cur_ver = self
            .with_readonly(|zfs| Ok(zfs.metadata_version()))
            .await?;

        let cached_entries = if !has_staged_here {
            let guard = self.dir_cache.lock().unwrap();
            if guard.0 == cur_ver {
                guard.1.get(&dir_path).cloned()
            } else {
                None
            }
        } else {
            None
        };

        let all_entries: Arc<Vec<CachedDirEntry>> = if let Some(entries) = cached_entries {
            entries
        } else {
            let prefix_cl = prefix.clone();
            let hl_counts = self.hardlink_counts.clone();
            let (child_dirs, mut child_files_map) = self
                .with_readonly(move |zfs| {
                    let mut child_dirs = BTreeSet::new();
                    let mut seen_sub = std::collections::HashSet::new();
                    let mut child_files = HashMap::new();

                    for d in zfs.list_dirs_with_prefix(&prefix_cl) {
                        if d.virtual_path.is_empty() {
                            continue;
                        }
                        let rel = if prefix_cl.is_empty() {
                            d.virtual_path.as_str()
                        } else if let Some(rest) = d.virtual_path.strip_prefix(&prefix_cl) {
                            rest
                        } else {
                            continue;
                        };
                        let first = rel.split('/').next().unwrap_or("");
                        if !first.is_empty() && seen_sub.insert(first.to_string()) {
                            let full_dir = if prefix_cl.is_empty() {
                                first.to_string()
                            } else {
                                format!("{prefix_cl}{first}")
                            };
                            let dm = zfs.get_dir_entry(&full_dir);
                            child_dirs.insert((first.to_string(), dm.uid, dm.gid, dm.mode));
                        }
                    }

                    for f in zfs.list_files_with_prefix(&prefix_cl) {
                        let rel = if prefix_cl.is_empty() {
                            f.virtual_path.as_str()
                        } else if let Some(rest) = f.virtual_path.strip_prefix(&prefix_cl) {
                            rest
                        } else {
                            continue;
                        };
                        if let Some((sub, _)) = rel.split_once('/') {
                            if seen_sub.insert(sub.to_string()) {
                                let full_dir = if prefix_cl.is_empty() {
                                    sub.to_string()
                                } else {
                                    format!("{prefix_cl}{sub}")
                                };
                                let dm = zfs.get_dir_entry(&full_dir);
                                child_dirs.insert((sub.to_string(), dm.uid, dm.gid, dm.mode));
                            }
                        } else {
                            let nlink = match f.hardlink_id {
                                Some(hl_id) => Self::hardlink_nlink(&hl_counts, zfs, hl_id),
                                None => 1,
                            };
                            child_files.insert(
                                rel.to_string(),
                                (
                                    f.size,
                                    f.uid,
                                    f.gid,
                                    f.mode,
                                    f.hardlink_id,
                                    nlink,
                                    f.symlink_target.is_some(),
                                ),
                            );
                        }
                    }

                    Ok((child_dirs, child_files))
                })
                .await?;

            for (rel, v) in staged_snapshot {
                child_files_map.insert(rel, v);
            }

            let mut entries = Vec::with_capacity(child_dirs.len() + child_files_map.len());
            {
                let mut guard = self.inodes.lock().unwrap();
                let mut seen_dirs = BTreeSet::new();
                for (dname, uid, gid, mode) in child_dirs {
                    if !seen_dirs.insert(dname.clone()) {
                        continue;
                    }
                    let full = if prefix.is_empty() {
                        dname.clone()
                    } else {
                        format!("{prefix}{dname}")
                    };
                    let fid = guard.get_or_alloc(&full, true);
                    entries.push(CachedDirEntry {
                        fileid: fid,
                        name: dname.into_bytes(),
                        attr: Self::make_attr(
                            fid,
                            true,
                            4096,
                            uid,
                            gid,
                            mode,
                            stable_default_nfstime(),
                        ),
                    });
                }
                for (fname, (sz, uid, gid, mode, hl_id, nlink, is_symlink)) in child_files_map {
                    let full = if prefix.is_empty() {
                        fname.clone()
                    } else {
                        format!("{prefix}{fname}")
                    };
                    let fid = match hl_id {
                        Some(id) => guard.register_with_id(&full, id, false),
                        None => guard.get_or_alloc(&full, false),
                    };
                    let ftype = if is_symlink {
                        ftype3::NF3LNK
                    } else {
                        ftype3::NF3REG
                    };
                    entries.push(CachedDirEntry {
                        fileid: fid,
                        name: fname.into_bytes(),
                        attr: Self::make_attr_ext(
                            fid,
                            ftype,
                            nlink,
                            sz,
                            uid,
                            gid,
                            mode,
                            stable_default_nfstime(),
                        ),
                    });
                }
            }

            // Sort by `(fileid, name)` so cookies are strictly monotonic and any same-directory
            // hardlinks (sharing `fileid`) stay adjacent.
            entries.sort_unstable_by(|a, b| a.fileid.cmp(&b.fileid).then_with(|| a.name.cmp(&b.name)));

            let arc_entries = Arc::new(entries);
            if !has_staged_here {
                let mut guard = self.dir_cache.lock().unwrap();
                if guard.0 != cur_ver {
                    guard.0 = cur_ver;
                    guard.1.clear();
                } else if guard.1.len() >= 256 {
                    // Bound directory listing cache so browsing large trees cannot grow RSS unbounded.
                    guard.1.clear();
                }
                guard.1.insert(dir_path.clone(), Arc::clone(&arc_entries));
            }
            arc_entries
        };

        let start_idx = if start_after == 0 {
            0
        } else {
            all_entries.partition_point(|e| e.fileid <= start_after)
        };

        let mut take_n = max_entries.min(all_entries.len().saturating_sub(start_idx));
        // Never split a page in the middle of same-directory hardlinks sharing the same cookie/fileid.
        while take_n > 0 && start_idx + take_n < all_entries.len() {
            if all_entries[start_idx + take_n].fileid == all_entries[start_idx + take_n - 1].fileid {
                take_n += 1;
            } else {
                break;
            }
        }
        let end = start_idx + take_n >= all_entries.len();
        let slice: Vec<NfsDirEntry> = all_entries
            .iter()
            .skip(start_idx)
            .take(take_n)
            .map(|e| NfsDirEntry {
                fileid: e.fileid,
                name: e.name.clone().into(),
                attr: e.attr,
            })
            .collect();

        Ok(ReadDirResult {
            entries: slice,
            end,
        })
    }

    async fn symlink(
        &self,
        dirid: fileid3,
        linkname: &filename3,
        symlink: &nfspath3,
        attr: &sattr3,
    ) -> std::result::Result<(fileid3, fattr3), nfsstat3> {
        let (dir_path, is_dir) = self.resolve_id(dirid).await?;
        if !is_dir {
            return Err(nfsstat3::NFS3ERR_NOTDIR);
        }
        let name = std::str::from_utf8(linkname.as_ref()).map_err(|_| nfsstat3::NFS3ERR_INVAL)?;
        if name.is_empty() || name.contains('/') || name == "." || name == ".." {
            return Err(nfsstat3::NFS3ERR_INVAL);
        }
        let target = std::str::from_utf8(symlink.as_ref())
            .map_err(|_| nfsstat3::NFS3ERR_INVAL)?
            .to_string();
        let vpath = if dir_path.is_empty() {
            name.to_string()
        } else {
            format!("{dir_path}/{name}")
        };
        let uid = match attr.uid {
            nfsserve::nfs::set_uid3::uid(u) => u,
            _ => 0,
        };
        let gid = match attr.gid {
            nfsserve::nfs::set_gid3::gid(g) => g,
            _ => 0,
        };
        let mode = match attr.mode {
            nfsserve::nfs::set_mode3::mode(m) => m & 0o7777,
            _ => 0o777,
        };

        let cfg = self.config_path.clone();
        let cache = self.read_cache.clone();
        let vp = vpath.clone();
        let entry = tokio::task::spawn_blocking(move || {
            Self::run_locked_write(&cfg, &cache, |zfs| {
                zfs.create_symlink(&vp, &target, uid, gid, mode)
                    .map_err(|e| match e {
                        crate::error::ZilogError::InvalidPath(_) => nfsstat3::NFS3ERR_EXIST,
                        _ => nfsstat3::NFS3ERR_IO,
                    })
            })
        })
        .await
        .map_err(|_| nfsstat3::NFS3ERR_IO)??;

        bump_fs_change_seq();
        let fid = {
            let mut guard = self.inodes.lock().unwrap();
            guard.get_or_alloc(&vpath, false)
        };
        let fattr = Self::make_attr_ext(
            fid,
            ftype3::NF3LNK,
            1,
            entry.size,
            entry.uid,
            entry.gid,
            entry.mode,
            current_nfstime(),
        );
        Ok((fid, fattr))
    }

    async fn readlink(&self, id: fileid3) -> std::result::Result<nfspath3, nfsstat3> {
        let (vpath, is_dir) = self.resolve_id(id).await?;
        if is_dir {
            return Err(nfsstat3::NFS3ERR_INVAL);
        }
        let target = self
            .with_readonly(move |zfs| {
                let entry = zfs.get_entry(&vpath).map_err(|_| nfsstat3::NFS3ERR_NOENT)?;
                entry.symlink_target.clone().ok_or(nfsstat3::NFS3ERR_INVAL)
            })
            .await?;
        Ok(nfspath3::from(target.into_bytes()))
    }

    async fn link(
        &self,
        file_id: fileid3,
        dirid: fileid3,
        linkname: &filename3,
    ) -> std::result::Result<fattr3, nfsstat3> {
        let (src_vpath, src_is_dir) = self.resolve_id(file_id).await?;
        if src_is_dir {
            return Err(nfsstat3::NFS3ERR_ISDIR);
        }
        let (dir_path, dst_is_dir) = self.resolve_id(dirid).await?;
        if !dst_is_dir {
            return Err(nfsstat3::NFS3ERR_NOTDIR);
        }
        let name = std::str::from_utf8(linkname.as_ref()).map_err(|_| nfsstat3::NFS3ERR_INVAL)?;
        if name.is_empty() || name.contains('/') || name == "." || name == ".." {
            return Err(nfsstat3::NFS3ERR_INVAL);
        }
        let dst_vpath = if dir_path.is_empty() {
            name.to_string()
        } else {
            format!("{dir_path}/{name}")
        };
        if dst_vpath == src_vpath {
            return Err(nfsstat3::NFS3ERR_EXIST);
        }

        // If the source file was just written and is still buffered in `self.staged`, flush it
        // first (bounded by `flush_sem`) so its blocks are committed before linking.
        self.flush_staged_now(&src_vpath).await?;

        let cfg = self.config_path.clone();
        let cache = self.read_cache.clone();
        let src_cl = src_vpath.clone();
        let dst_cl = dst_vpath.clone();
        let hl_counts = self.hardlink_counts.clone();
        let (hl_id, fattr) = tokio::task::spawn_blocking(move || {
            Self::run_locked_write(&cfg, &cache, |zfs| {
                let entry = zfs.hardlink(&src_cl, &dst_cl).map_err(|e| match e {
                    crate::error::ZilogError::FileNotFound(_) => nfsstat3::NFS3ERR_NOENT,
                    crate::error::ZilogError::InvalidPath(_) => nfsstat3::NFS3ERR_EXIST,
                    _ => nfsstat3::NFS3ERR_IO,
                })?;
                let hl_id = entry
                    .hardlink_id
                    .unwrap_or_else(|| path_to_fileid(&src_cl));
                let nlink = Self::hardlink_nlink(&hl_counts, zfs, hl_id);
                let ftype = if entry.symlink_target.is_some() {
                    ftype3::NF3LNK
                } else {
                    ftype3::NF3REG
                };
                Ok((
                    hl_id,
                    Self::make_attr_ext(
                        hl_id,
                        ftype,
                        nlink,
                        entry.size,
                        entry.uid,
                        entry.gid,
                        entry.mode,
                        stable_default_nfstime(),
                    ),
                ))
            })
        })
        .await
        .map_err(|_| nfsstat3::NFS3ERR_IO)??;

        bump_fs_change_seq();
        {
            let mut guard = self.inodes.lock().unwrap();
            guard.register_with_id(&src_vpath, hl_id, false);
            guard.register_with_id(&dst_vpath, hl_id, false);
        }
        Ok(fattr)
    }

    async fn check_policy(
        &self,
        id: fileid3,
        auth: &nfsserve::rpc::auth_unix,
        needed: u32,
    ) -> Option<bool> {
        if auth.uid == 0 {
            return Some(true);
        }
        let (vpath, _) = self.resolve_id(id).await.ok()?;
        let (user_name, groups) =
            crate::policy::resolve_caller_groups(auth.uid, auth.gid, &auth.gids);
        let caller = crate::policy::Caller {
            user: user_name.as_deref(),
            uid: Some(auth.uid),
            groups: &groups,
        };
        let mut perms = Vec::with_capacity(3);
        // NFSv3 access bits: READ=0x01, LOOKUP=0x02, MODIFY=0x04, EXTEND=0x08, DELETE=0x10, EXECUTE=0x20
        if (needed & 0x01) != 0 {
            perms.push(crate::policy::Perm::Read);
        }
        if (needed & (0x04 | 0x08 | 0x10)) != 0 {
            perms.push(crate::policy::Perm::Write);
        }
        if (needed & (0x02 | 0x20)) != 0 {
            perms.push(crate::policy::Perm::Execute);
        }
        if perms.is_empty() {
            return None;
        }
        let mut saw_allow = false;
        let mut saw_no_policy = false;
        for perm in perms {
            match crate::policy::PolicyStore::evaluate_cached(
                &self.config_path,
                &caller,
                &vpath,
                perm,
            ) {
                crate::policy::PolicyDecision::Deny => return Some(false),
                crate::policy::PolicyDecision::Allow => saw_allow = true,
                crate::policy::PolicyDecision::NoPolicy => saw_no_policy = true,
            }
        }
        if saw_allow && !saw_no_policy {
            Some(true)
        } else {
            None
        }
    }
}

/// Runs a pure-Rust NFSv3 server on `listen` (e.g. `0.0.0.0:2049`) backed by `ZilogFs`.
pub fn serve_nfs(listen: &str, config_path: &Path) -> Result<()> {
    let _ = ZilogFs::open_readonly(config_path)?;
    // Cap blocking thread pool (default is 512) so heavy NFS bursts cannot spawn hundreds of
    // OS threads and spike load average / freeze the host.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .max_blocking_threads(32)
        .build()?;
    let cfg = config_path.to_path_buf();
    let listen_owned = listen.to_string();

    rt.block_on(async move {
        let fs_impl = ZilogNfs::new(cfg);
        let listener = NFSTcpListener::bind(&listen_owned, fs_impl)
            .await
            .map_err(|e| ZilogError::RemoteError(format!("NFS bind failed on {listen_owned}: {e}")))?;
        println!("zilog-FS NFSv3 server listening on {listen_owned}");
        listener
            .handle_forever()
            .await
            .map_err(|e| ZilogError::RemoteError(format!("NFS serve error: {e}")))?;
        Ok(())
    })
}
