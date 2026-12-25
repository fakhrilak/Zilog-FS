use crate::error::{Result, ZilogError};
use crate::fs::ZilogFs;
use crate::metadata::ClusterMetadata;
use async_trait::async_trait;
use nfsserve::nfs::{
    fattr3, fileid3, filename3, ftype3, nfs_fh3, nfspath3, nfsstat3, nfstime3, sattr3, set_gid3,
    set_mode3, set_size3, set_uid3, specdata3,
};
use nfsserve::tcp::{NFSTcp, NFSTcpListener};
use nfsserve::vfs::{DirEntry as NfsDirEntry, NFSFileSystem, ReadDirResult, VFSCapabilities};
use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::RwLock as AsyncRwLock;
use std::time::{Duration, SystemTime};

static STAGE_INSTANCE_SEQ: AtomicU64 = AtomicU64::new(1);
static FS_CHANGE_SEQ: AtomicU64 = AtomicU64::new(1);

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
    if vpath.is_empty() {
        return 1;
    }
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in vpath.as_bytes() {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    // Keep bit 63 (and 62) clear so NFSv3 cookies stay positive signed `loff_t` on Linux clients.
    let masked = hash & 0x3FFF_FFFF_FFFF_FFFF;
    if masked <= 1 { masked + 2 } else { masked }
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
        self.path_to_id.insert(vpath.to_string(), id);
        self.id_to_path.insert(id, (vpath.to_string(), is_dir));
        id
    }

    fn remove_path(&mut self, vpath: &str) {
        if let Some(id) = self.path_to_id.remove(vpath) {
            self.id_to_path.remove(&id);
        } else {
            let id = path_to_fileid(vpath);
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

#[derive(Clone)]
struct StagedFile {
    temp_path: PathBuf,
    size: u64,
    uid: u32,
    gid: u32,
    mode: u32,
    seq: u64,
    mtime: nfstime3,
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
/// Uses a local staging file for incoming NFS `WRITE`s (flushed once on `RENAME` or after a
/// 2s write idle debounce) and runs all `ZilogFs` I/O on `tokio::task::spawn_blocking` so
/// `ls` (`readdir`/`getattr`/`lookup`) stays fast even during large uploads.
pub struct ZilogNfs {
    config_path: PathBuf,
    inodes: Arc<Mutex<InodeTable>>,
    stage_dir: PathBuf,
    staged: Arc<Mutex<HashMap<String, StagedFile>>>,
    next_stage_file: Arc<AtomicU64>,
    read_cache: Arc<AsyncRwLock<Option<CachedReadState>>>,
    dir_cache: Arc<Mutex<(u64, DirListingCache)>>,
    id_index: Arc<Mutex<(u64, HashMap<fileid3, (String, bool)>)>>,
}

impl ZilogNfs {
    pub fn new(config_path: impl AsRef<Path>) -> Self {
        let inst = STAGE_INSTANCE_SEQ.fetch_add(1, Ordering::Relaxed);
        let base_tmp = crate::config::ZilogConfig::load(config_path.as_ref())
            .ok()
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
            read_cache: Arc::new(AsyncRwLock::new(None)),
            dir_cache: Arc::new(Mutex::new((0, HashMap::new()))),
            id_index: Arc::new(Mutex::new((u64::MAX, HashMap::new()))),
        }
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
                            idx.1.entry(path_to_fileid(&f.virtual_path))
                                .or_insert((f.virtual_path.clone(), false));
                        }
                        idx.0 = zfs.metadata_version();
                    }
                }
                Ok(idx.1.get(&id).cloned())
            })
            .await?;
        if let Some((vpath, is_dir)) = found {
            let mut inodes = self.inodes.lock().unwrap();
            inodes.get_or_alloc(&vpath, is_dir);
            return Ok((vpath, is_dir));
        }
        Err(nfsstat3::NFS3ERR_NOENT)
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
        fattr3 {
            ftype: if is_dir { ftype3::NF3DIR } else { ftype3::NF3REG },
            mode,
            nlink: if is_dir { 2 } else { 1 },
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
        self.with_readonly(move |zfs| Self::attr_for_path_with_zfs(zfs, &vp, id))
            .await
    }

    fn attr_for_path_with_zfs(
        zfs: &ZilogFs,
        vpath: &str,
        id: fileid3,
    ) -> std::result::Result<fattr3, nfsstat3> {
        let file_mtime = stable_default_nfstime();
        let d_mtime = dir_nfstime(zfs.metadata_version());
        if vpath.is_empty() {
            let d = zfs.get_dir_entry("/");
            return Ok(Self::make_attr(id, true, 4096, d.uid, d.gid, d.mode, d_mtime));
        }
        if let Ok(f) = zfs.get_entry(vpath) {
            return Ok(Self::make_attr(id, false, f.size, f.uid, f.gid, f.mode, file_mtime));
        }
        if zfs.has_dir(vpath) {
            let d = zfs.get_dir_entry(vpath);
            return Ok(Self::make_attr(id, true, 4096, d.uid, d.gid, d.mode, d_mtime));
        }
        Err(nfsstat3::NFS3ERR_NOENT)
    }

    fn alloc_stage_path(&self) -> PathBuf {
        let n = self.next_stage_file.fetch_add(1, Ordering::Relaxed);
        self.stage_dir.join(format!("stage-{n}.bin"))
    }

    fn schedule_flush(&self, vpath: String, seq: u64) {
        // All files (including dotfiles like `.cargo-lock`) flush after the 2s idle debounce.
        // A later RENAME of an already-flushed file is handled by `zfs.rename`.
        let cfg = self.config_path.clone();
        let staged_map = self.staged.clone();
        let write_cache = self.read_cache.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(2000)).await;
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
            let vp = vpath.clone();
            let tp = s.temp_path.clone();
            let res = tokio::task::spawn_blocking(move || {
                let _ = &write_cache;
                ZilogFs::put_file_shared(&cfg, &vp, &tp, s.uid, s.gid, s.mode)
                    .map(|_| ())
                    .map_err(|_| nfsstat3::NFS3ERR_IO)
            })
            .await;

            if matches!(res, Ok(Ok(()))) {
                let mut guard = staged_map.lock().unwrap();
                if let Some(cur) = guard.get(&vpath)
                    && cur.seq == seq
                {
                    guard.remove(&vpath);
                    let _ = fs::remove_file(&s.temp_path);
                }
            }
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
        let found_is_dir = self
            .with_readonly(move |zfs| {
                if zfs.get_entry(&child_cl).is_ok() {
                    return Ok(Some(false));
                }
                if zfs.has_dir(&child_cl) {
                    Ok(Some(true))
                } else {
                    Ok(None)
                }
            })
            .await?;

        match found_is_dir {
            Some(is_d) => {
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
        let staged_res = {
            let mut guard = self.staged.lock().unwrap();
            if let Some(s) = guard.get_mut(&vpath) {
                if let Some(u) = new_uid {
                    s.uid = u;
                }
                if let Some(g) = new_gid {
                    s.gid = g;
                }
                if let Some(m) = new_mode {
                    s.mode = m;
                }
                if !is_dir && let Some(sz) = new_size {
                    if let Ok(f) = OpenOptions::new().write(true).open(&s.temp_path) {
                        let _ = f.set_len(sz);
                    }
                    s.size = sz;
                }
                s.seq += 1;
                s.mtime = current_nfstime();
                Some((
                    s.seq,
                    Self::make_attr(id, false, s.size, s.uid, s.gid, s.mode, s.mtime),
                ))
            } else {
                None
            }
        };
        if let Some((seq, attr)) = staged_res {
            self.schedule_flush(vpath, seq);
            return Ok(attr);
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
                Self::attr_for_path_with_zfs(zfs, &vp, id)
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

        if let Some(s) = self.staged.lock().unwrap().get(&vpath).cloned() {
            let mut file = File::open(&s.temp_path).map_err(|_| nfsstat3::NFS3ERR_IO)?;
            if offset >= s.size {
                return Ok((Vec::new(), true));
            }
            let to_read = (count as u64).min(s.size - offset) as usize;
            let mut buf = vec![0u8; to_read];
            file.seek(SeekFrom::Start(offset))
                .and_then(|_| file.read_exact(&mut buf))
                .map_err(|_| nfsstat3::NFS3ERR_IO)?;
            let eof = offset + to_read as u64 >= s.size;
            return Ok((buf, eof));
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

        let existing_stage = self.staged.lock().unwrap().get(&vpath).cloned();
        let stage = if let Some(s) = existing_stage {
            s
        } else {
            let temp_path = self.alloc_stage_path();
            let cfg = self.config_path.clone();
            let vp = vpath.clone();
            let tp = temp_path.clone();
            let (init_size, uid, gid, mode) = tokio::task::spawn_blocking(move || {
                let mut f = OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .read(true)
                    .write(true)
                    .open(&tp)
                    .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                let mut meta = (0u64, 0u32, 0u32, 0o644u32);
                ZilogFs::with_cached_readonly(&cfg, |zfs| {
                    if let Ok(entry) = zfs.get_entry(&vp) {
                        if entry.size > 0 {
                            let _ = zfs.get_to_writer(&vp, &mut f);
                        }
                        meta = (entry.size, entry.uid, entry.gid, entry.mode);
                    }
                    Ok(())
                })
                .map_err(|_| nfsstat3::NFS3ERR_IO)?;
                Ok::<_, nfsstat3>(meta)
            })
            .await
            .map_err(|_| nfsstat3::NFS3ERR_IO)??;

            let mut guard = self.staged.lock().unwrap();
            guard
                .entry(vpath.clone())
                .or_insert_with(|| StagedFile {
                    temp_path,
                    size: init_size,
                    uid,
                    gid,
                    mode,
                    seq: 1,
                    mtime: current_nfstime(),
                })
                .clone()
        };

        let tp = stage.temp_path.clone();
        let data_owned = data.to_vec();
        let new_end = tokio::task::spawn_blocking(move || {
            let mut f = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .open(&tp)
                .map_err(|_| nfsstat3::NFS3ERR_IO)?;
            f.seek(SeekFrom::Start(offset))
                .and_then(|_| f.write_all(&data_owned))
                .map_err(|_| nfsstat3::NFS3ERR_IO)?;
            Ok::<_, nfsstat3>(offset + data_owned.len() as u64)
        })
        .await
        .map_err(|_| nfsstat3::NFS3ERR_IO)??;

        let (seq, attr) = {
            let mut guard = self.staged.lock().unwrap();
            let s = guard.get_mut(&vpath).ok_or(nfsstat3::NFS3ERR_IO)?;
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

        let temp_path = self.alloc_stage_path();
        let _ = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temp_path)
            .map_err(|_| nfsstat3::NFS3ERR_IO)?;

        let mtime = current_nfstime();
        let seq = {
            let mut guard = self.staged.lock().unwrap();
            let s = StagedFile {
                temp_path,
                size: 0,
                uid,
                gid,
                mode,
                seq: 1,
                mtime,
            };
            guard.insert(child.clone(), s);
            1
        };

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
            let _ = fs::remove_file(&s.temp_path);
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

        let (staged_src, staged_dst) = {
            let mut guard = self.staged.lock().unwrap();
            (guard.remove(&src), guard.remove(&dst))
        };
        if let Some(old_dst) = staged_dst {
            let _ = fs::remove_file(&old_dst.temp_path);
        }
        let cfg = self.config_path.clone();
        let write_cache = self.read_cache.clone();
        let src_cl = src.clone();
        let dst_cl = dst.clone();
        tokio::task::spawn_blocking(move || {
            let staged_put = if let Some(s) = &staged_src {
                ZilogFs::put_file_shared(&cfg, &dst_cl, &s.temp_path, s.uid, s.gid, s.mode)
                    .map_err(|e| {
                        eprintln!(
                            "NFS rename staged put({src_cl} -> {dst_cl}, tmp={}) failed: {e}",
                            s.temp_path.display()
                        );
                        nfsstat3::NFS3ERR_IO
                    })?;
                let _ = fs::remove_file(&s.temp_path);
                true
            } else {
                false
            };
            if staged_put {
                // Common case (`f.tmp -> f`): `src` was never flushed to ZilogFs, so skip the
                // extra cluster lock + write lock entirely.
                let src_in_zfs = ZilogFs::with_cached_readonly(&cfg, |zfs| {
                    Ok(zfs.get_entry(&src_cl).is_ok())
                })
                .unwrap_or(false);
                if src_in_zfs {
                    let _ = Self::run_locked_write(&cfg, &write_cache, |zfs| {
                        let _ = zfs.delete_permanent(&src_cl);
                        Ok(())
                    });
                }
                return Ok(());
            }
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
        let staged_snapshot: Vec<(String, (u64, u32, u32, u32))> = {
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
                        .then(|| (rel.to_string(), (s.size, s.uid, s.gid, s.mode)))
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
                            child_files.insert(rel.to_string(), (f.size, f.uid, f.gid, f.mode));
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
                for (fname, (sz, uid, gid, mode)) in child_files_map {
                    let full = if prefix.is_empty() {
                        fname.clone()
                    } else {
                        format!("{prefix}{fname}")
                    };
                    let fid = guard.get_or_alloc(&full, false);
                    entries.push(CachedDirEntry {
                        fileid: fid,
                        name: fname.into_bytes(),
                        attr: Self::make_attr(
                            fid,
                            false,
                            sz,
                            uid,
                            gid,
                            mode,
                            stable_default_nfstime(),
                        ),
                    });
                }
            }

            // Sort by `fileid` (which is the NFSv3 cookie on the wire) so cookies are strictly
            // monotonic and pagination survives concurrent deletions (e.g. `rm -rf`) cleanly.
            entries.sort_unstable_by_key(|e| e.fileid);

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

        let end = start_idx + max_entries >= all_entries.len();
        let slice: Vec<NfsDirEntry> = all_entries
            .iter()
            .skip(start_idx)
            .take(max_entries)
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
        _dirid: fileid3,
        _linkname: &filename3,
        _symlink: &nfspath3,
        _attr: &sattr3,
    ) -> std::result::Result<(fileid3, fattr3), nfsstat3> {
        Err(nfsstat3::NFS3ERR_NOTSUPP)
    }

    async fn readlink(&self, _id: fileid3) -> std::result::Result<nfspath3, nfsstat3> {
        Err(nfsstat3::NFS3ERR_NOTSUPP)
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
    let rt = tokio::runtime::Runtime::new()?;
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
