use crate::config::DiskConfig;
use crate::error::Result;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const META_FILE: &str = "zilog.meta";

/// Per-disk block allocator state.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DiskAllocator {
    pub next_block: u64,
    #[serde(default)]
    pub free_blocks: Vec<u64>,
}

impl DiskAllocator {
    /// Allocates `count` block IDs, reusing freed blocks first.
    pub fn allocate(&mut self, count: usize) -> Vec<u64> {
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            if let Some(id) = self.free_blocks.pop() {
                out.push(id);
            } else {
                out.push(self.next_block);
                self.next_block += 1;
            }
        }
        out
    }

    /// Returns freed block IDs back to the allocator pool.
    pub fn free(&mut self, blocks: &[u64]) {
        self.free_blocks.extend_from_slice(blocks);
    }

    /// Reclaims trailing free blocks at the end of `zilog.blk` and returns the new `next_block`.
    pub fn compact_tail(&mut self) -> u64 {
        if self.free_blocks.is_empty() {
            return self.next_block;
        }
        let mut free_set: std::collections::HashSet<u64> = self.free_blocks.drain(..).collect();
        while self.next_block > 0 && free_set.remove(&(self.next_block - 1)) {
            self.next_block -= 1;
        }
        self.free_blocks.extend(free_set);
        self.free_blocks.sort_unstable();
        self.next_block
    }
}

fn default_mode() -> u32 {
    0o644
}

fn default_dir_mode() -> u32 {
    0o755
}

/// Metadata record for a directory (including root `""`) in zilog-FS.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirEntry {
    pub virtual_path: String,
    #[serde(default)]
    pub uid: u32,
    #[serde(default)]
    pub gid: u32,
    #[serde(default = "default_dir_mode")]
    pub mode: u32,
}

impl DirEntry {
    pub fn with_defaults(virtual_path: String) -> Self {
        Self {
            virtual_path,
            uid: 0,
            gid: 0,
            mode: default_dir_mode(),
        }
    }
}

/// A single striped chunk of a file, independently replicated across disks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileChunk {
    pub index: usize,
    pub size: u64,
    pub sha256: String,
    pub replica_blocks: BTreeMap<String, Vec<u64>>,
}

/// Metadata record for a single file stored as blocks in zilog-FS.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileEntry {
    pub virtual_path: String,
    pub size: u64,
    pub sha256: String,
    pub version: u64,
    #[serde(default)]
    pub uid: u32,
    #[serde(default)]
    pub gid: u32,
    #[serde(default = "default_mode")]
    pub mode: u32,
    /// Legacy single-chunk replica map (empty when `chunks` is populated).
    #[serde(default)]
    pub replica_blocks: BTreeMap<String, Vec<u64>>,
    /// Striped chunks of this file across disks.
    #[serde(default)]
    pub chunks: Vec<FileChunk>,
}

impl FileEntry {
    /// Returns the sorted list of unique disk IDs holding any chunk/replica of this file.
    pub fn replicas(&self) -> Vec<String> {
        if self.chunks.is_empty() {
            return self.replica_blocks.keys().cloned().collect();
        }
        let mut set = std::collections::BTreeSet::new();
        for c in &self.chunks {
            for k in c.replica_blocks.keys() {
                set.insert(k.clone());
            }
        }
        set.into_iter().collect()
    }
}

/// Cluster-wide block index & allocators replicated as SQLite (`zilog.meta`) across active disks.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ClusterMetadata {
    pub version: u64,
    pub files: BTreeMap<String, FileEntry>,
    #[serde(default)]
    pub dirs: BTreeMap<String, DirEntry>,
    #[serde(default)]
    pub allocators: BTreeMap<String, DiskAllocator>,
    #[serde(default)]
    pub disk_offline_since: BTreeMap<String, u64>,
}

const EDIT_CHECKPOINT_BYTES: u64 = 32 * 1024 * 1024;

/// Append-only metadata mutation record (HDFS NameNode `edits` log style).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum MetadataEdit {
    UpsertFile {
        version: u64,
        entry: FileEntry,
        touched_dirs: Vec<DirEntry>,
        allocators: BTreeMap<String, DiskAllocator>,
    },
    DeleteFile {
        version: u64,
        virtual_path: String,
        allocators: BTreeMap<String, DiskAllocator>,
    },
    UpsertDir {
        version: u64,
        dir: DirEntry,
    },
    DeleteDir {
        version: u64,
        virtual_path: String,
    },
    RenameFile {
        version: u64,
        src: String,
        dst: String,
        touched_dirs: Vec<DirEntry>,
        allocators: BTreeMap<String, DiskAllocator>,
    },
}

impl ClusterMetadata {
    /// Returns the metadata file path on a specific disk.
    pub fn meta_path(disk_path: &Path) -> PathBuf {
        disk_path.join(META_FILE)
    }

    /// Returns the Master-local metadata `fsimage` path (`<config>.meta`).
    pub fn master_meta_path(config_path: &Path) -> PathBuf {
        config_path.with_extension("meta")
    }

    /// Returns the Master-local append-only `edits` log path (`<config>.edits`).
    pub fn edits_path(config_path: &Path) -> PathBuf {
        config_path.with_extension("edits")
    }

    /// Loads metadata from the Master's `fsimage` (`<config>.meta`) and replays any `<config>.edits`.
    pub fn load_for_master(config_path: &Path, active_disks: &[&DiskConfig]) -> Result<Self> {
        let master_path = Self::master_meta_path(config_path);
        let mut meta = if master_path.exists() {
            let mut first = [0u8; 1];
            let n = fs::File::open(&master_path)
                .and_then(|mut f| std::io::Read::read(&mut f, &mut first))
                .unwrap_or(0);
            if n == 0 || first[0] == b'{' {
                let bytes = fs::read(&master_path)?;
                Self::decode_bytes(&bytes)?
            } else {
                Self::load_sqlite_file(&master_path)?
            }
        } else {
            Self::load_from_disks(active_disks)?
        };
        meta.replay_edits(config_path)?;
        Ok(meta)
    }

    fn replay_edits(&mut self, config_path: &Path) -> Result<()> {
        let _ = self.replay_edits_from_offset(config_path, 0)?;
        Ok(())
    }

    /// Incrementally replays append-only `<config>.edits` starting at `byte_offset`,
    /// returning the new byte offset after the last complete newline-terminated record.
    pub fn replay_edits_from_offset(
        &mut self,
        config_path: &Path,
        byte_offset: u64,
    ) -> Result<u64> {
        let edits_path = Self::edits_path(config_path);
        if !edits_path.exists() {
            return Ok(0);
        }
        let mut file = fs::File::open(&edits_path)?;
        let len = file.metadata().map(|m| m.len()).unwrap_or(0);
        if byte_offset >= len {
            return Ok(byte_offset.min(len));
        }
        file.seek(SeekFrom::Start(byte_offset))?;
        let mut reader = BufReader::new(file);
        let mut pos = byte_offset;
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line)?;
            if n == 0 {
                break;
            }
            if !line.ends_with('\n') {
                // Writer may be mid-line; stop here and retry on next read.
                break;
            }
            pos += n as u64;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Ok(edit) = serde_json::from_str::<MetadataEdit>(trimmed) else {
                continue;
            };
            match edit {
                MetadataEdit::UpsertFile {
                    version,
                    entry,
                    touched_dirs,
                    allocators,
                } => {
                    if version <= self.version {
                        continue;
                    }
                    self.version = version;
                    for d in touched_dirs {
                        self.dirs.entry(d.virtual_path.clone()).or_insert(d);
                    }
                    self.files.insert(entry.virtual_path.clone(), entry);
                    self.allocators = allocators;
                }
                MetadataEdit::DeleteFile {
                    version,
                    virtual_path,
                    allocators,
                } => {
                    if version <= self.version {
                        continue;
                    }
                    self.version = version;
                    self.files.remove(&virtual_path);
                    self.allocators = allocators;
                }
                MetadataEdit::UpsertDir { version, dir } => {
                    if version <= self.version {
                        continue;
                    }
                    self.version = version;
                    self.dirs.insert(dir.virtual_path.clone(), dir);
                }
                MetadataEdit::DeleteDir {
                    version,
                    virtual_path,
                } => {
                    if version <= self.version {
                        continue;
                    }
                    self.version = version;
                    self.dirs.remove(&virtual_path);
                }
                MetadataEdit::RenameFile {
                    version,
                    src,
                    dst,
                    touched_dirs,
                    allocators,
                } => {
                    if version <= self.version {
                        continue;
                    }
                    self.version = version;
                    for d in touched_dirs {
                        self.dirs.entry(d.virtual_path.clone()).or_insert(d);
                    }
                    if let Some(mut entry) = self.files.remove(&src) {
                        entry.virtual_path = dst.clone();
                        self.files.insert(dst, entry);
                    }
                    self.allocators = allocators;
                }
            }
        }
        Ok(pos)
    }

    /// Appends a single edit record to `<config>.edits` in O(1) time (HDFS NameNode style),
    /// auto-checkpointing to `<config>.meta` when the edits log exceeds `EDIT_CHECKPOINT_BYTES`.
    pub fn append_edit_for_master(&mut self, config_path: &Path, edit: &MetadataEdit) -> Result<()> {
        let master_path = Self::master_meta_path(config_path);
        if !master_path.exists() {
            self.save_for_master(config_path)?;
            return Ok(());
        }
        let edits_path = Self::edits_path(config_path);
        if let Some(parent) = edits_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let mut line = serde_json::to_string(edit)?;
        line.push('\n');
        {
            let mut f = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&edits_path)?;
            f.write_all(line.as_bytes())?;
            f.flush()?;
        }
        if fs::metadata(&edits_path).is_ok_and(|m| m.len() >= EDIT_CHECKPOINT_BYTES) {
            self.save_for_master(config_path)?;
        }
        Ok(())
    }

    /// Incrementally records a single file upsert via the append-only `<config>.edits` log.
    pub fn save_file_upsert_for_master(
        &mut self,
        config_path: &Path,
        entry: &FileEntry,
        touched_dirs: &[DirEntry],
    ) -> Result<()> {
        self.version += 1;
        let edit = MetadataEdit::UpsertFile {
            version: self.version,
            entry: entry.clone(),
            touched_dirs: touched_dirs.to_vec(),
            allocators: self.allocators.clone(),
        };
        self.append_edit_for_master(config_path, &edit)
    }

    /// Saves metadata locally on the Master (`<config>.meta`) without pushing full DB to workers.
    pub fn save_for_master(&mut self, config_path: &Path) -> Result<Vec<u8>> {
        self.version += 1;
        let db_bytes = self.encode_sqlite_bytes()?;
        let master_path = Self::master_meta_path(config_path);
        if let Some(parent) = master_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let tmp_path = master_path.with_extension("meta.tmp");
        fs::write(&tmp_path, &db_bytes)?;
        fs::rename(&tmp_path, &master_path)?;
        let _ = fs::remove_file(Self::edits_path(config_path));
        Ok(db_bytes)
    }

    /// Loads the highest-version SQLite (or legacy JSON) metadata found across all active disks.
    pub fn load_from_disks(active_disks: &[&DiskConfig]) -> Result<Self> {
        let mut best: Option<ClusterMetadata> = None;

        for disk in active_disks {
            let parsed = if let Some(endpoint) = disk.endpoint() {
                let Some(bytes) = crate::worker::remote_get_meta(endpoint).ok().flatten() else {
                    continue;
                };
                Self::decode_bytes(&bytes)?
            } else {
                let path = Self::meta_path(&disk.path);
                if !path.exists() {
                    continue;
                }
                let bytes = fs::read(&path)?;
                Self::decode_bytes(&bytes)?
            };

            let replace = match &best {
                None => true,
                Some(current) => parsed.version > current.version,
            };
            if replace {
                best = Some(parsed);
            }
        }

        Ok(best.unwrap_or_default())
    }

    /// Serializes metadata into a self-contained SQLite database and replicates it to all active disks.
    pub fn save_to_disks(&mut self, active_disks: &[&DiskConfig]) -> Result<()> {
        self.version += 1;
        let db_bytes = self.encode_sqlite_bytes()?;

        for disk in active_disks {
            if let Some(endpoint) = disk.endpoint() {
                crate::worker::remote_put_meta(endpoint, &db_bytes)?;
            } else {
                fs::create_dir_all(&disk.path)?;
                let tmp_path = disk.path.join("zilog.meta.tmp");
                let final_path = Self::meta_path(&disk.path);
                fs::write(&tmp_path, &db_bytes)?;
                fs::rename(&tmp_path, &final_path)?;
            }
        }

        Ok(())
    }

    pub fn decode_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.is_empty() {
            return Ok(Self::default());
        }
        // Backward-compatible auto-migration from legacy JSON `zilog.meta`
        if bytes.first().copied() == Some(b'{') {
            return Ok(serde_json::from_slice(bytes)?);
        }
        let tmp = std::env::temp_dir().join(format!(
            "zilog_meta_read_{}_{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        fs::write(&tmp, bytes)?;
        let res = Self::load_sqlite_file(&tmp);
        let _ = fs::remove_file(&tmp);
        res
    }

    fn load_sqlite_file(path: &Path) -> Result<Self> {
        let conn = Connection::open(path)?;
        let version: u64 = conn
            .query_row("SELECT version FROM cluster_info WHERE id = 1", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap_or(0) as u64;

        let mut files = BTreeMap::new();
        {
            let has_chunks_col: bool = conn
                .prepare("SELECT chunks_json FROM files LIMIT 0")
                .is_ok();
            let sql = if has_chunks_col {
                "SELECT virtual_path, size, sha256, version, uid, gid, mode, replica_blocks_json, chunks_json FROM files"
            } else {
                "SELECT virtual_path, size, sha256, version, uid, gid, mode, replica_blocks_json, '[]' FROM files"
            };
            let mut stmt = conn.prepare(sql)?;
            let rows = stmt.query_map([], |r| {
                let vpath: String = r.get(0)?;
                let size: i64 = r.get(1)?;
                let sha256: String = r.get(2)?;
                let ver: i64 = r.get(3)?;
                let uid: u32 = r.get(4)?;
                let gid: u32 = r.get(5)?;
                let mode: u32 = r.get(6)?;
                let rep_json: String = r.get(7)?;
                let chunks_json: String = r.get(8)?;
                Ok((
                    vpath,
                    size as u64,
                    sha256,
                    ver as u64,
                    uid,
                    gid,
                    mode,
                    rep_json,
                    chunks_json,
                ))
            })?;
            for row in rows {
                let (vpath, size, sha256, ver, uid, gid, mode, rep_json, chunks_json) = row?;
                let replica_blocks: BTreeMap<String, Vec<u64>> = serde_json::from_str(&rep_json)?;
                let chunks: Vec<FileChunk> = serde_json::from_str(&chunks_json)?;
                files.insert(
                    vpath.clone(),
                    FileEntry {
                        virtual_path: vpath,
                        size,
                        sha256,
                        version: ver,
                        uid,
                        gid,
                        mode,
                        replica_blocks,
                        chunks,
                    },
                );
            }
        }

        let mut dirs = BTreeMap::new();
        {
            let mut stmt = conn.prepare("SELECT virtual_path, uid, gid, mode FROM dirs")?;
            let rows = stmt.query_map([], |r| {
                Ok(DirEntry {
                    virtual_path: r.get(0)?,
                    uid: r.get(1)?,
                    gid: r.get(2)?,
                    mode: r.get(3)?,
                })
            })?;
            for row in rows {
                let d = row?;
                dirs.insert(d.virtual_path.clone(), d);
            }
        }

        let mut allocators = BTreeMap::new();
        {
            let mut stmt =
                conn.prepare("SELECT disk_id, next_block, free_blocks_json FROM allocators")?;
            let rows = stmt.query_map([], |r| {
                let disk_id: String = r.get(0)?;
                let next_block: i64 = r.get(1)?;
                let free_json: String = r.get(2)?;
                Ok((disk_id, next_block as u64, free_json))
            })?;
            for row in rows {
                let (disk_id, next_block, free_json) = row?;
                let free_blocks: Vec<u64> = serde_json::from_str(&free_json)?;
                allocators.insert(
                    disk_id,
                    DiskAllocator {
                        next_block,
                        free_blocks,
                    },
                );
            }
        }

        let mut disk_offline_since = BTreeMap::new();
        if let Ok(mut stmt) = conn.prepare("SELECT disk_id, offline_since FROM disk_offline")
            && let Ok(rows) = stmt.query_map([], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? as u64))
            })
        {
            for row in rows.flatten() {
                disk_offline_since.insert(row.0, row.1);
            }
        }

        Ok(Self {
            version,
            files,
            dirs,
            allocators,
            disk_offline_since,
        })
    }

    pub fn encode_sqlite_bytes(&self) -> Result<Vec<u8>> {
        let tmp = std::env::temp_dir().join(format!(
            "zilog_meta_write_{}_{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let _ = fs::remove_file(&tmp);

        {
            let mut conn = Connection::open(&tmp)?;
            conn.execute_batch(
                "PRAGMA journal_mode = DELETE;
                 PRAGMA synchronous = NORMAL;
                 CREATE TABLE cluster_info (id INTEGER PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL);
                 CREATE TABLE files (
                     virtual_path TEXT PRIMARY KEY,
                     size INTEGER NOT NULL,
                     sha256 TEXT NOT NULL,
                     version INTEGER NOT NULL,
                     uid INTEGER NOT NULL,
                     gid INTEGER NOT NULL,
                     mode INTEGER NOT NULL,
                     replica_blocks_json TEXT NOT NULL,
                     chunks_json TEXT NOT NULL
                 );
                 CREATE TABLE dirs (
                     virtual_path TEXT PRIMARY KEY,
                     uid INTEGER NOT NULL,
                     gid INTEGER NOT NULL,
                     mode INTEGER NOT NULL
                 );
                 CREATE TABLE allocators (
                     disk_id TEXT PRIMARY KEY,
                     next_block INTEGER NOT NULL,
                     free_blocks_json TEXT NOT NULL
                 );
                 CREATE TABLE disk_offline (
                     disk_id TEXT PRIMARY KEY,
                     offline_since INTEGER NOT NULL
                 );",
            )?;

            let tx = conn.transaction()?;
            tx.execute(
                "INSERT INTO cluster_info (id, version) VALUES (1, ?1)",
                params![self.version as i64],
            )?;
            {
                let mut stmt = tx.prepare(
                    "INSERT INTO files (virtual_path, size, sha256, version, uid, gid, mode, replica_blocks_json, chunks_json) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                )?;
                for f in self.files.values() {
                    let rep_json = serde_json::to_string(&f.replica_blocks)?;
                    let chunks_json = serde_json::to_string(&f.chunks)?;
                    stmt.execute(params![
                        f.virtual_path,
                        f.size as i64,
                        f.sha256,
                        f.version as i64,
                        f.uid,
                        f.gid,
                        f.mode,
                        rep_json,
                        chunks_json,
                    ])?;
                }
            }
            {
                let mut stmt = tx.prepare(
                    "INSERT INTO dirs (virtual_path, uid, gid, mode) VALUES (?1, ?2, ?3, ?4)",
                )?;
                for d in self.dirs.values() {
                    stmt.execute(params![d.virtual_path, d.uid, d.gid, d.mode])?;
                }
            }
            {
                let mut stmt = tx.prepare(
                    "INSERT INTO allocators (disk_id, next_block, free_blocks_json) VALUES (?1, ?2, ?3)",
                )?;
                for (disk_id, alloc) in &self.allocators {
                    let free_json = serde_json::to_string(&alloc.free_blocks)?;
                    stmt.execute(params![disk_id, alloc.next_block as i64, free_json])?;
                }
            }
            {
                let mut stmt = tx.prepare(
                    "INSERT INTO disk_offline (disk_id, offline_since) VALUES (?1, ?2)",
                )?;
                for (disk_id, &since) in &self.disk_offline_since {
                    stmt.execute(params![disk_id, since as i64])?;
                }
            }
            tx.commit()?;
        }

        let bytes = fs::read(&tmp)?;
        let _ = fs::remove_file(&tmp);
        Ok(bytes)
    }
}
