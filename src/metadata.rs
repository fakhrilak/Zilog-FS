use crate::config::DiskConfig;
use crate::error::{Result, ZilogError};
use redb::{Database, ReadableTable, TableDefinition};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const META_FILE: &str = "zilog.meta";
const SQLITE_MAGIC: &[u8; 16] = b"SQLite format 3\0";

const REDB_CLUSTER_INFO: TableDefinition<&str, u64> = TableDefinition::new("cluster_info");
const REDB_FILES: TableDefinition<&str, &[u8]> = TableDefinition::new("files");
const REDB_DIRS: TableDefinition<&str, &[u8]> = TableDefinition::new("dirs");
const REDB_ALLOCATORS: TableDefinition<&str, &[u8]> = TableDefinition::new("allocators");
const REDB_DISK_OFFLINE: TableDefinition<&str, u64> = TableDefinition::new("disk_offline");

/// Compact in-memory run-length encoded list of block IDs (`[(start, len), ...]`).
/// Reduces 41.6 GiB of 4 KiB block maps from ~22 million `u64`s (~1.3 GiB RAM) to a tiny list of extents.
/// Deserializes BOTH legacy flat `[u64, ...]` arrays and compact `[[start, len], ...]` pairs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BlockExtents {
    pub runs: Vec<(u64, u64)>,
}

impl BlockExtents {
    pub fn from_ids(blocks: &[u64]) -> Self {
        Self {
            runs: extent_serde::encode_runs(blocks),
        }
    }

    pub fn to_ids(&self) -> Vec<u64> {
        let total = self.len();
        let mut out = Vec::with_capacity(total);
        for &(start, len) in &self.runs {
            for off in 0..len {
                out.push(start + off);
            }
        }
        out
    }

    /// Expands ONLY the logical index range `[start_idx, end_idx)` without allocating the whole list.
    pub fn slice_ids(&self, start_idx: usize, end_idx: usize) -> Vec<u64> {
        if start_idx >= end_idx {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(end_idx - start_idx);
        let mut cur = 0usize;
        for &(run_start, run_len) in &self.runs {
            let rlen = run_len as usize;
            let run_end = cur + rlen;
            if run_end > start_idx && cur < end_idx {
                let lo = start_idx.saturating_sub(cur);
                let hi = end_idx.min(run_end) - cur;
                for off in lo..hi {
                    out.push(run_start + off as u64);
                }
            }
            cur = run_end;
            if cur >= end_idx {
                break;
            }
        }
        out
    }

    pub fn len(&self) -> usize {
        self.runs.iter().map(|&(_, l)| l as usize).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.runs.iter().all(|&(_, l)| l == 0)
    }

    pub fn iter(&self) -> impl Iterator<Item = u64> + '_ {
        self.runs
            .iter()
            .flat_map(|&(start, len)| (0..len).map(move |off| start + off))
    }

    pub fn first(&self) -> Option<u64> {
        self.runs.iter().find(|&&(_, l)| l > 0).map(|&(s, _)| s)
    }

    pub fn push(&mut self, id: u64) {
        if let Some((start, len)) = self.runs.last_mut()
            && id == start.saturating_add(*len)
        {
            *len += 1;
            return;
        }
        self.runs.push((id, 1));
    }

    pub fn map_ids(&mut self, mut f: impl FnMut(u64) -> u64) {
        let mut next = BlockExtents::default();
        for id in self.iter() {
            next.push(f(id));
        }
        *self = next;
    }

    pub fn set_at(&mut self, idx: usize, new_id: u64) {
        let mut ids = self.to_ids();
        if idx < ids.len() {
            ids[idx] = new_id;
            *self = Self::from_ids(&ids);
        }
    }

    /// Applies many `(logical_idx, new_block_id)` updates in a single expand/re-encode pass
    /// instead of O(k * N) repeated `set_at` calls.
    pub fn set_many(&mut self, updates: &[(usize, u64)]) {
        if updates.is_empty() {
            return;
        }
        let mut ids = self.to_ids();
        let mut changed = false;
        for &(idx, new_id) in updates {
            if idx < ids.len() && ids[idx] != new_id {
                ids[idx] = new_id;
                changed = true;
            }
        }
        if changed {
            *self = Self::from_ids(&ids);
        }
    }
}

impl From<Vec<u64>> for BlockExtents {
    fn from(v: Vec<u64>) -> Self {
        Self::from_ids(&v)
    }
}

impl From<&[u64]> for BlockExtents {
    fn from(v: &[u64]) -> Self {
        Self::from_ids(v)
    }
}

impl Serialize for BlockExtents {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        self.runs.serialize(s)
    }
}

impl<'de> Deserialize<'de> for BlockExtents {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        use serde::de::{self, SeqAccess, Visitor};
        use std::fmt;

        enum BlockItem {
            Single(u64),
            Run([u64; 2]),
        }

        impl<'de> Deserialize<'de> for BlockItem {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
                struct ItemVisitor;
                impl<'de> Visitor<'de> for ItemVisitor {
                    type Value = BlockItem;
                    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                        f.write_str("a block ID integer or [start, len] extent pair")
                    }
                    fn visit_u64<E>(self, v: u64) -> std::result::Result<BlockItem, E> {
                        Ok(BlockItem::Single(v))
                    }
                    fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<BlockItem, E> {
                        if v < 0 {
                            return Err(E::custom("negative block ID"));
                        }
                        Ok(BlockItem::Single(v as u64))
                    }
                    fn visit_seq<A: SeqAccess<'de>>(
                        self,
                        mut seq: A,
                    ) -> std::result::Result<BlockItem, A::Error> {
                        let start: u64 = seq
                            .next_element()?
                            .ok_or_else(|| de::Error::invalid_length(0, &self))?;
                        let len: u64 = seq
                            .next_element()?
                            .ok_or_else(|| de::Error::invalid_length(1, &self))?;
                        Ok(BlockItem::Run([start, len]))
                    }
                }
                d.deserialize_any(ItemVisitor)
            }
        }

        let items = Vec::<BlockItem>::deserialize(d)?;
        let mut runs: Vec<(u64, u64)> = Vec::new();
        for item in items {
            match item {
                BlockItem::Single(id) => {
                    if let Some((start, len)) = runs.last_mut()
                        && id == start.saturating_add(*len)
                    {
                        *len += 1;
                    } else {
                        runs.push((id, 1));
                    }
                }
                BlockItem::Run([start, len]) => {
                    if len == 0 {
                        continue;
                    }
                    if let Some((ps, pl)) = runs.last_mut()
                        && start == ps.saturating_add(*pl)
                    {
                        *pl += len;
                    } else {
                        runs.push((start, len));
                    }
                }
            }
        }
        Ok(BlockExtents { runs })
    }
}

/// Backward-compatible run-length (extent) JSON codec for block ID lists.
/// Encodes sequential runs `[100, 101, 102, 500, 501]` as `[[100, 3], [500, 2]]`
/// while transparently decoding BOTH legacy flat arrays (`[u64, ...]`) and extents (`[[start, len], ...]`).
pub mod extent_serde {
    use serde::de::{self, SeqAccess, Visitor};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::BTreeMap;
    use std::fmt;

    pub fn encode_runs(blocks: &[u64]) -> Vec<(u64, u64)> {
        if blocks.is_empty() {
            return Vec::new();
        }
        let mut runs = Vec::new();
        let mut start = blocks[0];
        let mut len = 1u64;
        for &b in &blocks[1..] {
            if b == start.saturating_add(len) {
                len += 1;
            } else {
                runs.push((start, len));
                start = b;
                len = 1;
            }
        }
        runs.push((start, len));
        runs
    }

    pub fn deserialize_vec<'de, D>(de: D) -> std::result::Result<Vec<u64>, D::Error>
    where
        D: Deserializer<'de>,
    {
        enum BlockItem {
            Single(u64),
            Run([u64; 2]),
        }

        impl<'de> Deserialize<'de> for BlockItem {
            fn deserialize<D>(d: D) -> std::result::Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                struct ItemVisitor;
                impl<'de> Visitor<'de> for ItemVisitor {
                    type Value = BlockItem;
                    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                        f.write_str("a block ID integer or [start, len] extent pair")
                    }
                    fn visit_u64<E>(self, v: u64) -> std::result::Result<BlockItem, E> {
                        Ok(BlockItem::Single(v))
                    }
                    fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<BlockItem, E> {
                        if v < 0 {
                            return Err(E::custom("negative block ID"));
                        }
                        Ok(BlockItem::Single(v as u64))
                    }
                    fn visit_seq<A: SeqAccess<'de>>(
                        self,
                        mut seq: A,
                    ) -> std::result::Result<BlockItem, A::Error> {
                        let start: u64 = seq
                            .next_element()?
                            .ok_or_else(|| de::Error::invalid_length(0, &self))?;
                        let len: u64 = seq
                            .next_element()?
                            .ok_or_else(|| de::Error::invalid_length(1, &self))?;
                        Ok(BlockItem::Run([start, len]))
                    }
                }
                d.deserialize_any(ItemVisitor)
            }
        }

        let items = Vec::<BlockItem>::deserialize(de)?;
        let mut out = Vec::new();
        for item in items {
            match item {
                BlockItem::Single(id) => out.push(id),
                BlockItem::Run([start, len]) => {
                    out.reserve(len as usize);
                    for off in 0..len {
                        out.push(start + off);
                    }
                }
            }
        }
        Ok(out)
    }

    pub fn serialize_vec<S>(blocks: &[u64], ser: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let runs = encode_runs(blocks);
        runs.serialize(ser)
    }

    pub mod vec {
        use super::*;
        pub fn serialize<S: Serializer>(v: &Vec<u64>, s: S) -> std::result::Result<S::Ok, S::Error> {
            serialize_vec(v, s)
        }
        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Vec<u64>, D::Error> {
            deserialize_vec(d)
        }
    }

    pub mod map {
        use super::*;
        pub fn serialize<S: Serializer>(
            m: &BTreeMap<String, Vec<u64>>,
            s: S,
        ) -> std::result::Result<S::Ok, S::Error> {
            use serde::ser::SerializeMap;
            let mut sm = s.serialize_map(Some(m.len()))?;
            for (k, v) in m {
                sm.serialize_entry(k, &encode_runs(v))?;
            }
            sm.end()
        }
        pub fn deserialize<'de, D: Deserializer<'de>>(
            d: D,
        ) -> std::result::Result<BTreeMap<String, Vec<u64>>, D::Error> {
            struct Wrapper(Vec<u64>);
            impl<'de> Deserialize<'de> for Wrapper {
                fn deserialize<D: Deserializer<'de>>(
                    de: D,
                ) -> std::result::Result<Self, D::Error> {
                    deserialize_vec(de).map(Wrapper)
                }
            }
            let raw = BTreeMap::<String, Wrapper>::deserialize(d)?;
            Ok(raw.into_iter().map(|(k, w)| (k, w.0)).collect())
        }
    }

    pub fn serialize_vec_json(v: &[u64]) -> serde_json::Result<String> {
        serde_json::to_string(&encode_runs(v))
    }

    pub fn deserialize_vec_json(s: &str) -> serde_json::Result<Vec<u64>> {
        let mut de = serde_json::Deserializer::from_str(s);
        deserialize_vec(&mut de)
    }

    pub fn serialize_map_json(m: &BTreeMap<String, Vec<u64>>) -> serde_json::Result<String> {
        #[derive(Serialize)]
        struct Ref<'a>(#[serde(with = "map")] &'a BTreeMap<String, Vec<u64>>);
        serde_json::to_string(&Ref(m))
    }

    pub fn deserialize_map_json(s: &str) -> serde_json::Result<BTreeMap<String, Vec<u64>>> {
        #[derive(Deserialize)]
        struct Own(#[serde(with = "map")] BTreeMap<String, Vec<u64>>);
        serde_json::from_str::<Own>(s).map(|o| o.0)
    }
}

/// Per-disk block allocator state.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DiskAllocator {
    pub next_block: u64,
    #[serde(default, with = "extent_serde::vec")]
    pub free_blocks: Vec<u64>,
}

impl DiskAllocator {
    /// Allocates `count` block IDs, reusing freed blocks first.
    /// Returns block IDs sorted in ascending order so `BlockExtents` run-length encoding
    /// compresses reused contiguous ranges (e.g. `[100, 8192]` instead of 8,192 `[id, 1]` entries)
    /// and worker disk I/O stays sequential.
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
        if out.len() > 1 {
            out.sort_unstable();
        }
        out
    }

    /// Allocates `count` guaranteed-contiguous block IDs from `next_block` (1 single extent),
    /// used by online extent defragmentation to collapse fragmented `[id, 1]` runs.
    pub fn allocate_contiguous(&mut self, count: usize) -> Vec<u64> {
        let start = self.next_block;
        self.next_block = self.next_block.saturating_add(count as u64);
        (start..start + count as u64).collect()
    }

    /// Returns freed block IDs back to the allocator pool.
    pub fn free(&mut self, blocks: &[u64]) {
        self.free_blocks.extend_from_slice(blocks);
    }

    pub fn free_extents(&mut self, blocks: &BlockExtents) {
        self.free_blocks.extend(blocks.iter());
    }

    /// Reclaims trailing free blocks at the end of `zilog.blk` and returns the new `next_block`.
    /// Uses in-place sort + dedup (zero `HashSet` allocation) so millions of free blocks never
    /// spike RAM or CPU during incremental edit replay or online compaction.
    pub fn compact_tail(&mut self) -> u64 {
        if self.free_blocks.is_empty() {
            return self.next_block;
        }
        self.free_blocks.sort_unstable();
        self.free_blocks.dedup();
        if self.free_blocks.last().copied() < Some(self.next_block) {
            while self.next_block > 0 && self.free_blocks.last() == Some(&(self.next_block - 1)) {
                self.free_blocks.pop();
                self.next_block -= 1;
            }
        } else {
            let hi = self.free_blocks.partition_point(|&b| b < self.next_block);
            let mut lo = hi;
            while self.next_block > 0
                && lo > 0
                && self.free_blocks[lo - 1] == self.next_block - 1
            {
                lo -= 1;
                self.next_block -= 1;
            }
            if lo < hi {
                self.free_blocks.drain(lo..hi);
            }
        }
        if self.free_blocks.capacity() > self.free_blocks.len().saturating_add(65_536) {
            self.free_blocks.shrink_to_fit();
        }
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
    #[serde(default)]
    pub replica_blocks: BTreeMap<String, BlockExtents>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ec: Option<crate::ec::EcStripe>,
    /// Maps `disk_id -> shard_index` (`0..k` data, `k..k+m` parity) when `ec.is_some()`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub ec_shard_index: BTreeMap<String, usize>,
}

/// Deterministic NFSv3 `fileid` (inode) hash for a normalized virtual path.
/// Shared between `ZilogFs::hardlink()` and `ZilogNfs` so creating a hardlink preserves
/// the source file's existing `fileid` on Linux NFSv3 clients.
pub fn stable_path_fileid(vpath: &str) -> u64 {
    if vpath.is_empty() {
        return 1;
    }
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in vpath.as_bytes() {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    // Keep bits 62-63 clear so NFSv3 cookies stay positive signed `loff_t` on Linux clients.
    let masked = hash & 0x3FFF_FFFF_FFFF_FFFF;
    if masked <= 1 { masked + 2 } else { masked }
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
    pub replica_blocks: BTreeMap<String, BlockExtents>,
    /// Striped chunks of this file across disks.
    #[serde(default)]
    pub chunks: Vec<FileChunk>,
    /// Shared inode ID for hardlinked files. All paths sharing the same underlying blocks
    /// carry the same `hardlink_id` so NFSv3 `fileid`/`nlink` and `du`/`rsync -H` treat them
    /// as the same inode. Always kept at a fixed trailing position (no `skip_serializing_if`)
    /// for positional MessagePack (`rmp_serde::to_vec`) backwards compatibility.
    #[serde(default)]
    pub hardlink_id: Option<u64>,
    /// Symbolic link target path when this entry is a symlink (0 blocks allocated on workers).
    #[serde(default)]
    pub symlink_target: Option<String>,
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

fn edit_checkpoint_bytes() -> u64 {
    std::env::var("ZILOG_EDIT_CHECKPOINT_BYTES")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n >= 1024)
        .unwrap_or(EDIT_CHECKPOINT_BYTES)
}

fn active_checkpoints() -> &'static std::sync::Mutex<std::collections::HashSet<PathBuf>> {
    static ACTIVE: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<PathBuf>>> =
        std::sync::OnceLock::new();
    ACTIVE.get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()))
}

struct CheckpointGuard(PathBuf);

impl Drop for CheckpointGuard {
    fn drop(&mut self) {
        let mut set = active_checkpoints()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        set.remove(&self.0);
    }
}

/// Append-only metadata mutation record (HDFS NameNode `edits` log style).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum MetadataEdit {
    UpsertFile {
        version: u64,
        entry: FileEntry,
        touched_dirs: Vec<DirEntry>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        allocators: Option<BTreeMap<String, DiskAllocator>>,
    },
    DeleteFile {
        version: u64,
        virtual_path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        allocators: Option<BTreeMap<String, DiskAllocator>>,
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        allocators: Option<BTreeMap<String, DiskAllocator>>,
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

    /// Returns the frozen edits path (`<config>.edits.ckpt`) rotated during an async
    /// HDFS-style metadata checkpoint.
    pub fn edits_ckpt_path(config_path: &Path) -> PathBuf {
        config_path.with_extension("edits.ckpt")
    }

    /// Returns `true` if a background async metadata checkpoint is currently running for `config_path`.
    pub fn is_checkpoint_in_progress(config_path: &Path) -> bool {
        let set = active_checkpoints()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        set.contains(config_path)
    }

    /// Loads metadata from the Master's `fsimage` (`<config>.meta`) and replays any `<config>.edits`.
    /// Auto-migrates seamlessly from legacy JSON and SQLite `zilog-fs.meta` into pure-Rust `redb`.
    pub fn load_for_master(config_path: &Path, active_disks: &[&DiskConfig]) -> Result<Self> {
        let master_path = Self::master_meta_path(config_path);
        let mut meta = if master_path.exists() {
            let mut header = [0u8; 16];
            let n = fs::File::open(&master_path)
                .and_then(|mut f| std::io::Read::read(&mut f, &mut header))
                .unwrap_or(0);
            if n == 0 || header[0] == b'{' {
                let bytes = fs::read(&master_path)?;
                Self::decode_bytes(&bytes)?
            } else if n == 16 && &header == SQLITE_MAGIC {
                Self::load_sqlite_file(&master_path)?
            } else {
                Self::load_redb_file(&master_path)?
            }
        } else {
            Self::load_from_disks(active_disks)?
        };
        meta.replay_edits(config_path)?;
        Ok(meta)
    }

    fn replay_edits(&mut self, config_path: &Path) -> Result<()> {
        // Crash recovery: if an async checkpoint rotated `<config>.edits` -> `<config>.edits.ckpt`
        // before swapping `<config>.meta`, replay the frozen checkpoint edits first (idempotent via
        // `version <= self.version` checks), then replay any newer active `<config>.edits`.
        let ckpt_path = Self::edits_ckpt_path(config_path);
        if ckpt_path.exists() {
            let _ = self.replay_edits_file_from_offset(&ckpt_path, 0)?;
        }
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
        self.replay_edits_file_from_offset(&edits_path, byte_offset)
    }

    fn replay_edits_file_from_offset(
        &mut self,
        edits_path: &Path,
        byte_offset: u64,
    ) -> Result<u64> {
        if !edits_path.exists() {
            return Ok(0);
        }
        let mut file = fs::File::open(edits_path)?;
        let len = file.metadata().map(|m| m.len()).unwrap_or(0);
        if byte_offset >= len {
            return Ok(byte_offset.min(len));
        }
        file.seek(SeekFrom::Start(byte_offset))?;
        let mut reader = BufReader::new(file);
        let mut pos = byte_offset;
        let mut line = String::new();
        // Track only the per-disk block delta (added / removed) touched by edits in this replay
        // window instead of copying all existing `free_blocks` into a multi-GB `HashSet`.
        // Keeps both 1-edit incremental catch-ups and bulk startup replays O(delta) memory,
        // and preserves the O(extents) fast-path when `free_blocks` is empty.
        #[derive(Default)]
        struct ReplayAllocDelta {
            added: std::collections::HashSet<u64>,
            removed: std::collections::HashSet<u64>,
        }
        let mut deltas: BTreeMap<String, ReplayAllocDelta> = BTreeMap::new();
        let free_into_deltas = |deltas: &mut BTreeMap<String, ReplayAllocDelta>, entry: &FileEntry| {
            let mut apply = |disk_id: &String, blocks: &BlockExtents| {
                let d = deltas.entry(disk_id.clone()).or_default();
                for b in blocks.iter() {
                    d.removed.remove(&b);
                    d.added.insert(b);
                }
            };
            for (disk_id, blocks) in &entry.replica_blocks {
                apply(disk_id, blocks);
            }
            for chunk in &entry.chunks {
                for (disk_id, blocks) in &chunk.replica_blocks {
                    apply(disk_id, blocks);
                }
            }
        };
        let alloc_from_deltas = |allocators: &mut BTreeMap<String, DiskAllocator>,
                                 deltas: &mut BTreeMap<String, ReplayAllocDelta>,
                                 entry: &FileEntry| {
            let mut apply = |disk_id: &String, blocks: &BlockExtents| {
                let alloc = allocators.entry(disk_id.clone()).or_default();
                let d = deltas.entry(disk_id.clone()).or_default();
                let has_free = !alloc.free_blocks.is_empty() || !d.added.is_empty();
                for &(start, len) in &blocks.runs {
                    if len == 0 {
                        continue;
                    }
                    let end = start.saturating_add(len);
                    if end > alloc.next_block {
                        alloc.next_block = end;
                    }
                    if has_free {
                        for b in start..end {
                            d.added.remove(&b);
                            d.removed.insert(b);
                        }
                    }
                }
            };
            for (disk_id, blocks) in &entry.replica_blocks {
                apply(disk_id, blocks);
            }
            for chunk in &entry.chunks {
                for (disk_id, blocks) in &chunk.replica_blocks {
                    apply(disk_id, blocks);
                }
            }
        };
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
                    let old_entry = self.files.insert(entry.virtual_path.clone(), entry.clone());
                    if let Some(a) = allocators {
                        self.allocators = a;
                        deltas.clear();
                    } else {
                        if let Some(old) = old_entry {
                            let still_shared = old.hardlink_id.is_some_and(|hl_id| {
                                self.files.values().any(|e| e.hardlink_id == Some(hl_id))
                            });
                            if !still_shared && old.symlink_target.is_none() {
                                free_into_deltas(&mut deltas, &old);
                            }
                        }
                        if entry.symlink_target.is_none() {
                            alloc_from_deltas(&mut self.allocators, &mut deltas, &entry);
                        }
                    }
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
                    let old_entry = self.files.remove(&virtual_path);
                    if let Some(a) = allocators {
                        self.allocators = a;
                        deltas.clear();
                    } else if let Some(old) = old_entry {
                        let still_shared = old.hardlink_id.is_some_and(|hl_id| {
                            self.files.values().any(|e| e.hardlink_id == Some(hl_id))
                        });
                        if !still_shared && old.symlink_target.is_none() {
                            free_into_deltas(&mut deltas, &old);
                        }
                    }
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
                    let old_dst = if let Some(mut entry) = self.files.remove(&src) {
                        entry.virtual_path = dst.clone();
                        self.files.insert(dst, entry)
                    } else {
                        None
                    };
                    if let Some(a) = allocators {
                        self.allocators = a;
                        deltas.clear();
                    } else if let Some(old) = old_dst {
                        let still_shared = old.hardlink_id.is_some_and(|hl_id| {
                            self.files.values().any(|e| e.hardlink_id == Some(hl_id))
                        });
                        if !still_shared && old.symlink_target.is_none() {
                            free_into_deltas(&mut deltas, &old);
                        }
                    }
                }
            }
        }
        for (disk_id, delta) in deltas {
            if delta.added.is_empty() && delta.removed.is_empty() {
                continue;
            }
            let alloc = self.allocators.entry(disk_id).or_default();
            if !delta.removed.is_empty() && !alloc.free_blocks.is_empty() {
                let mut min_r = u64::MAX;
                let mut max_r = 0u64;
                for &b in &delta.removed {
                    if b < min_r {
                        min_r = b;
                    }
                    if b > max_r {
                        max_r = b;
                    }
                }
                alloc
                    .free_blocks
                    .retain(|b| *b < min_r || *b > max_r || !delta.removed.contains(b));
            }
            if !delta.added.is_empty() {
                alloc.free_blocks.extend(delta.added);
                alloc.compact_tail();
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
        if fs::metadata(&edits_path).is_ok_and(|m| m.len() >= edit_checkpoint_bytes()) {
            self.maybe_spawn_async_checkpoint(config_path)?;
        }
        Ok(())
    }

    /// Triggers an HDFS-style non-blocking background metadata checkpoint:
    /// 1. Atomically rotates `<config>.edits` -> `<config>.edits.ckpt` (O(1) rename).
    /// 2. Clones in-memory metadata at the exact version of `edits.ckpt` and returns immediately,
    ///    releasing the write lock so concurrent reads (`stat`/`lookup`/`readdir`) are never blocked.
    /// 3. Encodes and writes `<config>.meta.ckpt.tmp` in a background thread off-lock, then
    ///    acquires the cluster/cache lock briefly (<1 ms) for the atomic rename + cleanup.
    fn maybe_spawn_async_checkpoint(&mut self, config_path: &Path) -> Result<()> {
        let ckpt_path = Self::edits_ckpt_path(config_path);
        let edits_path = Self::edits_path(config_path);
        let master_path = Self::master_meta_path(config_path);
        let cfg_buf = config_path.to_path_buf();

        {
            let mut active = active_checkpoints()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if active.contains(&cfg_buf) {
                // Another async checkpoint is already running for this config; keep appending
                // to the new `<config>.edits` without blocking.
                return Ok(());
            }
            if ckpt_path.exists() {
                // Leftover `edits.ckpt` from a previous crashed process: consolidate cleanly once.
                drop(active);
                self.save_for_master(config_path)?;
                return Ok(());
            }
            if fs::rename(&edits_path, &ckpt_path).is_err() {
                return Ok(());
            }
            active.insert(cfg_buf.clone());
        }

        // Preserve exact `self.version` (matching the last edit in `edits.ckpt`) so any newer
        // edits appended concurrently to the fresh `<config>.edits` have strictly higher versions.
        let snapshot = self.clone();
        let spawn_res = std::thread::Builder::new()
            .name("zilog-meta-ckpt".to_string())
            .spawn(move || {
                let _guard = CheckpointGuard(cfg_buf.clone());
                let tmp_path = master_path.with_extension("meta.ckpt.tmp");
                let encode_and_write = || -> Result<()> {
                    if let Some(parent) = tmp_path.parent()
                        && !parent.as_os_str().is_empty()
                    {
                        fs::create_dir_all(parent)?;
                    }
                    snapshot.write_redb_to_path(&tmp_path)?;
                    drop(snapshot);
                    crate::fs::finish_async_checkpoint(
                        &cfg_buf,
                        &tmp_path,
                        &master_path,
                        &ckpt_path,
                    )
                };
                if let Err(e) = encode_and_write() {
                    let _ = fs::remove_file(&tmp_path);
                    eprintln!("zilog: async metadata checkpoint failed: {e}");
                }
            });

        if let Err(e) = spawn_res {
            let mut active = active_checkpoints()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            active.remove(&config_path.to_path_buf());
            eprintln!("zilog: failed to spawn async checkpoint thread: {e}");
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
            allocators: None,
        };
        self.append_edit_for_master(config_path, &edit)
    }

    /// Saves metadata locally on the Master (`<config>.meta`) directly to disk without
    /// buffering the entire `redb` database into RAM or double-writing through `/tmp`.
    pub fn save_for_master_to_disk(&mut self, config_path: &Path) -> Result<()> {
        self.version += 1;
        let master_path = Self::master_meta_path(config_path);
        if let Some(parent) = master_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let tmp_path = master_path.with_extension("meta.tmp");
        self.write_redb_to_path(&tmp_path)?;
        fs::rename(&tmp_path, &master_path)?;
        let _ = fs::remove_file(Self::edits_path(config_path));
        let _ = fs::remove_file(Self::edits_ckpt_path(config_path));
        Ok(())
    }

    /// Saves metadata locally on the Master (`<config>.meta`) and returns the serialized DB bytes
    /// (used when Active-Active peers require a full snapshot push).
    pub fn save_for_master(&mut self, config_path: &Path) -> Result<Vec<u8>> {
        self.save_for_master_to_disk(config_path)?;
        let master_path = Self::master_meta_path(config_path);
        Ok(fs::read(&master_path)?)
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
        let is_sqlite = bytes.len() >= 16 && &bytes[..16] == SQLITE_MAGIC;
        let ext = if is_sqlite { "db" } else { "redb" };
        let tmp = std::env::temp_dir().join(format!(
            "zilog_meta_read_{}_{}.{ext}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        fs::write(&tmp, bytes)?;
        let res = if is_sqlite {
            Self::load_sqlite_file(&tmp)
        } else {
            Self::load_redb_file(&tmp)
        };
        let _ = fs::remove_file(&tmp);
        res
    }

    fn load_redb_file(path: &Path) -> Result<Self> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        let mut wait_ms = 5u64;
        let db = loop {
            match Database::open(path) {
                Ok(db) => break db,
                Err(redb::DatabaseError::DatabaseAlreadyOpen)
                    if std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(wait_ms));
                    wait_ms = (wait_ms * 2).min(100);
                }
                Err(e) => {
                    return Err(ZilogError::MetadataDb(format!("redb open: {e}")));
                }
            }
        };
        let read_txn = db
            .begin_read()
            .map_err(|e| ZilogError::MetadataDb(format!("redb begin_read: {e}")))?;

        let version = match read_txn.open_table(REDB_CLUSTER_INFO) {
            Ok(table) => table
                .get("version")
                .map_err(|e| ZilogError::MetadataDb(format!("redb get version: {e}")))?
                .map(|v| v.value())
                .unwrap_or(0),
            Err(redb::TableError::TableDoesNotExist(_)) => 0,
            Err(e) => return Err(ZilogError::MetadataDb(format!("redb open cluster_info: {e}"))),
        };

        let mut files = BTreeMap::new();
        match read_txn.open_table(REDB_FILES) {
            Ok(table) => {
                for item in table
                    .iter()
                    .map_err(|e| ZilogError::MetadataDb(format!("redb iter files: {e}")))?
                {
                    let (k, v) =
                        item.map_err(|e| ZilogError::MetadataDb(format!("redb read file row: {e}")))?;
                    let entry: FileEntry = rmp_serde::from_slice(v.value()).map_err(|e| {
                        ZilogError::MetadataDb(format!("rmp decode file '{}': {e}", k.value()))
                    })?;
                    files.insert(k.value().to_string(), entry);
                }
            }
            Err(redb::TableError::TableDoesNotExist(_)) => {}
            Err(e) => return Err(ZilogError::MetadataDb(format!("redb open files: {e}"))),
        }

        let mut dirs = BTreeMap::new();
        match read_txn.open_table(REDB_DIRS) {
            Ok(table) => {
                for item in table
                    .iter()
                    .map_err(|e| ZilogError::MetadataDb(format!("redb iter dirs: {e}")))?
                {
                    let (k, v) =
                        item.map_err(|e| ZilogError::MetadataDb(format!("redb read dir row: {e}")))?;
                    let entry: DirEntry = rmp_serde::from_slice(v.value()).map_err(|e| {
                        ZilogError::MetadataDb(format!("rmp decode dir '{}': {e}", k.value()))
                    })?;
                    dirs.insert(k.value().to_string(), entry);
                }
            }
            Err(redb::TableError::TableDoesNotExist(_)) => {}
            Err(e) => return Err(ZilogError::MetadataDb(format!("redb open dirs: {e}"))),
        }

        let mut allocators = BTreeMap::new();
        match read_txn.open_table(REDB_ALLOCATORS) {
            Ok(table) => {
                for item in table
                    .iter()
                    .map_err(|e| ZilogError::MetadataDb(format!("redb iter allocators: {e}")))?
                {
                    let (k, v) = item
                        .map_err(|e| ZilogError::MetadataDb(format!("redb read alloc row: {e}")))?;
                    let alloc: DiskAllocator = rmp_serde::from_slice(v.value()).map_err(|e| {
                        ZilogError::MetadataDb(format!("rmp decode allocator '{}': {e}", k.value()))
                    })?;
                    allocators.insert(k.value().to_string(), alloc);
                }
            }
            Err(redb::TableError::TableDoesNotExist(_)) => {}
            Err(e) => return Err(ZilogError::MetadataDb(format!("redb open allocators: {e}"))),
        }

        let mut disk_offline_since = BTreeMap::new();
        match read_txn.open_table(REDB_DISK_OFFLINE) {
            Ok(table) => {
                for item in table
                    .iter()
                    .map_err(|e| ZilogError::MetadataDb(format!("redb iter disk_offline: {e}")))?
                {
                    let (k, v) = item.map_err(|e| {
                        ZilogError::MetadataDb(format!("redb read disk_offline row: {e}"))
                    })?;
                    disk_offline_since.insert(k.value().to_string(), v.value());
                }
            }
            Err(redb::TableError::TableDoesNotExist(_)) => {}
            Err(e) => {
                return Err(ZilogError::MetadataDb(format!(
                    "redb open disk_offline: {e}"
                )));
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
                let replica_blocks: BTreeMap<String, BlockExtents> = serde_json::from_str(&rep_json)?;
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
                        hardlink_id: None,
                        symlink_target: None,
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
                let free_blocks = extent_serde::deserialize_vec_json(&free_json)?;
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

    /// Encodes metadata as a compact pure-Rust `redb` database with MessagePack (`rmp_serde`) values.
    pub fn encode_sqlite_bytes(&self) -> Result<Vec<u8>> {
        self.encode_redb_bytes()
    }

    /// Encodes metadata directly into a pure-Rust `redb` database file at `dest` with
    /// MessagePack (`rmp_serde`) values, sorting & deduplicating `free_blocks` so run-length
    /// encoding compresses millions of freed blocks into compact `[start, len]` extents.
    /// Avoids double-writing through `/tmp` and avoids buffering the whole DB in RAM.
    pub fn write_redb_to_path(&self, dest: &Path) -> Result<()> {
        let _ = fs::remove_file(dest);
        let db = Database::create(dest)
            .map_err(|e| ZilogError::MetadataDb(format!("redb create: {e}")))?;
        let write_txn = db
            .begin_write()
            .map_err(|e| ZilogError::MetadataDb(format!("redb begin_write: {e}")))?;
        {
            let mut t = write_txn
                .open_table(REDB_CLUSTER_INFO)
                .map_err(|e| ZilogError::MetadataDb(format!("redb cluster_info: {e}")))?;
            t.insert("version", self.version)
                .map_err(|e| ZilogError::MetadataDb(format!("redb insert version: {e}")))?;
        }
        {
            let mut t = write_txn
                .open_table(REDB_FILES)
                .map_err(|e| ZilogError::MetadataDb(format!("redb files: {e}")))?;
            for f in self.files.values() {
                let encoded = rmp_serde::to_vec(f).map_err(|e| {
                    ZilogError::MetadataDb(format!("rmp encode file '{}': {e}", f.virtual_path))
                })?;
                t.insert(f.virtual_path.as_str(), encoded.as_slice())
                    .map_err(|e| ZilogError::MetadataDb(format!("redb insert file: {e}")))?;
            }
        }
        {
            let mut t = write_txn
                .open_table(REDB_DIRS)
                .map_err(|e| ZilogError::MetadataDb(format!("redb dirs: {e}")))?;
            for d in self.dirs.values() {
                let encoded = rmp_serde::to_vec(d).map_err(|e| {
                    ZilogError::MetadataDb(format!("rmp encode dir '{}': {e}", d.virtual_path))
                })?;
                t.insert(d.virtual_path.as_str(), encoded.as_slice())
                    .map_err(|e| ZilogError::MetadataDb(format!("redb insert dir: {e}")))?;
            }
        }
        {
            let mut t = write_txn
                .open_table(REDB_ALLOCATORS)
                .map_err(|e| ZilogError::MetadataDb(format!("redb allocators: {e}")))?;
            for (disk_id, alloc) in &self.allocators {
                let encoded = if alloc.free_blocks.len() > 1 {
                    let mut sorted_free = alloc.free_blocks.clone();
                    sorted_free.sort_unstable();
                    sorted_free.dedup();
                    let compact_alloc = DiskAllocator {
                        next_block: alloc.next_block,
                        free_blocks: sorted_free,
                    };
                    rmp_serde::to_vec(&compact_alloc)
                } else {
                    rmp_serde::to_vec(alloc)
                }
                .map_err(|e| {
                    ZilogError::MetadataDb(format!("rmp encode allocator '{disk_id}': {e}"))
                })?;
                t.insert(disk_id.as_str(), encoded.as_slice())
                    .map_err(|e| ZilogError::MetadataDb(format!("redb insert allocator: {e}")))?;
            }
        }
        {
            let mut t = write_txn
                .open_table(REDB_DISK_OFFLINE)
                .map_err(|e| ZilogError::MetadataDb(format!("redb disk_offline: {e}")))?;
            for (disk_id, &since) in &self.disk_offline_since {
                t.insert(disk_id.as_str(), since)
                    .map_err(|e| ZilogError::MetadataDb(format!("redb insert disk_offline: {e}")))?;
            }
        }
        write_txn
            .commit()
            .map_err(|e| ZilogError::MetadataDb(format!("redb commit: {e}")))?;
        Ok(())
    }

    pub fn encode_redb_bytes(&self) -> Result<Vec<u8>> {
        let tmp = std::env::temp_dir().join(format!(
            "zilog_meta_write_{}_{}.redb",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let res = self.write_redb_to_path(&tmp).and_then(|()| Ok(fs::read(&tmp)?));
        let _ = fs::remove_file(&tmp);
        res
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extent_serde_backward_compat() {
        // Legacy flat JSON array decodes identically.
        let legacy = r#"[100,101,102,500,501,9]"#;
        assert_eq!(
            extent_serde::deserialize_vec_json(legacy).unwrap(),
            vec![100, 101, 102, 500, 501, 9]
        );

        // Encoding compacts sequential runs.
        let encoded = extent_serde::serialize_vec_json(&[100, 101, 102, 500, 501, 9]).unwrap();
        assert_eq!(encoded, "[[100,3],[500,2],[9,1]]");

        // Decoding the compacted form returns exact original IDs.
        assert_eq!(
            extent_serde::deserialize_vec_json(&encoded).unwrap(),
            vec![100, 101, 102, 500, 501, 9]
        );

        // Empty list roundtrip.
        assert_eq!(extent_serde::serialize_vec_json(&[]).unwrap(), "[]");
        assert!(extent_serde::deserialize_vec_json("[]").unwrap().is_empty());

        // Map backward-compat decode & compact encode.
        let legacy_map = r#"{"d1":[10,11,12,13]}"#;
        let decoded = extent_serde::deserialize_map_json(legacy_map).unwrap();
        assert_eq!(decoded["d1"], vec![10, 11, 12, 13]);
        assert_eq!(
            extent_serde::serialize_map_json(&decoded).unwrap(),
            r#"{"d1":[[10,4]]}"#
        );
    }
}
