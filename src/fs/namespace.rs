use super::ZilogFs;
use crate::error::{Result, ZilogError};
use crate::metadata::{DirEntry, FileEntry};
use std::path::{Component, Path};

impl ZilogFs {
    /// Deletes a file (moving it to `.Trash/` unless already inside `.Trash/`).
    pub fn delete(&mut self, virtual_path: &str) -> Result<bool> {
        let vpath = normalize_virtual_path(virtual_path)?;
        self.check_parent_dirs_exec(&vpath)?;
        if vpath == ".Trash" || vpath.starts_with(".Trash/") {
            self.delete_permanent(&vpath)?;
            return Ok(true);
        }

        if let Some(existing) = self.metadata.files.get(&vpath) {
            check_posix_perm(existing.uid, existing.gid, existing.mode, true, &vpath)?;
            // If this is a hardlink and another live (non-.Trash) hardlink still exists,
            // unlink this entry directly without moving a redundant copy into `.Trash/` so
            // `nlink` decrements accurately and shared blocks stay untouched.
            if let Some(hl_id) = existing.hardlink_id
                && self.metadata.files.values().any(|other| {
                    other.virtual_path != vpath
                        && !other.virtual_path.starts_with(".Trash/")
                        && other.hardlink_id == Some(hl_id)
                })
            {
                self.delete_permanent(&vpath)?;
                return Ok(true);
            }
        }
        let Some(mut entry) = self.metadata.files.remove(&vpath) else {
            return self.rmdir(&vpath).map(|()| true);
        };

        let trash_path = format!(".Trash/{vpath}");
        // If an older trashed copy exists at the same path, free its blocks first.
        let had_old_trash = if let Some(old_trash) = self.metadata.files.remove(&trash_path) {
            self.free_entry_blocks(&old_trash);
            true
        } else {
            false
        };

        entry.virtual_path = trash_path.clone();
        self.metadata.files.insert(trash_path.clone(), entry);
        self.ensure_parent_dirs(&trash_path);
        if had_old_trash {
            self.compact_all_active_disks();
        }

        // Single incremental RenameFile edit instead of delete + upsert.
        self.save_rename_and_sync_peers(&vpath, &trash_path)?;
        Ok(false)
    }

    /// Permanently deletes a file from metadata, frees its blocks, and compacts trailing free blocks.
    pub fn delete_permanent(&mut self, virtual_path: &str) -> Result<()> {
        let vpath = normalize_virtual_path(virtual_path)?;
        self.check_parent_dirs_exec(&vpath)?;
        if let Some(existing) = self.metadata.files.get(&vpath) {
            check_posix_perm(existing.uid, existing.gid, existing.mode, true, &vpath)?;
        }
        let Some(entry) = self.metadata.files.remove(&vpath) else {
            let prefix = format!("{vpath}/");
            let sub_files: Vec<String> = self
                .metadata
                .files
                .keys()
                .filter(|k| k.starts_with(&prefix))
                .cloned()
                .collect();
            let sub_dirs: Vec<String> = self
                .metadata
                .dirs
                .keys()
                .filter(|k| *k == &vpath || k.starts_with(&prefix))
                .cloned()
                .collect();
            if sub_files.is_empty() && sub_dirs.is_empty() {
                return Err(ZilogError::FileNotFound(vpath));
            }
            for k in sub_files {
                if let Some(e) = self.metadata.files.remove(&k) {
                    self.free_entry_blocks(&e);
                }
            }
            for d in sub_dirs {
                self.metadata.dirs.remove(&d);
            }
            self.reclaim_orphan_blocks();
            self.compact_all_active_disks();
            self.save_and_sync_peers()?;
            return Ok(());
        };

        // Single-file delete: blocks are freed exactly, so skip the O(total blocks)
        // `reclaim_orphan_blocks` scan and the full SQLite snapshot; append one edit instead.
        let is_shared_hardlink = entry.hardlink_id.is_some_and(|hl_id| {
            self.metadata
                .files
                .values()
                .any(|other| other.hardlink_id == Some(hl_id))
        });
        if !is_shared_hardlink {
            self.free_entry_blocks(&entry);
            self.compact_all_active_disks();
        }
        self.save_delete_file_and_sync_peers(&vpath)?;
        Ok(())
    }

    /// Restores a file from `.Trash/<path>` back to `<path>`.
    pub fn restore(&mut self, virtual_path: &str) -> Result<FileEntry> {
        let norm = normalize_virtual_path(virtual_path)?;
        let (trash_path, dest_path) = if let Some(rest) = norm.strip_prefix(".Trash/") {
            (norm.clone(), rest.to_string())
        } else {
            (format!(".Trash/{norm}"), norm)
        };

        let mut entry = self
            .metadata
            .files
            .remove(&trash_path)
            .ok_or_else(|| ZilogError::FileNotFound(trash_path.clone()))?;

        let overwrote = if let Some(existing) = self.metadata.files.remove(&dest_path) {
            self.free_entry_blocks(&existing);
            true
        } else {
            false
        };

        entry.virtual_path = dest_path.clone();
        self.metadata.files.insert(dest_path.clone(), entry.clone());
        self.ensure_parent_dirs(&dest_path);
        if overwrote {
            self.compact_all_active_disks();
        }

        // Single incremental RenameFile edit instead of a full snapshot.
        self.save_rename_and_sync_peers(&trash_path, &dest_path)?;
        Ok(entry)
    }

    /// Permanently deletes all files inside `.Trash/` and reclaims their blocks.
    pub fn empty_trash(&mut self) -> Result<usize> {
        let trash_keys: Vec<String> = self
            .metadata
            .files
            .keys()
            .filter(|k| k.starts_with(".Trash/"))
            .cloned()
            .collect();

        let count = trash_keys.len();
        for key in trash_keys {
            if let Some(entry) = self.metadata.files.remove(&key) {
                self.free_entry_blocks(&entry);
            }
        }

        self.metadata
            .dirs
            .retain(|k, _| k != ".Trash" && !k.starts_with(".Trash/"));

        self.reclaim_orphan_blocks();
        self.compact_all_active_disks();
        self.save_and_sync_peers()?;
        Ok(count)
    }

    /// Returns metadata for a single file.
    pub fn get_entry(&self, virtual_path: &str) -> Result<&FileEntry> {
        let vpath = normalize_virtual_path(virtual_path)?;
        self.metadata
            .files
            .get(&vpath)
            .ok_or_else(|| ZilogError::FileNotFound(vpath))
    }

    /// Creates a virtual directory (and any missing parent directories).
    pub fn mkdir(&mut self, virtual_path: &str) -> Result<DirEntry> {
        let vpath = normalize_virtual_path(virtual_path)?;
        self.check_parent_dirs_exec(&vpath)?;
        self.ensure_parent_dirs(&vpath);
        #[cfg(unix)]
        let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        #[cfg(not(unix))]
        let (uid, gid) = (0u32, 0u32);

        let dir = self
            .metadata
            .dirs
            .entry(vpath.clone())
            .or_insert_with(|| DirEntry {
                virtual_path: vpath,
                uid,
                gid,
                mode: 0o755,
            })
            .clone();

        let vpath_key = dir.virtual_path.clone();
        self.save_dir_and_sync_peers(&vpath_key)?;
        Ok(dir)
    }

    /// Removes an empty virtual directory.
    pub fn rmdir(&mut self, virtual_path: &str) -> Result<()> {
        let vpath = normalize_virtual_path(virtual_path)?;
        self.check_parent_dirs_exec(&vpath)?;
        let prefix = format!("{vpath}/");
        let has_children = self
            .metadata
            .files
            .range(prefix.clone()..)
            .next()
            .is_some_and(|(k, _)| k.starts_with(&prefix))
            || self
                .metadata
                .dirs
                .range(prefix.clone()..)
                .next()
                .is_some_and(|(k, _)| k.starts_with(&prefix));
        if has_children {
            return Err(ZilogError::InvalidPath(format!(
                "Directory not empty: {vpath}"
            )));
        }
        if self.metadata.dirs.remove(&vpath).is_none() {
            return Err(ZilogError::FileNotFound(vpath));
        }
        self.save_delete_dir_and_sync_peers(&vpath)?;
        Ok(())
    }

    /// Renames or moves a virtual file or directory (metadata-only, no block re-copy).
    pub fn rename(&mut self, src_path: &str, dst_path: &str) -> Result<()> {
        let src = normalize_virtual_path(src_path)?;
        let dst = normalize_virtual_path(dst_path)?;
        if src == dst {
            return Ok(());
        }
        self.check_parent_dirs_exec(&src)?;
        self.check_parent_dirs_exec(&dst)?;

        if let Some(mut entry) = self.metadata.files.remove(&src) {
            if let Some(old_dst) = self.metadata.files.remove(&dst) {
                let same_hardlink =
                    entry.hardlink_id.is_some() && entry.hardlink_id == old_dst.hardlink_id;
                if !same_hardlink {
                    self.free_entry_blocks(&old_dst);
                }
            }
            entry.virtual_path = dst.clone();
            self.ensure_parent_dirs(&dst);
            self.metadata.files.insert(dst.clone(), entry);
            self.save_rename_and_sync_peers(&src, &dst)?;
            return Ok(());
        }

        let src_prefix = format!("{src}/");
        let dst_prefix = format!("{dst}/");
        let has_dir = self.metadata.dirs.contains_key(&src)
            || self.metadata.files.keys().any(|k| k.starts_with(&src_prefix));
        if !has_dir {
            return Err(ZilogError::FileNotFound(src));
        }

        self.ensure_parent_dirs(&dst);
        if let Some(mut dir_entry) = self.metadata.dirs.remove(&src) {
            dir_entry.virtual_path = dst.clone();
            self.metadata.dirs.insert(dst.clone(), dir_entry);
        }

        let sub_dirs: Vec<String> = self
            .metadata
            .dirs
            .keys()
            .filter(|k| k.starts_with(&src_prefix))
            .cloned()
            .collect();
        for old_k in sub_dirs {
            if let Some(mut d) = self.metadata.dirs.remove(&old_k) {
                let new_k = format!("{dst_prefix}{}", &old_k[src_prefix.len()..]);
                d.virtual_path = new_k.clone();
                self.metadata.dirs.insert(new_k, d);
            }
        }

        let sub_files: Vec<String> = self
            .metadata
            .files
            .keys()
            .filter(|k| k.starts_with(&src_prefix))
            .cloned()
            .collect();
        for old_k in sub_files {
            if let Some(mut f) = self.metadata.files.remove(&old_k) {
                let new_k = format!("{dst_prefix}{}", &old_k[src_prefix.len()..]);
                if let Some(old_dst) = self.metadata.files.remove(&new_k) {
                    self.free_entry_blocks(&old_dst);
                }
                f.virtual_path = new_k.clone();
                self.metadata.files.insert(new_k, f);
            }
        }

        self.reclaim_orphan_blocks();
        self.save_and_sync_peers()?;
        Ok(())
    }

    /// Creates a hard link at `dst_path` sharing the exact underlying blocks/chunks of `src_path`
    /// with zero extra disk usage. Both entries carry the same `hardlink_id` (matching `src`'s
    /// deterministic `stable_path_fileid` so NFSv3 clients keep the same inode).
    pub fn hardlink(&mut self, src_path: &str, dst_path: &str) -> Result<FileEntry> {
        let src = normalize_virtual_path(src_path)?;
        let dst = normalize_virtual_path(dst_path)?;
        if src == dst {
            return Err(ZilogError::InvalidPath(format!(
                "cannot hardlink '{src}' to itself"
            )));
        }
        self.check_parent_dirs_exec(&src)?;
        self.check_parent_dirs_exec(&dst)?;
        if self.metadata.files.contains_key(&dst) || self.metadata.dirs.contains_key(&dst) {
            return Err(ZilogError::InvalidPath(format!(
                "destination already exists: {dst}"
            )));
        }
        let Some(mut src_entry) = self.metadata.files.get(&src).cloned() else {
            return Err(ZilogError::FileNotFound(src));
        };
        let assigned_new_id = src_entry.hardlink_id.is_none();
        let hl_id = src_entry
            .hardlink_id
            .unwrap_or_else(|| crate::metadata::stable_path_fileid(&src));
        if assigned_new_id {
            src_entry.hardlink_id = Some(hl_id);
            self.metadata.files.insert(src.clone(), src_entry.clone());
            self.save_file_and_sync_peers(&src, true)?;
        }
        let mut dst_entry = src_entry;
        dst_entry.virtual_path = dst.clone();
        self.metadata.files.insert(dst.clone(), dst_entry.clone());
        self.ensure_parent_dirs(&dst);
        self.save_file_and_sync_peers(&dst, true)?;
        Ok(dst_entry)
    }

    /// Creates a symbolic link at `link_path` pointing to `target` (0 blocks allocated on workers).
    pub fn create_symlink(
        &mut self,
        link_path: &str,
        target: &str,
        uid: u32,
        gid: u32,
        mode: u32,
    ) -> Result<FileEntry> {
        let vpath = normalize_virtual_path(link_path)?;
        self.check_parent_dirs_exec(&vpath)?;
        if self.metadata.files.contains_key(&vpath) || self.metadata.dirs.contains_key(&vpath) {
            return Err(ZilogError::InvalidPath(format!(
                "destination already exists: {vpath}"
            )));
        }
        let entry = FileEntry {
            virtual_path: vpath.clone(),
            size: target.len() as u64,
            sha256: String::new(),
            version: 1,
            uid,
            gid,
            mode,
            replica_blocks: std::collections::BTreeMap::new(),
            chunks: Vec::new(),
            hardlink_id: None,
            symlink_target: Some(target.to_string()),
        };
        self.metadata.files.insert(vpath.clone(), entry.clone());
        self.ensure_parent_dirs(&vpath);
        self.save_file_and_sync_peers(&vpath, true)?;
        Ok(entry)
    }

    /// Returns metadata for a directory (including root `""`), defaulting to `0755 root:root`.
    pub fn get_dir_entry(&self, dir_path: &str) -> DirEntry {
        let key = dir_path.trim_matches('/').to_string();
        self.metadata
            .dirs
            .get(&key)
            .cloned()
            .unwrap_or_else(|| DirEntry::with_defaults(key))
    }

    /// Updates POSIX ownership (uid and/or gid) on a file or directory (including `/`).
    pub fn chown(
        &mut self,
        virtual_path: &str,
        uid: Option<u32>,
        gid: Option<u32>,
    ) -> Result<DirEntry> {
        let trimmed = virtual_path.trim_matches('/');
        if trimmed.is_empty() {
            let dir = self
                .metadata
                .dirs
                .entry(String::new())
                .or_insert_with(|| DirEntry::with_defaults(String::new()));
            let mut changed = false;
            if let Some(u) = uid
                && dir.uid != u
            {
                dir.uid = u;
                changed = true;
            }
            if let Some(g) = gid
                && dir.gid != g
            {
                dir.gid = g;
                changed = true;
            }
            let out = dir.clone();
            if changed {
                self.save_dir_and_sync_peers("")?;
            }
            return Ok(out);
        }

        let vpath = normalize_virtual_path(virtual_path)?;
        if let Some(entry) = self.metadata.files.get_mut(&vpath) {
            let mut changed = false;
            if let Some(u) = uid
                && entry.uid != u
            {
                entry.uid = u;
                changed = true;
            }
            if let Some(g) = gid
                && entry.gid != g
            {
                entry.gid = g;
                changed = true;
            }
            let out = DirEntry {
                virtual_path: entry.virtual_path.clone(),
                uid: entry.uid,
                gid: entry.gid,
                mode: entry.mode,
            };
            if changed {
                self.save_file_and_sync_peers(&vpath, true)?;
            }
            return Ok(out);
        }

        if self.dir_exists(&vpath) {
            let dir = self
                .metadata
                .dirs
                .entry(vpath.clone())
                .or_insert_with(|| DirEntry::with_defaults(vpath.clone()));
            let mut changed = false;
            if let Some(u) = uid
                && dir.uid != u
            {
                dir.uid = u;
                changed = true;
            }
            if let Some(g) = gid
                && dir.gid != g
            {
                dir.gid = g;
                changed = true;
            }
            let out = dir.clone();
            if changed {
                self.save_dir_and_sync_peers(&vpath)?;
            }
            return Ok(out);
        }

        Err(ZilogError::FileNotFound(vpath))
    }

    /// Updates POSIX mode bits on a file or directory (including `/`).
    pub fn chmod(&mut self, virtual_path: &str, mode: u32) -> Result<DirEntry> {
        let masked = mode & 0o7777;
        let trimmed = virtual_path.trim_matches('/');
        if trimmed.is_empty() {
            let dir = self
                .metadata
                .dirs
                .entry(String::new())
                .or_insert_with(|| DirEntry::with_defaults(String::new()));
            let changed = dir.mode != masked;
            dir.mode = masked;
            let out = dir.clone();
            if changed {
                self.save_dir_and_sync_peers("")?;
            }
            return Ok(out);
        }

        let vpath = normalize_virtual_path(virtual_path)?;
        if let Some(entry) = self.metadata.files.get_mut(&vpath) {
            let changed = entry.mode != masked;
            entry.mode = masked;
            let out = DirEntry {
                virtual_path: entry.virtual_path.clone(),
                uid: entry.uid,
                gid: entry.gid,
                mode: entry.mode,
            };
            if changed {
                self.save_file_and_sync_peers(&vpath, true)?;
            }
            return Ok(out);
        }

        if self.dir_exists(&vpath) {
            let dir = self
                .metadata
                .dirs
                .entry(vpath.clone())
                .or_insert_with(|| DirEntry::with_defaults(vpath.clone()));
            let changed = dir.mode != masked;
            dir.mode = masked;
            let out = dir.clone();
            if changed {
                self.save_dir_and_sync_peers(&vpath)?;
            }
            return Ok(out);
        }

        Err(ZilogError::FileNotFound(vpath))
    }

    fn dir_exists(&self, dir_path: &str) -> bool {
        if self.metadata.dirs.contains_key(dir_path) {
            return true;
        }
        let prefix = format!("{dir_path}/");
        self.metadata
            .files
            .keys()
            .any(|k| k.starts_with(&prefix))
    }

    pub(super) fn ensure_parent_dirs(&mut self, vpath: &str) {
        let mut cur = Path::new(vpath);
        while let Some(parent) = cur.parent() {
            let s = parent.to_string_lossy();
            if s.is_empty() {
                break;
            }
            self.metadata
                .dirs
                .entry(s.to_string())
                .or_insert_with(|| DirEntry::with_defaults(s.to_string()));
            cur = parent;
        }
    }

    /// Lists all files tracked by zilog-FS.
    pub fn list(&self) -> Vec<&FileEntry> {
        self.metadata.files.values().collect()
    }

    /// Lists all directories tracked by zilog-FS.
    pub fn list_dirs(&self) -> Vec<&DirEntry> {
        self.metadata.dirs.values().collect()
    }

    /// Returns true if `dir_path` exists either as an explicit directory or as a prefix of any file, in O(log N).
    pub fn has_dir(&self, dir_path: &str) -> bool {
        if self.metadata.dirs.contains_key(dir_path) {
            return true;
        }
        let prefix = format!("{dir_path}/");
        self.metadata
            .files
            .range(prefix.clone()..)
            .next()
            .is_some_and(|(k, _)| k.starts_with(&prefix))
    }

    /// Lists files whose virtual path starts with `prefix` in O(log N + K).
    pub fn list_files_with_prefix(&self, prefix: &str) -> Vec<&FileEntry> {
        if prefix.is_empty() {
            return self.metadata.files.values().collect();
        }
        self.metadata
            .files
            .range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .map(|(_, v)| v)
            .collect()
    }

    /// Lists directories whose virtual path starts with `prefix` in O(log N + K).
    pub fn list_dirs_with_prefix(&self, prefix: &str) -> Vec<&DirEntry> {
        if prefix.is_empty() {
            return self.metadata.dirs.values().collect();
        }
        self.metadata
            .dirs
            .range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .map(|(_, v)| v)
            .collect()
    }

    /// Returns the current metadata version counter.
    /// Verifies the calling process has execute/traverse (`0o1`) permission on every ancestor directory of `vpath`.
    pub(crate) fn check_parent_dirs_exec(&self, vpath: &str) -> Result<()> {
        #[cfg(unix)]
        {
            if unsafe { libc::geteuid() } == 0 {
                return Ok(());
            }
            let root = self.get_dir_entry("/");
            check_posix_mode(root.uid, root.gid, root.mode, 0o1, "/")?;
            let parts: Vec<&str> = vpath.split('/').filter(|s| !s.is_empty()).collect();
            let mut cur = String::new();
            for part in parts.iter().take(parts.len().saturating_sub(1)) {
                if !cur.is_empty() {
                    cur.push('/');
                }
                cur.push_str(part);
                let d = self.get_dir_entry(&cur);
                check_posix_mode(d.uid, d.gid, d.mode, 0o1, &cur)?;
            }
        }
        #[cfg(not(unix))]
        {
            let _ = vpath;
        }
        Ok(())
    }

    pub fn metadata_version(&self) -> u64 {
        self.metadata.version
    }

}

#[cfg(unix)]
fn caller_in_group(gid: u32) -> bool {
    if unsafe { libc::getegid() } == gid {
        return true;
    }
    let count = unsafe { libc::getgroups(0, std::ptr::null_mut()) };
    if count <= 0 {
        return false;
    }
    let mut groups = vec![0 as libc::gid_t; count as usize];
    let n = unsafe { libc::getgroups(count, groups.as_mut_ptr()) };
    if n <= 0 {
        return false;
    }
    groups[..n as usize].contains(&gid)
}

pub(crate) fn check_posix_mode(
    uid: u32,
    gid: u32,
    mode: u32,
    needed: u32,
    vpath: &str,
) -> Result<()> {
    #[cfg(unix)]
    {
        let euid = unsafe { libc::geteuid() };
        if euid == 0 {
            return Ok(());
        }
        let shift = if euid == uid {
            6
        } else if caller_in_group(gid) {
            3
        } else {
            0
        };
        if ((mode >> shift) & needed) != needed {
            return Err(ZilogError::PermissionDenied(vpath.to_string()));
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (uid, gid, mode, needed, vpath);
    }
    Ok(())
}

pub(crate) fn check_posix_perm(
    uid: u32,
    gid: u32,
    mode: u32,
    write: bool,
    vpath: &str,
) -> Result<()> {
    let needed = if write { 0o2 } else { 0o4 };
    check_posix_mode(uid, gid, mode, needed, vpath)
}

pub(crate) fn normalize_virtual_path(raw: &str) -> Result<String> {
    if raw.is_empty() || raw.contains('\0') || raw.contains('\\') {
        return Err(ZilogError::InvalidPath(raw.to_string()));
    }
    let mut parts = Vec::new();
    for comp in Path::new(raw).components() {
        match comp {
            Component::Normal(seg) => {
                let s = seg
                    .to_str()
                    .ok_or_else(|| ZilogError::InvalidPath(raw.to_string()))?;
                parts.push(s);
            }
            Component::RootDir | Component::CurDir => {}
            Component::ParentDir | Component::Prefix(_) => {
                return Err(ZilogError::InvalidPath(raw.to_string()));
            }
        }
    }
    if parts.is_empty() {
        return Err(ZilogError::InvalidPath(raw.to_string()));
    }
    Ok(parts.join("/"))
}
