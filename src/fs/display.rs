use super::{DiskUsage, ZilogFs};
use crate::config::DiskState;
use crate::error::{Result, ZilogError};
use std::collections::HashMap;
use std::fs;

fn load_unix_id_map(path: &str) -> HashMap<u32, String> {
    let mut map = HashMap::new();
    let Ok(raw) = fs::read_to_string(path) else {
        return map;
    };
    for line in raw.lines() {
        let mut cols = line.split(':');
        if let (Some(name), Some(_), Some(id_str)) = (cols.next(), cols.next(), cols.next())
            && let Ok(id) = id_str.parse::<u32>()
        {
            map.insert(id, name.to_string());
        }
    }
    map
}

pub fn format_ls_output(zfs: &ZilogFs, path: &str, long: bool, show_desc: bool) -> String {
    format_ls_output_opts(zfs, path, long, show_desc, false)
}

pub fn format_ls_output_opts(
    zfs: &ZilogFs,
    path: &str,
    long: bool,
    show_desc: bool,
    human: bool,
) -> String {
    let prefix = path.trim_matches('/');
    let mut dirs = std::collections::BTreeSet::new();
    let mut files = Vec::new();

    for d in zfs.list_dirs() {
        if d.virtual_path.is_empty() {
            continue;
        }
        let rel = if prefix.is_empty() {
            d.virtual_path.as_str()
        } else if let Some(rest) = d.virtual_path.strip_prefix(&format!("{prefix}/")) {
            rest
        } else {
            continue;
        };
        let first = rel.split('/').next().unwrap_or("");
        if !first.is_empty() {
            dirs.insert(first.to_string());
        }
    }

    for entry in zfs.list() {
        let rel = if prefix.is_empty() {
            entry.virtual_path.as_str()
        } else if entry.virtual_path == prefix {
            files.push((entry.virtual_path.as_str(), entry));
            continue;
        } else if let Some(rest) = entry.virtual_path.strip_prefix(&format!("{prefix}/")) {
            rest
        } else {
            continue;
        };

        if let Some((dir, _)) = rel.split_once('/') {
            dirs.insert(dir.to_string());
        } else {
            files.push((rel, entry));
        }
    }

    let mut out = String::new();
    use std::fmt::Write as _;

    if !long {
        for dir in dirs {
            let _ = writeln!(&mut out, "{dir}/");
        }
        for (name, _) in files {
            let _ = writeln!(&mut out, "{name}");
        }
        return out;
    }

    let users = load_unix_id_map("/etc/passwd");
    let groups = load_unix_id_map("/etc/group");

    struct Row {
        mode: String,
        owner: String,
        size: String,
        ver: String,
        replicas: String,
        sha: String,
        name: String,
    }

    let mut rows = Vec::with_capacity(dirs.len() + files.len());
    for dir in dirs {
        let full_dir = if prefix.is_empty() {
            dir.clone()
        } else {
            format!("{prefix}/{dir}")
        };
        let d_entry = zfs.get_dir_entry(&full_dir);
        let u_name = users
            .get(&d_entry.uid)
            .cloned()
            .unwrap_or_else(|| d_entry.uid.to_string());
        let g_name = groups
            .get(&d_entry.gid)
            .cloned()
            .unwrap_or_else(|| d_entry.gid.to_string());
        rows.push(Row {
            mode: format!("{:04o}", d_entry.mode),
            owner: format!("{u_name}:{g_name}"),
            size: "<DIR>".to_string(),
            ver: "-".to_string(),
            replicas: "-".to_string(),
            sha: "-".to_string(),
            name: format!("{dir}/"),
        });
    }
    let desc_map: HashMap<String, String> = if show_desc {
        zfs.config()
            .disks
            .iter()
            .map(|d| {
                let label = d
                    .description
                    .clone()
                    .unwrap_or_else(|| d.path.display().to_string());
                (d.id.clone(), format!("{}({})", d.id, label))
            })
            .collect()
    } else {
        HashMap::new()
    };

    for (name, entry) in files {
        let u_name = users
            .get(&entry.uid)
            .cloned()
            .unwrap_or_else(|| entry.uid.to_string());
        let g_name = groups
            .get(&entry.gid)
            .cloned()
            .unwrap_or_else(|| entry.gid.to_string());
        let rep_str = if show_desc {
            let mapped: Vec<String> = entry
                .replicas()
                .into_iter()
                .map(|id| desc_map.get(&id).cloned().unwrap_or(id))
                .collect();
            format!("[{}]", mapped.join(","))
        } else {
            format!("[{}]", entry.replicas().join(","))
        };
        let size_str = if human {
            format_bytes(entry.size)
        } else {
            format!("{}B", entry.size)
        };
        rows.push(Row {
            mode: format!("{:04o}", entry.mode),
            owner: format!("{u_name}:{g_name}"),
            size: size_str,
            ver: format!("v{}", entry.version),
            replicas: rep_str,
            sha: entry.sha256[..12].to_string(),
            name: name.to_string(),
        });
    }

    let w_mode = rows.iter().map(|r| r.mode.len()).max().unwrap_or(4);
    let w_owner = rows.iter().map(|r| r.owner.len()).max().unwrap_or(1);
    let w_size = rows.iter().map(|r| r.size.len()).max().unwrap_or(1);
    let w_ver = rows.iter().map(|r| r.ver.len()).max().unwrap_or(2);
    let w_rep = rows.iter().map(|r| r.replicas.len()).max().unwrap_or(1);
    let w_sha = rows.iter().map(|r| r.sha.len()).max().unwrap_or(1);

    for r in rows {
        if show_desc {
            let _ = writeln!(
                &mut out,
                "{:<w_mode$}  {:<w_owner$}  {:>w_size$}  {:<w_ver$}  {:<w_rep$}  {:<w_sha$}  {}",
                r.mode, r.owner, r.size, r.ver, r.replicas, r.sha, r.name
            );
        } else {
            let _ = writeln!(
                &mut out,
                "{:<w_mode$}  {:<w_owner$}  {:>w_size$}  {}",
                r.mode, r.owner, r.size, r.name
            );
        }
    }
    out
}

pub fn format_stat_output(zfs: &ZilogFs, path: &str) -> Result<String> {
    use std::fmt::Write as _;
    let norm = path.trim_matches('/');
    let users = load_unix_id_map("/etc/passwd");
    let groups = load_unix_id_map("/etc/group");
    let desc_map: HashMap<String, String> = zfs
        .config()
        .disks
        .iter()
        .map(|d| {
            let label = d
                .description
                .clone()
                .unwrap_or_else(|| d.path.display().to_string());
            (d.id.clone(), format!("{}({})", d.id, label))
        })
        .collect();

    let mut out = String::new();
    if !norm.is_empty()
        && let Ok(entry) = zfs.get_entry(norm)
    {
        let u = users
            .get(&entry.uid)
            .cloned()
            .unwrap_or_else(|| entry.uid.to_string());
        let g = groups
            .get(&entry.gid)
            .cloned()
            .unwrap_or_else(|| entry.gid.to_string());
        let reps: Vec<String> = entry
            .replicas()
            .into_iter()
            .map(|id| desc_map.get(&id).cloned().unwrap_or(id))
            .collect();
        let _ = writeln!(&mut out, "Path:     /{}", entry.virtual_path);
        let _ = writeln!(&mut out, "Type:     file");
        let _ = writeln!(
            &mut out,
            "Size:     {} B ({})",
            entry.size,
            format_bytes(entry.size)
        );
        let _ = writeln!(&mut out, "Mode:     {:04o}", entry.mode);
        let _ = writeln!(
            &mut out,
            "Owner:    {u}:{g} ({}:{})",
            entry.uid, entry.gid
        );
        let _ = writeln!(&mut out, "Version:  v{}", entry.version);
        let _ = writeln!(&mut out, "SHA256:   {}", entry.sha256);
        let _ = writeln!(&mut out, "Replicas: [{}]", reps.join(", "));
        if !entry.chunks.is_empty() {
            let _ = writeln!(&mut out, "Chunks:   {}", entry.chunks.len());
            for c in &entry.chunks {
                let sha_short = &c.sha256[..c.sha256.len().min(12)];
                if let Some(ec) = &c.ec {
                    let mut shards: Vec<(usize, String)> = c
                        .replica_blocks
                        .keys()
                        .map(|id| {
                            let idx = c.ec_shard_index.get(id).copied().unwrap_or(usize::MAX);
                            let label = desc_map.get(id).cloned().unwrap_or_else(|| id.clone());
                            (idx, format!("{label}[s{idx}]"))
                        })
                        .collect();
                    shards.sort_by_key(|(idx, _)| *idx);
                    let slist: Vec<String> = shards.into_iter().map(|(_, s)| s).collect();
                    let _ = writeln!(
                        &mut out,
                        "  - chunk[{}]: {} B  sha256={}  EC {}+{} (shard={} B)  shards=[{}]",
                        c.index,
                        c.size,
                        sha_short,
                        ec.data_shards,
                        ec.parity_shards,
                        ec.shard_size,
                        slist.join(", ")
                    );
                } else {
                    let creps: Vec<String> = c
                        .replica_blocks
                        .keys()
                        .map(|id| desc_map.get(id).cloned().unwrap_or_else(|| id.clone()))
                        .collect();
                    let _ = writeln!(
                        &mut out,
                        "  - chunk[{}]: {} B  sha256={}  replicas=[{}]",
                        c.index,
                        c.size,
                        sha_short,
                        creps.join(", ")
                    );
                }
            }
        }
        return Ok(out);
    }

    let prefix = if norm.is_empty() {
        String::new()
    } else {
        format!("{norm}/")
    };
    let is_dir = norm.is_empty()
        || zfs.list_dirs().iter().any(|d| d.virtual_path == norm)
        || zfs.list().iter().any(|f| f.virtual_path.starts_with(&prefix));
    if !is_dir {
        return Err(ZilogError::FileNotFound(norm.to_string()));
    }

    let d_entry = zfs.get_dir_entry(norm);
    let u = users
        .get(&d_entry.uid)
        .cloned()
        .unwrap_or_else(|| d_entry.uid.to_string());
    let g = groups
        .get(&d_entry.gid)
        .cloned()
        .unwrap_or_else(|| d_entry.gid.to_string());
    let (dir_cnt, file_cnt, total_bytes) = count_under(zfs, norm);
    let _ = writeln!(&mut out, "Path:       /{norm}");
    let _ = writeln!(&mut out, "Type:       directory");
    let _ = writeln!(&mut out, "Mode:       {:04o}", d_entry.mode);
    let _ = writeln!(
        &mut out,
        "Owner:      {u}:{g} ({}:{})",
        d_entry.uid, d_entry.gid
    );
    let _ = writeln!(&mut out, "Subdirs:    {dir_cnt}");
    let _ = writeln!(&mut out, "Files:      {file_cnt}");
    let _ = writeln!(
        &mut out,
        "Total Size: {} B ({})",
        total_bytes,
        format_bytes(total_bytes)
    );
    Ok(out)
}

pub fn count_under(zfs: &ZilogFs, path: &str) -> (usize, usize, u64) {
    let norm = path.trim_matches('/');
    let prefix = if norm.is_empty() {
        String::new()
    } else {
        format!("{norm}/")
    };

    let mut dirs = std::collections::BTreeSet::new();
    for d in zfs.list_dirs() {
        if d.virtual_path.is_empty() {
            continue;
        }
        if norm.is_empty() || d.virtual_path.starts_with(&prefix) {
            dirs.insert(d.virtual_path.clone());
        }
    }
    let mut files = 0usize;
    let mut bytes = 0u64;
    let mut seen_hardlinks: std::collections::HashSet<u64> = std::collections::HashSet::new();
    for f in zfs.list() {
        if norm.is_empty() || f.virtual_path == norm || f.virtual_path.starts_with(&prefix) {
            files += 1;
            let count_size = match f.hardlink_id {
                Some(hl_id) => seen_hardlinks.insert(hl_id),
                None => true,
            };
            if count_size {
                bytes += f.size;
            }
            if let Some((parent, _)) = f.virtual_path.rsplit_once('/')
                && (norm.is_empty() || parent == norm || parent.starts_with(&prefix))
                && parent != norm
            {
                dirs.insert(parent.to_string());
            }
        }
    }
    (dirs.len(), files, bytes)
}

pub fn format_count_output(zfs: &ZilogFs, path: &str, human: bool) -> String {
    let norm = path.trim_matches('/');
    let display = if norm.is_empty() {
        "/".to_string()
    } else {
        format!("/{norm}")
    };
    let (dirs, files, bytes) = count_under(zfs, norm);
    let sz = if human {
        format_bytes(bytes)
    } else {
        bytes.to_string()
    };
    format!("{dirs:>8}  {files:>8}  {sz:>12}  {display}\n")
}

pub fn format_du_output(zfs: &ZilogFs, path: &str, human: bool, summarize: bool) -> String {
    use std::fmt::Write as _;
    let norm = path.trim_matches('/');
    let fmt_sz = |b: u64| -> String {
        if human {
            format_bytes(b)
        } else {
            b.to_string()
        }
    };

    let mut out = String::new();
    if !norm.is_empty()
        && let Ok(entry) = zfs.get_entry(norm)
    {
        let _ = writeln!(&mut out, "{:>10}  /{}", fmt_sz(entry.size), entry.virtual_path);
        return out;
    }

    let prefix = if norm.is_empty() {
        String::new()
    } else {
        format!("{norm}/")
    };

    if summarize {
        let (_, _, total) = count_under(zfs, norm);
        let disp = if norm.is_empty() {
            "/".to_string()
        } else {
            format!("/{norm}")
        };
        let _ = writeln!(&mut out, "{:>10}  {disp}", fmt_sz(total));
        return out;
    }

    let mut totals: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();
    for d in zfs.list_dirs() {
        if d.virtual_path.is_empty() {
            continue;
        }
        let rel = if prefix.is_empty() {
            d.virtual_path.as_str()
        } else if let Some(rest) = d.virtual_path.strip_prefix(&prefix) {
            rest
        } else {
            continue;
        };
        let first = rel.split('/').next().unwrap_or("");
        if !first.is_empty() {
            totals.entry(format!("{prefix}{first}")).or_insert(0);
        }
    }

    let mut grand_total = 0u64;
    let mut seen_hardlinks: std::collections::HashSet<u64> = std::collections::HashSet::new();
    for f in zfs.list() {
        let rel = if prefix.is_empty() {
            f.virtual_path.as_str()
        } else if let Some(rest) = f.virtual_path.strip_prefix(&prefix) {
            rest
        } else {
            continue;
        };
        let count_size = match f.hardlink_id {
            Some(hl_id) => seen_hardlinks.insert(hl_id),
            None => true,
        };
        if count_size {
            grand_total += f.size;
            let first = rel.split('/').next().unwrap_or("");
            if !first.is_empty() {
                *totals.entry(format!("{prefix}{first}")).or_insert(0) += f.size;
            }
        }
    }

    for (k, b) in totals {
        let _ = writeln!(&mut out, "{:>10}  /{k}", fmt_sz(b));
    }
    let disp = if norm.is_empty() {
        "/".to_string()
    } else {
        format!("/{norm}")
    };
    let _ = writeln!(&mut out, "{:>10}  {disp}", fmt_sz(grand_total));
    out
}

pub fn find_entries(zfs: &ZilogFs, path: &str, name_pattern: Option<&str>) -> Vec<String> {
    let norm = path.trim_matches('/');
    let prefix = if norm.is_empty() {
        String::new()
    } else {
        format!("{norm}/")
    };
    let matches_pat = |full: &str| -> bool {
        let Some(pat) = name_pattern else {
            return true;
        };
        let base = full.rsplit('/').next().unwrap_or(full);
        if let Some(sub) = pat.strip_prefix('*').and_then(|s| s.strip_suffix('*')) {
            base.contains(sub)
        } else if let Some(suf) = pat.strip_prefix('*') {
            base.ends_with(suf)
        } else if let Some(pre) = pat.strip_suffix('*') {
            base.starts_with(pre)
        } else {
            base == pat
        }
    };

    let mut results = std::collections::BTreeSet::new();
    for d in zfs.list_dirs() {
        if d.virtual_path.is_empty() {
            continue;
        }
        if (norm.is_empty() || d.virtual_path == norm || d.virtual_path.starts_with(&prefix))
            && matches_pat(&d.virtual_path)
        {
            results.insert(format!("/{}/", d.virtual_path));
        }
    }
    for f in zfs.list() {
        if (norm.is_empty() || f.virtual_path == norm || f.virtual_path.starts_with(&prefix))
            && matches_pat(&f.virtual_path)
        {
            results.insert(format!("/{}", f.virtual_path));
        }
    }
    results.into_iter().collect()
}

pub fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut val = bytes as f64;
    let mut idx = 0;
    while val >= 1024.0 && idx < UNITS.len() - 1 {
        val /= 1024.0;
        idx += 1;
    }
    if idx == 0 {
        format!("{bytes} B")
    } else {
        format!("{val:.1} {}", UNITS[idx])
    }
}

pub fn format_disk_usage_table(usages: &[DiskUsage]) -> String {
    struct Row {
        id: String,
        state: String,
        blk: String,
        fs_total: String,
        fs_avail: String,
        use_pct: String,
        desc: String,
    }

    let mut rows = Vec::with_capacity(usages.len() + 1);
    rows.push(Row {
        id: "Disk".into(),
        state: "State".into(),
        blk: "zilog.blk".into(),
        fs_total: "FS Total".into(),
        fs_avail: "FS Avail".into(),
        use_pct: "FS Use%".into(),
        desc: "Host / Path".into(),
    });

    for u in usages {
        let state = match (u.state, u.exists) {
            (DiskState::Active, true) => "active",
            (DiskState::Active, false) => "missing",
            (DiskState::Decommissioned, _) => "decom",
        };
        let (fs_total, fs_avail, use_pct) = match (u.fs_total_bytes, u.fs_avail_bytes) {
            (Some(t), Some(a)) if t > 0 => {
                let used = t.saturating_sub(a);
                let pct = ((used as f64 / t as f64) * 100.0).round() as u64;
                (format_bytes(t), format_bytes(a), format!("{pct}%"))
            }
            _ => ("-".into(), "-".into(), "-".into()),
        };
        rows.push(Row {
            id: u.id.clone(),
            state: state.into(),
            blk: format_bytes(u.blk_allocated_bytes.unwrap_or(u.blk_bytes)),
            fs_total,
            fs_avail,
            use_pct,
            desc: u.description.clone().unwrap_or_else(|| "-".into()),
        });
    }

    let w_id = rows.iter().map(|r| r.id.len()).max().unwrap_or(4);
    let w_st = rows.iter().map(|r| r.state.len()).max().unwrap_or(5);
    let w_blk = rows.iter().map(|r| r.blk.len()).max().unwrap_or(9);
    let w_tot = rows.iter().map(|r| r.fs_total.len()).max().unwrap_or(8);
    let w_avl = rows.iter().map(|r| r.fs_avail.len()).max().unwrap_or(8);
    let w_pct = rows.iter().map(|r| r.use_pct.len()).max().unwrap_or(7);

    let mut out = String::new();
    for r in rows {
        use std::fmt::Write as _;
        let _ = writeln!(
            &mut out,
            "{:<w_id$}  {:<w_st$}  {:>w_blk$}  {:>w_tot$}  {:>w_avl$}  {:>w_pct$}  {}",
            r.id, r.state, r.blk, r.fs_total, r.fs_avail, r.use_pct, r.desc
        );
    }
    out
}

/// Formats full disk list including HTTP endpoint URLs (for `zilog-fs disk list`).
pub fn format_disk_list_table(usages: &[DiskUsage]) -> String {
    struct Row {
        id: String,
        state: String,
        blk: String,
        fs_total: String,
        fs_avail: String,
        desc: String,
        endpoint: String,
    }

    let mut rows = Vec::with_capacity(usages.len() + 1);
    rows.push(Row {
        id: "Disk".into(),
        state: "State".into(),
        blk: "zilog.blk".into(),
        fs_total: "FS Total".into(),
        fs_avail: "FS Avail".into(),
        desc: "Host / Path".into(),
        endpoint: "Endpoint".into(),
    });

    for u in usages {
        let state = match (u.state, u.exists) {
            (DiskState::Active, true) => "active",
            (DiskState::Active, false) => "missing",
            (DiskState::Decommissioned, _) => "decom",
        };
        let (fs_total, fs_avail) = match (u.fs_total_bytes, u.fs_avail_bytes) {
            (Some(t), Some(a)) => (format_bytes(t), format_bytes(a)),
            _ => ("-".into(), "-".into()),
        };
        rows.push(Row {
            id: u.id.clone(),
            state: state.into(),
            blk: format_bytes(u.blk_bytes),
            fs_total,
            fs_avail,
            desc: u.description.clone().unwrap_or_else(|| "-".into()),
            endpoint: u.path.display().to_string(),
        });
    }

    let w_id = rows.iter().map(|r| r.id.len()).max().unwrap_or(4);
    let w_st = rows.iter().map(|r| r.state.len()).max().unwrap_or(5);
    let w_blk = rows.iter().map(|r| r.blk.len()).max().unwrap_or(9);
    let w_tot = rows.iter().map(|r| r.fs_total.len()).max().unwrap_or(8);
    let w_avl = rows.iter().map(|r| r.fs_avail.len()).max().unwrap_or(8);
    let w_desc = rows.iter().map(|r| r.desc.len()).max().unwrap_or(11);

    let mut out = String::new();
    for r in rows {
        use std::fmt::Write as _;
        let _ = writeln!(
            &mut out,
            "{:<w_id$}  {:<w_st$}  {:>w_blk$}  {:>w_tot$}  {:>w_avl$}  {:<w_desc$}  {}",
            r.id, r.state, r.blk, r.fs_total, r.fs_avail, r.desc, r.endpoint
        );
    }
    out
}

/// Formats worker node summary grouped by host (for `zilog-fs node list`).
pub fn format_node_list_table(zfs: &ZilogFs, usages: &[DiskUsage]) -> String {
    use std::collections::BTreeMap;
    #[derive(Default)]
    struct NodeAgg {
        hostname: String,
        endpoint: String,
        active: usize,
        decom: usize,
        missing: usize,
        total_bytes: u64,
        avail_bytes: u64,
        blk_bytes: u64,
    }

    let mut nodes: BTreeMap<String, NodeAgg> = BTreeMap::new();
    for (d, u) in zfs.config().disks.iter().zip(usages.iter()) {
        let host = d.host_key();
        let agg = nodes.entry(host.clone()).or_default();
        if agg.hostname.is_empty() {
            agg.hostname = u
                .description
                .as_deref()
                .and_then(|s| s.split(':').next())
                .unwrap_or(&host)
                .to_string();
        }
        if agg.endpoint.is_empty() {
            let p = d.path.display().to_string();
            agg.endpoint = p
                .split("/disks/")
                .next()
                .unwrap_or(&p)
                .to_string();
        }
        match (u.state, u.exists) {
            (DiskState::Active, true) => agg.active += 1,
            (DiskState::Active, false) => agg.missing += 1,
            (DiskState::Decommissioned, _) => agg.decom += 1,
        }
        agg.blk_bytes += u.blk_bytes;
        if let (Some(t), Some(a)) = (u.fs_total_bytes, u.fs_avail_bytes) {
            agg.total_bytes += t;
            agg.avail_bytes += a;
        }
    }

    struct Row {
        host: String,
        name: String,
        disks: String,
        blk: String,
        total: String,
        avail: String,
        use_pct: String,
        endpoint: String,
    }

    let mut rows = Vec::with_capacity(nodes.len() + 1);
    rows.push(Row {
        host: "Host".into(),
        name: "Hostname".into(),
        disks: "Disks (act/mis/dec)".into(),
        blk: "zilog.blk".into(),
        total: "FS Total".into(),
        avail: "FS Avail".into(),
        use_pct: "Use%".into(),
        endpoint: "Worker Endpoint".into(),
    });

    for (host, agg) in nodes {
        let pct = if agg.total_bytes > 0 {
            let used = agg.total_bytes.saturating_sub(agg.avail_bytes);
            format!(
                "{}%",
                ((used as f64 / agg.total_bytes as f64) * 100.0).round() as u64
            )
        } else {
            "-".into()
        };
        rows.push(Row {
            host,
            name: agg.hostname,
            disks: format!("{}/{}/{}", agg.active, agg.missing, agg.decom),
            blk: format_bytes(agg.blk_bytes),
            total: format_bytes(agg.total_bytes),
            avail: format_bytes(agg.avail_bytes),
            use_pct: pct,
            endpoint: agg.endpoint,
        });
    }

    let w_host = rows.iter().map(|r| r.host.len()).max().unwrap_or(4);
    let w_name = rows.iter().map(|r| r.name.len()).max().unwrap_or(8);
    let w_disks = rows.iter().map(|r| r.disks.len()).max().unwrap_or(5);
    let w_blk = rows.iter().map(|r| r.blk.len()).max().unwrap_or(9);
    let w_tot = rows.iter().map(|r| r.total.len()).max().unwrap_or(8);
    let w_avl = rows.iter().map(|r| r.avail.len()).max().unwrap_or(8);
    let w_pct = rows.iter().map(|r| r.use_pct.len()).max().unwrap_or(4);

    let mut out = String::new();
    for r in rows {
        use std::fmt::Write as _;
        let _ = writeln!(
            &mut out,
            "{:<w_host$}  {:<w_name$}  {:<w_disks$}  {:>w_blk$}  {:>w_tot$}  {:>w_avl$}  {:>w_pct$}  {}",
            r.host, r.name, r.disks, r.blk, r.total, r.avail, r.use_pct, r.endpoint
        );
    }
    out
}
