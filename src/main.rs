use clap::{Parser, Subcommand};
use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::PathBuf;
use std::process;
use zilog_fs::{
    find_entries, format_count_output, format_disk_usage_table, format_du_output,
    format_ls_output_opts, format_stat_output, read_sync_log, sync_log_path, Result, ZilogFs,
};

#[derive(Parser)]
#[command(name = "zilog-fs", version, about = "Replicated virtual filesystem with configurable disks, safe decom, and auto-sync")]
struct Cli {
    /// Path to zilog-FS TOML configuration file
    #[arg(
        short,
        long,
        env = "ZILOG_FS_CONFIG",
        default_value = "/etc/zilog-fs/zilog-fs.toml",
        global = true
    )]
    config: PathBuf,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum LinkCommands {
    /// Add a one-way async replication link to another zilog-FS cluster
    Add {
        /// Unique link name (e.g. backup-179)
        name: String,
        /// Target Master Control API URL (e.g. http://192.168.100.179:9001)
        #[arg(long)]
        peer: String,
        /// Target cluster token (`zilog-fs token` on the destination cluster)
        #[arg(long)]
        token: String,
        /// Optional target S3 gateway URL (defaults to http://<peer-host>:9000)
        #[arg(long)]
        s3_peer: Option<String>,
        /// Optional virtual path prefix filter (e.g. /hdd-immich; default = all)
        #[arg(long, default_value = "")]
        prefix: String,
    },
    /// Show status, checkpoint offset, and sync stats for all links
    Status,
    /// Reconcile & close any data gap for a link (supports --dry-run, --delete, --fast)
    Sync {
        /// Link name (e.g. backup-dev)
        name: String,
        /// Exact mirror mode: delete files/dirs on target that no longer exist locally (within prefix)
        #[arg(long)]
        delete: bool,
        /// Preview missing/changed/extra gap without changing target
        #[arg(long)]
        dry_run: bool,
        /// Fast mode: compare file size only instead of size + sha256
        #[arg(long)]
        fast: bool,
    },
    /// Pause a cluster link without losing its checkpoint
    Pause { name: String },
    /// Resume a paused cluster link from its last checkpoint
    Resume { name: String },
    /// Remove a cluster link permanently
    Rm { name: String },
}

#[derive(Subcommand)]
enum Commands {
    /// Initialize a new zilog-FS cluster on specified disks
    Init {
        /// Target replication factor
        #[arg(short, long, default_value_t = 2)]
        replication: usize,

        /// Minimum allowed active replicas/disks (must be >= 1)
        #[arg(short, long, default_value_t = 1)]
        min_replication: usize,

        /// Disk specification '<id>=<path>' or '<path>' (optional; workers can join later)
        #[arg(short, long = "disk", value_parser = parse_disk_spec)]
        disks: Vec<(String, PathBuf)>,
    },

    /// Store a local file into zilog-FS (supports '/' or '<dir>/' to keep the local filename)
    Put {
        local_path: PathBuf,
        #[arg(default_value = "/")]
        virtual_path: String,
    },

    /// Read a file from zilog-FS (writes to file/dir if output_path is given, or stdout if omitted)
    Get {
        virtual_path: String,
        output_path: Option<PathBuf>,
    },

    /// Print a file's contents to stdout
    Cat { virtual_path: String },

    /// Create a virtual directory in zilog-FS
    Mkdir { virtual_path: String },

    /// Remove a file from zilog-FS (moves to .Trash unless --permanent or already in .Trash)
    Rm {
        virtual_path: String,
        /// Permanently delete and reclaim disk blocks immediately
        #[arg(short = 'f', long)]
        permanent: bool,
    },

    /// Restore a file from .Trash back to its original path
    Restore { virtual_path: String },

    /// Permanently delete all files in .Trash and reclaim disk blocks
    EmptyTrash,

    /// Change file owner and/or group (e.g. '1000:1000', 'www-data:www-data', ':staff')
    Chown { owner: String, virtual_path: String },

    /// Change file permissions in octal (e.g. '0644', '755')
    Chmod { mode: String, virtual_path: String },

    /// List files in zilog-FS (use -l/--long for details, -D/--disk-desc for replica disks, -H for human sizes)
    Ls {
        #[arg(default_value = "/")]
        path: String,
        /// Show permissions, owner, size, and name
        #[arg(short, long)]
        long: bool,
        /// Show version, replica disks, worker description, and sha256 details
        #[arg(short = 'D', long = "disk-desc")]
        disk_desc: bool,
        /// Human-readable sizes (e.g. 50.3 MiB)
        #[arg(short = 'H', long = "human-readable")]
        human: bool,
    },

    /// Show detailed metadata and replica/chunk placement for a single file or directory
    Stat {
        virtual_path: String,
    },

    /// Estimate space usage under a virtual path (supports -h human-readable, -s summarize)
    #[command(disable_help_flag = true)]
    Du {
        #[arg(default_value = "/")]
        path: String,
        /// Print sizes in human-readable format (e.g. 50.3 MiB)
        #[arg(short = 'h', long = "human-readable")]
        human: bool,
        /// Display only a total for the specified path
        #[arg(short = 's', long)]
        summarize: bool,
        #[arg(long = "help", action = clap::ArgAction::Help)]
        help: Option<bool>,
    },

    /// Count directories, files, and total bytes under a virtual path (like `hdfs dfs -count`)
    #[command(disable_help_flag = true)]
    Count {
        #[arg(default_value = "/")]
        path: String,
        /// Print sizes in human-readable format
        #[arg(short = 'h', long = "human-readable")]
        human: bool,
        #[arg(long = "help", action = clap::ArgAction::Help)]
        help: Option<bool>,
    },

    /// Move or rename a file or directory inside zilog-FS
    Mv {
        src: String,
        dst: String,
    },

    /// Copy a file inside zilog-FS
    Cp {
        src: String,
        dst: String,
    },

    /// Print the first N lines of a file in zilog-FS
    Head {
        virtual_path: String,
        #[arg(short = 'n', long, default_value_t = 10)]
        lines: usize,
    },

    /// Print the last N lines of a file in zilog-FS
    Tail {
        virtual_path: String,
        #[arg(short = 'n', long, default_value_t = 10)]
        lines: usize,
    },

    /// Find files and directories matching an optional name pattern (supports '*')
    Find {
        #[arg(default_value = "/")]
        path: String,
        #[arg(long = "name")]
        name: Option<String>,
    },

    /// Show cluster health, disks, and replication status
    Status {
        /// Also display actual on-disk (zilog.blk, zilog.meta) and filesystem sizes per disk
        #[arg(short = 'd', long = "disk-usage")]
        disk_usage: bool,
    },

    /// Show actual on-disk and filesystem space usage per disk
    Df,

    /// Decommission a disk safely (keeps cluster alive as long as active >= min_replication)
    Decom { disk: String },

    /// Decommission all active disks on a host (by IP or hostname, e.g. '192.168.100.22' or 'dev-2')
    DecomHost { host: String },

    /// Permanently remove a decommissioned host's disks (and peer entry) from cluster config
    #[command(visible_alias = "delete-host")]
    RmHost {
        host: String,
        /// Force removal even if disks on the host are still active (keeps active >= min_replication)
        #[arg(short = 'f', long)]
        force: bool,
    },

    /// Recommission an existing disk or add a new disk and auto-sync replicas
    Recom {
        disk_id: String,
        #[arg(short, long)]
        path: Option<PathBuf>,
    },

    /// Recommission all decommissioned disks on a host (by IP or hostname) and auto-sync replicas
    RecomHost { host: String },

    /// Manually trigger replica synchronization across all active disks (or show sync log with --status)
    Sync {
        /// Show sync history log instead of running sync
        #[arg(long)]
        status: bool,
        /// Number of recent log lines to display with --status
        #[arg(short = 'n', long, default_value_t = 30)]
        lines: usize,
        /// Remove metadata entries for unrecoverable files with 0 surviving replicas
        #[arg(long = "prune-lost")]
        prune_lost: bool,
        /// Fast sync: only check & repair files that are currently under-replicated
        #[arg(long)]
        fast: bool,
    },

    /// Show recent sync/rebalance log entries
    SyncStatus {
        /// Number of recent log lines to display
        #[arg(short = 'n', long, default_value_t = 30)]
        lines: usize,
    },

    /// Rebalance replicas evenly across active disks and compact zilog.blk holes
    Rebalance,

    /// Show or generate the cluster join token for workers
    Token,

    /// Show, generate, rotate, or disable S3 access key & secret key credentials
    S3Key {
        /// Generate a new access key and secret key pair (overwrites existing keys)
        #[arg(long, alias = "generate")]
        rotate: bool,
        /// Disable S3 authentication by removing configured keys from config
        #[arg(long)]
        disable: bool,
    },

    /// Upload straight to workers; the master only allocates and commits metadata
    PutDirect {
        /// Master control API URL, e.g. http://127.0.0.1:9000
        master: String,
        local_path: PathBuf,
        virtual_path: String,
    },

    /// Bump the fencing epoch (run on the master being promoted; older masters get rejected)
    BumpEpoch,

    /// Join as a new Active-Active Master by pulling config & metadata from an existing Master
    MasterJoin {
        /// Existing Master control URL (e.g. http://192.168.100.21:9001)
        #[arg(short, long)]
        peer: String,
        /// Cluster token (`zilog-fs token` from existing Master)
        #[arg(short, long)]
        token: String,
    },

    /// Manage Active-Active Master peer URLs (add, rm, ls)
    Peer {
        /// Action: 'add', 'rm', or 'ls'
        action: String,
        /// Peer Master control URL (e.g. http://192.168.100.23:9001)
        url: Option<String>,
    },

    /// Manage one-way async cluster linking / realtime replication (add, status, sync, pause, resume, rm)
    Link {
        #[command(subcommand)]
        action: LinkCommands,
    },

    /// List worker nodes with full endpoint URLs (`zilog-fs node list`)
    Node {
        /// Action: 'list' (default)
        #[arg(default_value = "list")]
        action: String,
    },

    /// List cluster disks with full endpoint URLs (`zilog-fs disk list`)
    Disk {
        /// Action: 'list' (default)
        #[arg(default_value = "list")]
        action: String,
    },

    /// Run a zilog-FS storage worker HTTP node (supports worker.toml or multiple --disk flags)
    Worker {
        /// Path to worker TOML config file (if omitted, uses CLI flags)
        #[arg(long)]
        worker_config: Option<PathBuf>,
        /// Listen address (e.g. 0.0.0.0:7001)
        #[arg(short, long, default_value = "0.0.0.0:7001")]
        listen: String,
        /// Advertised URL for master callbacks (e.g. http://192.168.100.81:7001)
        #[arg(short, long)]
        advertise: Option<String>,
        /// Master control URL to auto-join (e.g. http://192.168.100.80:9001)
        #[arg(short, long)]
        master: Option<String>,
        /// Cluster join token from master (`zilog-fs token`)
        #[arg(short, long)]
        token: Option<String>,
        /// Wipe existing zilog.blk/zilog.meta in worker disk(s) on join
        #[arg(long)]
        clean: bool,
        /// Disk specification '<id>=<path>' or '<path>' (repeatable)
        #[arg(short, long = "disk")]
        disks: Vec<String>,
    },

    /// Generate a worker.toml config file for systemd / multi-disk worker
    WorkerInit {
        /// Output worker config path
        #[arg(long, default_value = "/etc/zilog-fs/worker.toml")]
        worker_config: PathBuf,
        #[arg(short, long, default_value = "0.0.0.0:7001")]
        listen: String,
        #[arg(short, long)]
        advertise: Option<String>,
        #[arg(short, long)]
        master: Option<String>,
        /// Cluster join token from master (`zilog-fs token`)
        #[arg(short, long)]
        token: Option<String>,
        #[arg(long)]
        clean: bool,
        /// Disk specification '<id>=<path>' or '<path>' (auto-generates random id)
        #[arg(short, long = "disk", required = true, value_parser = parse_disk_spec)]
        disks: Vec<(String, PathBuf)>,
    },

    /// Run Master node: S3/S3A gateway + Control API (/cluster/join) + NFSv3 + background scrub
    Master {
        /// S3/S3A HTTP listen address
        #[arg(long, default_value = "0.0.0.0:9000")]
        s3_listen: String,
        /// Master cluster control API listen address
        #[arg(long, default_value = "0.0.0.0:9001")]
        control_listen: String,
        /// Optional NFSv3 TCP listen address (e.g. 0.0.0.0:2049)
        #[arg(long, default_value = "0.0.0.0:2049")]
        nfs_listen: String,
        /// Background scrub/sync interval in seconds (0 to disable)
        #[arg(long, default_value_t = 60)]
        scrub_interval: u64,
    },

    /// Run a standalone NFSv3 server backed by zilog-FS
    Nfs {
        /// NFSv3 listen address (e.g. 0.0.0.0:2049)
        #[arg(short, long, default_value = "0.0.0.0:2049")]
        listen: String,
    },

    /// Install a systemd service unit for 'worker' or 'master'
    InstallService {
        /// Role: 'worker' or 'master'
        role: String,
        /// Config file path for the service
        #[arg(long)]
        service_config: Option<PathBuf>,
    },

    /// Auto-update zilog-fs binary from Master and restart zilog-fs-worker.service
    Update {
        /// Master control URL (defaults to `master` in /etc/zilog-fs/worker.toml)
        #[arg(short, long)]
        master: Option<String>,
        /// Cluster token (defaults to `token` in /etc/zilog-fs/worker.toml)
        #[arg(short, long)]
        token: Option<String>,
        /// Worker config file path
        #[arg(long, default_value = "/etc/zilog-fs/worker.toml")]
        worker_config: PathBuf,
    },

    /// Run an S3-compatible HTTP gateway backed by zilog-FS (with optional background scrub)
    S3 {
        /// Listen address (e.g. 0.0.0.0:9000)
        #[arg(short, long, default_value = "0.0.0.0:9000")]
        listen: String,
        /// Optional cluster control API listen address (e.g. 0.0.0.0:9001)
        #[arg(long)]
        control_listen: Option<String>,
        /// Background scrub/sync interval in seconds (0 to disable)
        #[arg(long, default_value_t = 60)]
        scrub_interval: u64,
    },

    /// Run a standalone background scrub/auto-heal daemon
    Daemon {
        /// Scrub/sync interval in seconds
        #[arg(short, long, default_value_t = 60)]
        interval: u64,
    },
}

fn parse_disk_spec(s: &str) -> std::result::Result<(String, PathBuf), String> {
    if let Some((id, path)) = s.split_once('=') {
        if id.trim().is_empty() || path.trim().is_empty() {
            return Err(format!("Disk id and path cannot be empty in '{s}'"));
        }
        Ok((id.trim().to_string(), PathBuf::from(path.trim())))
    } else {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            return Err("Disk path cannot be empty".to_string());
        }
        let rand_id = format!("d-{}", &zilog_fs::ZilogConfig::generate_token()[..8]);
        Ok((rand_id, PathBuf::from(trimmed)))
    }
}

fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Commands::Init {
            replication,
            min_replication,
            disks,
        } => {
            let zfs = ZilogFs::init(&cli.config, replication, min_replication, disks)?;
            let status = zfs.status();
            println!(
                "Initialized zilog-FS at {} (replication={}, min_replication={}, active_disks={}, token={})",
                cli.config.display(),
                status.replication_factor,
                status.min_replication,
                status.active_disks.len(),
                zfs.config().cluster_token
            );
        }
        Commands::Put {
            local_path,
            virtual_path,
        } => {
            let mut zfs = ZilogFs::open(&cli.config)?;
            let target_vpath = if virtual_path == "/" || virtual_path.ends_with('/') {
                let fname = local_path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .ok_or_else(|| {
                        zilog_fs::ZilogError::InvalidPath(local_path.display().to_string())
                    })?;
                format!("{}{}", virtual_path, fname)
            } else {
                virtual_path
            };
            let entry = zfs.put_file(&target_vpath, &local_path)?;
            println!(
                "Stored '{}' ({} bytes, v{}, replicas={:?})",
                entry.virtual_path,
                entry.size,
                entry.version,
                entry.replicas()
            );
        }
        Commands::Get {
            virtual_path,
            output_path,
        } => {
            let zfs = ZilogFs::open_readonly(&cli.config)?;
            if let Some(out) = output_path {
                let dest = if out.is_dir() {
                    let fname = PathBuf::from(virtual_path.trim_matches('/'))
                        .file_name()
                        .map(|n| n.to_os_string())
                        .ok_or_else(|| zilog_fs::ZilogError::InvalidPath(virtual_path.clone()))?;
                    out.join(fname)
                } else {
                    out
                };
                let mut f = fs::File::create(&dest)?;
                zfs.get_to_writer(&virtual_path, &mut f)?;
                #[cfg(unix)]
                if let Ok(entry) = zfs.get_entry(&virtual_path) {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = fs::set_permissions(&dest, fs::Permissions::from_mode(entry.mode));
                    let _ = std::os::unix::fs::chown(&dest, Some(entry.uid), Some(entry.gid));
                }
                println!("Wrote '{}' to {}", virtual_path, dest.display());
            } else {
                let mut stdout = io::stdout().lock();
                zfs.get_to_writer(&virtual_path, &mut stdout)?;
            }
        }
        Commands::Cat { virtual_path } => {
            let zfs = ZilogFs::open_readonly(&cli.config)?;
            let mut stdout = io::stdout().lock();
            zfs.get_to_writer(&virtual_path, &mut stdout)?;
        }
        Commands::Mkdir { virtual_path } => {
            let mut zfs = ZilogFs::open(&cli.config)?;
            let dir = zfs.mkdir(&virtual_path)?;
            println!("Created directory '/{}'", dir.virtual_path);
        }
        Commands::Rm {
            virtual_path,
            permanent,
        } => {
            let mut zfs = ZilogFs::open(&cli.config)?;
            if permanent {
                zfs.delete_permanent(&virtual_path)?;
                println!("Permanently deleted '{}'", virtual_path);
            } else {
                let was_perm = zfs.delete(&virtual_path)?;
                if was_perm {
                    println!("Permanently deleted '{}'", virtual_path);
                } else {
                    println!("Moved '{}' to .Trash/", virtual_path.trim_start_matches('/'));
                }
            }
        }
        Commands::Restore { virtual_path } => {
            let mut zfs = ZilogFs::open(&cli.config)?;
            let entry = zfs.restore(&virtual_path)?;
            println!("Restored '{}' from .Trash", entry.virtual_path);
        }
        Commands::EmptyTrash => {
            let mut zfs = ZilogFs::open(&cli.config)?;
            let count = zfs.empty_trash()?;
            println!("Emptied .Trash ({count} file(s) permanently deleted)");
        }
        Commands::Chown {
            owner,
            virtual_path,
        } => {
            let mut zfs = ZilogFs::open(&cli.config)?;
            let (uid, gid) = parse_owner_spec(&owner)?;
            let entry = zfs.chown(&virtual_path, uid, gid)?;
            let users = load_id_map("/etc/passwd");
            let groups = load_id_map("/etc/group");
            let u_name = users
                .get(&entry.uid)
                .cloned()
                .unwrap_or_else(|| entry.uid.to_string());
            let g_name = groups
                .get(&entry.gid)
                .cloned()
                .unwrap_or_else(|| entry.gid.to_string());
            let display_path = if entry.virtual_path.is_empty() {
                "/"
            } else {
                &entry.virtual_path
            };
            println!("Changed ownership of '{}' to {}:{}", display_path, u_name, g_name);
        }
        Commands::Chmod { mode, virtual_path } => {
            let mut zfs = ZilogFs::open(&cli.config)?;
            let parsed = u32::from_str_radix(mode.trim_start_matches("0o"), 8).map_err(|_| {
                zilog_fs::ZilogError::InvalidPath(format!("Invalid octal mode '{mode}'"))
            })?;
            let entry = zfs.chmod(&virtual_path, parsed)?;
            let display_path = if entry.virtual_path.is_empty() {
                "/"
            } else {
                &entry.virtual_path
            };
            println!("Changed mode of '{}' to {:04o}", display_path, entry.mode);
        }
        Commands::Ls {
            path,
            long,
            disk_desc,
            human,
        } => {
            if !cli.config.exists()
                && let Some(text) = try_remote_master_get(&format!(
                    "/cluster/ls?path={}&long={}&desc={}",
                    path,
                    if long || disk_desc { 1 } else { 0 },
                    if disk_desc { 1 } else { 0 }
                ))?
            {
                print!("{text}");
                return Ok(());
            }
            let zfs = ZilogFs::open_readonly(&cli.config)?;
            print!(
                "{}",
                format_ls_output_opts(&zfs, &path, long || disk_desc, disk_desc, human)
            );
        }
        Commands::Stat { virtual_path } => {
            let zfs = ZilogFs::open_readonly(&cli.config)?;
            print!("{}", format_stat_output(&zfs, &virtual_path)?);
        }
        Commands::Du {
            path,
            human,
            summarize,
            ..
        } => {
            let zfs = ZilogFs::open_readonly(&cli.config)?;
            print!("{}", format_du_output(&zfs, &path, human, summarize));
        }
        Commands::Count { path, human, .. } => {
            let zfs = ZilogFs::open_readonly(&cli.config)?;
            print!("{}", format_count_output(&zfs, &path, human));
        }
        Commands::Mv { src, dst } => {
            let mut zfs = ZilogFs::open(&cli.config)?;
            zfs.rename(&src, &dst)?;
            println!("Moved '{src}' -> '{dst}'");
        }
        Commands::Cp { src, dst } => {
            let mut zfs = ZilogFs::open(&cli.config)?;
            let data = zfs.get(&src)?;
            let entry = zfs.put(&dst, &data)?;
            println!(
                "Copied '{}' -> '{}' ({} bytes, v{})",
                src, entry.virtual_path, entry.size, entry.version
            );
        }
        Commands::Head {
            virtual_path,
            lines,
        } => {
            let zfs = ZilogFs::open_readonly(&cli.config)?;
            let data = zfs.get(&virtual_path)?;
            let text = String::from_utf8_lossy(&data);
            for line in text.lines().take(lines) {
                println!("{line}");
            }
        }
        Commands::Tail {
            virtual_path,
            lines,
        } => {
            let zfs = ZilogFs::open_readonly(&cli.config)?;
            let data = zfs.get(&virtual_path)?;
            let text = String::from_utf8_lossy(&data);
            let all: Vec<&str> = text.lines().collect();
            let start = all.len().saturating_sub(lines);
            for line in &all[start..] {
                println!("{line}");
            }
        }
        Commands::Find { path, name } => {
            let zfs = ZilogFs::open_readonly(&cli.config)?;
            for item in find_entries(&zfs, &path, name.as_deref()) {
                println!("{item}");
            }
        }
        Commands::Status { disk_usage } => {
            if !cli.config.exists()
                && let Some(text) = try_remote_master_get(
                    if disk_usage {
                        "/cluster/status?df=1"
                    } else {
                        "/cluster/status?df=0"
                    },
                )?
            {
                print!("{text}");
                return Ok(());
            }
            let zfs = ZilogFs::open_readonly(&cli.config)?;
            let st = zfs.status();
            println!("zilog-FS Status:");
            println!(
                "  Replication: {} (min: {}, block_size: {}B)",
                st.replication_factor, st.min_replication, st.block_size
            );
            println!(
                "  Files: {} (under-replicated: {}, missing/0-replica: {})",
                st.total_files, st.under_replicated_files, st.missing_files
            );
            let used_pct = if st.total_fs_bytes > 0 {
                ((st.used_fs_bytes as f64 / st.total_fs_bytes as f64) * 100.0).round() as u64
            } else {
                0
            };
            println!(
                "  Capacity: {} / {} used ({}%, avail: {}) | Logical data: {}",
                zilog_fs::fs::format_bytes(st.used_fs_bytes),
                zilog_fs::fs::format_bytes(st.total_fs_bytes),
                used_pct,
                zilog_fs::fs::format_bytes(st.avail_fs_bytes),
                zilog_fs::fs::format_bytes(st.logical_data_bytes)
            );
            println!("  Active disks ({}):", st.active_disks.len());
            for d in &st.active_disks {
                let label = d
                    .description
                    .clone()
                    .unwrap_or_else(|| d.host_key());
                println!("    - {} ({})", d.id, label);
            }
            if !st.decommissioned_disks.is_empty() {
                println!("  Decommissioned disks ({}):", st.decommissioned_disks.len());
                for d in &st.decommissioned_disks {
                    let label = d
                        .description
                        .clone()
                        .unwrap_or_else(|| d.host_key());
                    println!("    - {} ({})", d.id, label);
                }
            }
            if disk_usage {
                println!();
                print!("{}", format_disk_usage_table(&zfs.disk_usage()));
            }
        }
        Commands::Node { action } => match action.as_str() {
            "list" | "ls" => {
                let zfs = ZilogFs::open_readonly(&cli.config)?;
                print!(
                    "{}",
                    zilog_fs::format_node_list_table(&zfs, &zfs.disk_usage())
                );
            }
            other => {
                return Err(zilog_fs::ZilogError::InvalidPath(format!(
                    "Unknown node action '{other}' (expected list)"
                )));
            }
        },
        Commands::Disk { action } => match action.as_str() {
            "list" | "ls" => {
                let zfs = ZilogFs::open_readonly(&cli.config)?;
                print!("{}", zilog_fs::format_disk_list_table(&zfs.disk_usage()));
            }
            other => {
                return Err(zilog_fs::ZilogError::InvalidPath(format!(
                    "Unknown disk action '{other}' (expected list)"
                )));
            }
        },
        Commands::Df => {
            if !cli.config.exists()
                && let Some(text) = try_remote_master_get("/cluster/df")?
            {
                print!("{text}");
                return Ok(());
            }
            let zfs = ZilogFs::open_readonly(&cli.config)?;
            print!("{}", format_disk_usage_table(&zfs.disk_usage()));
        }
        Commands::Decom { disk } => {
            require_active_master(&cli.config)?;
            let mut zfs = ZilogFs::open(&cli.config)?;
            let report = zfs.decom(&disk)?;
            println!(
                "Decommissioned disk '{}' (migrated {} replica(s), active_disks_remaining={})",
                report.disk_id, report.files_migrated, report.active_disks_remaining
            );
        }
        Commands::DecomHost { host } => {
            require_active_master(&cli.config)?;
            let mut zfs = ZilogFs::open(&cli.config)?;
            let report = zfs.decom_host(&host)?;
            println!(
                "Decommissioned host '{}' (migrated {} replica(s), active_disks_remaining={})",
                report.disk_id, report.files_migrated, report.active_disks_remaining
            );
        }
        Commands::RmHost { host, force } => {
            require_active_master(&cli.config)?;
            let mut zfs = ZilogFs::open(&cli.config)?;
            let removed = zfs.remove_host(&host, force)?;
            println!(
                "Removed host '{}' ({} disk(s) removed from cluster config)",
                host, removed
            );
        }
        Commands::Recom { disk_id, path } => {
            require_active_master(&cli.config)?;
            let mut zfs = ZilogFs::open(&cli.config)?;
            let report = zfs.recom(&disk_id, path)?;
            println!(
                "Recommissioned disk '{}' and auto-synced (files_checked={}, replicas_created={}, bytes_synced={}, under_replicated_remaining={})",
                disk_id,
                report.files_checked,
                report.replicas_created,
                report.bytes_synced,
                report.under_replicated_remaining
            );
        }
        Commands::RecomHost { host } => {
            require_active_master(&cli.config)?;
            let mut zfs = ZilogFs::open(&cli.config)?;
            let report = zfs.recom_host(&host)?;
            println!(
                "Recommissioned host '{}' and auto-synced (files_checked={}, replicas_created={}, bytes_synced={}, under_replicated_remaining={})",
                host,
                report.files_checked,
                report.replicas_created,
                report.bytes_synced,
                report.under_replicated_remaining
            );
        }
        Commands::Sync {
            status,
            lines,
            prune_lost,
            fast,
        } => {
            if status {
                print_sync_log(&cli.config, lines)?;
            } else if prune_lost {
                require_active_master(&cli.config)?;
                let mut zfs = ZilogFs::open(&cli.config)?;
                let (count, bytes) = zfs.prune_lost_files()?;
                println!(
                    "Pruned {} unrecoverable 0-replica file(s) ({} B / {})",
                    count,
                    bytes,
                    zilog_fs::fs::format_bytes(bytes)
                );
            } else {
                require_active_master(&cli.config)?;
                let report = ZilogFs::sync_cooperative(&cli.config, fast)?;
                println!(
                    "Sync complete (files_checked={}, replicas_created={}, bytes_synced={}, under_replicated_remaining={})",
                    report.files_checked,
                    report.replicas_created,
                    report.bytes_synced,
                    report.under_replicated_remaining
                );
                if !report.unrecoverable_files.is_empty() {
                    eprintln!(
                        "Warning: {} file(s) lost all replicas and cannot be recovered: {:?}",
                        report.unrecoverable_files.len(),
                        report.unrecoverable_files
                    );
                }
                println!("Log saved to {}", sync_log_path(&cli.config).display());
            }
        }
        Commands::SyncStatus { lines } => {
            print_sync_log(&cli.config, lines)?;
        }
        Commands::Rebalance => {
            require_active_master(&cli.config)?;
            let report = ZilogFs::rebalance_cooperative(&cli.config)?;
            println!(
                "Rebalance complete (replicas_moved={}, bytes_moved={}, blocks_compacted={})",
                report.replicas_moved, report.bytes_moved, report.blocks_compacted
            );
        }
        Commands::PutDirect { master, local_path, virtual_path } => {
            let cfg = zilog_fs::ZilogConfig::load(&cli.config)?;
            let r = zilog_fs::fs::direct::put_direct(&master, &cfg.cluster_token, &local_path, &virtual_path)?;
            println!("Stored (direct): {r}");
        }
        Commands::BumpEpoch => {
            let e = zilog_fs::fs::bump_epoch(&cli.config)?;
            println!("fencing epoch = {e}");
        }
        Commands::Token => {
            let mut cfg = zilog_fs::ZilogConfig::load(&cli.config)?;
            if cfg.cluster_token.is_empty() {
                cfg.cluster_token = zilog_fs::ZilogConfig::generate_token();
                cfg.save(&cli.config)?;
            }
            println!("{}", cfg.cluster_token);
        }
        Commands::S3Key { rotate, disable } => {
            let mut cfg = zilog_fs::ZilogConfig::load(&cli.config)?;
            if disable {
                cfg.s3_access_key = None;
                cfg.s3_secret_key = None;
                cfg.save(&cli.config)?;
                println!("S3 authentication disabled (removed s3_access_key and s3_secret_key from {}).", cli.config.display());
            } else {
                let needs_gen = rotate
                    || cfg.s3_access_key.as_deref().unwrap_or("").is_empty()
                    || cfg.s3_secret_key.as_deref().unwrap_or("").is_empty();
                if needs_gen {
                    let (ak, sk) = zilog_fs::ZilogConfig::generate_s3_credentials();
                    cfg.s3_access_key = Some(ak);
                    cfg.s3_secret_key = Some(sk);
                    cfg.save(&cli.config)?;
                }
                println!("s3_access_key = {}", cfg.s3_access_key.as_deref().unwrap_or(""));
                println!("s3_secret_key = {}", cfg.s3_secret_key.as_deref().unwrap_or(""));
                if needs_gen {
                    println!("Saved S3 credentials to {}.", cli.config.display());
                }
            }
        }
        Commands::MasterJoin { peer, token } => {
            let (cfg_toml, db_bytes) = zilog_fs::fs::pull_snapshot_from_peer(&peer, &token)?;
            let mut cfg: zilog_fs::ZilogConfig = toml::from_str(&cfg_toml)?;
            let norm_peer = peer.trim_end_matches('/').to_string();
            if !cfg.peers.contains(&norm_peer) {
                cfg.peers.push(norm_peer.clone());
            }
            // Always join as passive/standby for VIP HA (priority < 100) to prevent split-brain VIP.
            if cfg.vip.is_some() && cfg.vip_priority >= 100 {
                cfg.vip_priority = cfg.vip_priority.saturating_sub(10).min(90).max(10);
            }
            cfg.save(&cli.config)?;
            let meta_path = zilog_fs::ClusterMetadata::master_meta_path(&cli.config);
            if let Some(parent) = meta_path.parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent)?;
            }
            fs::write(&meta_path, &db_bytes)?;
            println!(
                "Joined as Standby/Passive Master from {} (saved {} and {}, vip_priority={})",
                norm_peer,
                cli.config.display(),
                meta_path.display(),
                cfg.vip_priority
            );
            println!("On the existing master, run: zilog-fs peer add http://<THIS_MASTER_IP>:9001");
        }
        Commands::Peer { action, url } => match action.as_str() {
            "add" => {
                let u = url.ok_or_else(|| {
                    zilog_fs::ZilogError::InvalidPath("Peer URL required for 'add'".into())
                })?;
                let mut zfs = ZilogFs::open(&cli.config)?;
                zfs.add_peer(&u)?;
                println!("Added active-active master peer '{}'", u);
            }
            "rm" => {
                let u = url.ok_or_else(|| {
                    zilog_fs::ZilogError::InvalidPath("Peer URL required for 'rm'".into())
                })?;
                let mut zfs = ZilogFs::open(&cli.config)?;
                zfs.remove_peer(&u)?;
                println!("Removed active-active master peer '{}'", u);
            }
            "ls" => {
                let cfg = zilog_fs::ZilogConfig::load(&cli.config)?;
                if cfg.peers.is_empty() {
                    println!("No master peers configured.");
                } else {
                    for p in &cfg.peers {
                        println!("{p}");
                    }
                }
            }
            other => {
                return Err(zilog_fs::ZilogError::InvalidPath(format!(
                    "Unknown peer action '{other}' (expected add, rm, or ls)"
                )));
            }
        },
        Commands::Link { action } => match action {
            LinkCommands::Add {
                name,
                peer,
                s3_peer,
                token,
                prefix,
            } => {
                let link = zilog_fs::link::add_link(
                    &cli.config,
                    &name,
                    &peer,
                    s3_peer.as_deref(),
                    &token,
                    &prefix,
                )?;
                println!(
                    "Added cluster link '{}' -> {} (s3={}, prefix=/{})",
                    link.name, link.peer, link.s3_peer, link.prefix
                );
                println!("Active Master will start initial snapshot & realtime edit-log sync automatically.");
            }
            LinkCommands::Status => {
                let links = zilog_fs::link::load_links(&cli.config)?;
                println!("{}", zilog_fs::link::format_links_status(&links));
            }
            LinkCommands::Sync {
                name,
                delete,
                dry_run,
                fast,
            } => {
                let report =
                    zilog_fs::link::sync_link_now(&cli.config, &name, delete, dry_run, fast)?;
                println!(
                    "{}",
                    zilog_fs::link::format_sync_report(&name, dry_run, delete, &report)
                );
            }
            LinkCommands::Pause { name } => {
                if zilog_fs::link::set_link_enabled(&cli.config, &name, false)? {
                    println!("Paused cluster link '{name}'");
                } else {
                    println!("Cluster link '{name}' not found");
                }
            }
            LinkCommands::Resume { name } => {
                if zilog_fs::link::set_link_enabled(&cli.config, &name, true)? {
                    println!("Resumed cluster link '{name}'");
                } else {
                    println!("Cluster link '{name}' not found");
                }
            }
            LinkCommands::Rm { name } => {
                if zilog_fs::link::remove_link(&cli.config, &name)? {
                    println!("Removed cluster link '{name}'");
                } else {
                    println!("Cluster link '{name}' not found");
                }
            }
        },
        Commands::Worker {
            worker_config,
            listen,
            advertise,
            master,
            token,
            clean,
            disks,
        } => {
            let worker_cfg_path = worker_config.clone();
            let cfg = if let Some(cfg_path) = worker_config {
                let mut loaded = zilog_fs::worker::WorkerConfig::load(&cfg_path)?;
                if loaded.clean_on_join {
                    // Auto-disable clean_on_join on disk so future service restarts never wipe zilog.blk.
                    let mut persisted = loaded.clone();
                    persisted.clean_on_join = false;
                    let _ = persisted.save(&cfg_path);
                }
                if clean {
                    loaded.clean_on_join = true;
                }
                if token.is_some() {
                    loaded.token = token;
                }
                loaded
            } else {
                if disks.is_empty() {
                    return Err(zilog_fs::ZilogError::NoActiveDisks);
                }
                let mut parsed_disks = Vec::with_capacity(disks.len());
                for spec in disks {
                    let (id, path) = parse_disk_spec(&spec)
                        .map_err(zilog_fs::ZilogError::InvalidPath)?;
                    parsed_disks.push(zilog_fs::worker::WorkerDiskConfig { id, path });
                }
                zilog_fs::worker::WorkerConfig {
                    listen,
                    advertise,
                    master,
                    token,
                    clean_on_join: clean,
                    disks: parsed_disks,
                }
            };
            zilog_fs::worker::serve_worker_config_with_path(cfg, worker_cfg_path)?;
        }
        Commands::WorkerInit {
            worker_config,
            listen,
            advertise,
            master,
            token,
            clean,
            disks,
        } => {
            let cfg = zilog_fs::worker::WorkerConfig {
                listen,
                advertise,
                master,
                token,
                clean_on_join: clean,
                disks: disks
                    .into_iter()
                    .map(|(id, path)| zilog_fs::worker::WorkerDiskConfig { id, path })
                    .collect(),
            };
            cfg.save(&worker_config)?;
            println!(
                "Wrote worker config to {} ({} disk(s))",
                worker_config.display(),
                cfg.disks.len()
            );
        }
        Commands::Master {
            s3_listen,
            control_listen,
            nfs_listen,
            scrub_interval,
        } => {
            if !nfs_listen.is_empty() && nfs_listen != "none" {
                let nfs_cfg = cli.config.clone();
                let nfs_addr = nfs_listen.clone();
                std::thread::spawn(move || {
                    if let Err(e) = zilog_fs::nfs::serve_nfs(&nfs_addr, &nfs_cfg) {
                        eprintln!("NFS server error: {e}");
                    }
                });
            }
            zilog_fs::s3::serve_master(&s3_listen, Some(&control_listen), &cli.config, scrub_interval)?;
        }
        Commands::Nfs { listen } => {
            zilog_fs::nfs::serve_nfs(&listen, &cli.config)?;
        }
        Commands::InstallService {
            role,
            service_config,
        } => {
            install_systemd_service(&role, service_config.as_deref(), &cli.config)?;
        }
        Commands::Update {
            master,
            token,
            worker_config,
        } => {
            self_update_from_master(master, token, &worker_config)?;
        }
        Commands::S3 {
            listen,
            control_listen,
            scrub_interval,
        } => {
            zilog_fs::s3::serve_master(&listen, control_listen.as_deref(), &cli.config, scrub_interval)?;
        }
        Commands::Daemon { interval } => {
            zilog_fs::s3::run_scrub_daemon(&cli.config, interval)?;
        }
    }
    Ok(())
}

fn self_update_from_master(
    master_arg: Option<String>,
    token_arg: Option<String>,
    worker_config: &std::path::Path,
) -> Result<()> {
    use std::io::Read;

    let (cfg_master, cfg_token) = if worker_config.exists() {
        let w = zilog_fs::worker::WorkerConfig::load(worker_config)?;
        (w.master, w.token)
    } else {
        (None, None)
    };

    let master = master_arg.or(cfg_master).ok_or_else(|| {
        zilog_fs::ZilogError::InvalidPath(
            "Master URL not found; pass --master http://<MASTER_IP>:9001".to_string(),
        )
    })?;
    let token = token_arg.or(cfg_token);

    let url = format!("{}/cluster/binary", master.trim_end_matches('/'));
    println!("Downloading zilog-fs from {url}...");
    let mut req = ureq::get(&url).timeout(std::time::Duration::from_secs(60));
    if let Some(ref tok) = token {
        req = req.set("X-Zilog-Token", tok);
    }
    let resp = req
        .call()
        .map_err(|e| zilog_fs::ZilogError::RemoteError(format!("{url}: {e}")))?;

    let mut bytes = Vec::new();
    resp.into_reader().read_to_end(&mut bytes)?;
    if bytes.len() < 4 || &bytes[..4] != b"\x7fELF" {
        return Err(zilog_fs::ZilogError::RemoteError(
            "Downloaded file is not a valid ELF binary".to_string(),
        ));
    }

    let exe_path =
        std::env::current_exe().unwrap_or_else(|_| PathBuf::from("/usr/local/bin/zilog-fs"));
    let tmp_path = exe_path.with_extension("new");
    fs::write(&tmp_path, &bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o755))?;
    }

    println!("Stopping zilog-fs-worker.service...");
    let _ = process::Command::new("systemctl")
        .args(["stop", "zilog-fs-worker.service"])
        .status();

    fs::rename(&tmp_path, &exe_path)?;

    println!("Starting zilog-fs-worker.service...");
    let start_status = process::Command::new("systemctl")
        .args(["start", "zilog-fs-worker.service"])
        .status()?;
    if !start_status.success() {
        return Err(zilog_fs::ZilogError::RemoteError(
            "Failed to start zilog-fs-worker.service".to_string(),
        ));
    }

    println!(
        "Updated {} ({} bytes) and restarted zilog-fs-worker.service",
        exe_path.display(),
        bytes.len()
    );
    Ok(())
}

fn try_remote_master_get(path_and_query: &str) -> Result<Option<String>> {
    let worker_cfg_path = std::path::Path::new("/etc/zilog-fs/worker.toml");
    if !worker_cfg_path.exists() {
        return Ok(None);
    }
    let wcfg = zilog_fs::worker::WorkerConfig::load(worker_cfg_path)?;
    let Some(master) = wcfg.master else {
        return Ok(None);
    };
    let url = format!("{}{}", master.trim_end_matches('/'), path_and_query);
    let mut req = ureq::get(&url).timeout(std::time::Duration::from_secs(10));
    if let Some(tok) = wcfg.token {
        req = req.set("X-Zilog-Token", &tok);
    }
    let resp = req
        .call()
        .map_err(|e| zilog_fs::ZilogError::RemoteError(format!("{url}: {e}")))?;
    let body = resp
        .into_string()
        .map_err(|e| zilog_fs::ZilogError::RemoteError(e.to_string()))?;
    Ok(Some(body))
}

fn print_sync_log(config_path: &PathBuf, limit: usize) -> Result<()> {
    let log_path = sync_log_path(config_path);
    let lines = read_sync_log(config_path, limit)?;
    if lines.is_empty() {
        println!("No sync log entries yet ({})", log_path.display());
    } else {
        println!("Sync log ({}):", log_path.display());
        for line in lines {
            println!("  {line}");
        }
    }
    Ok(())
}

fn install_systemd_service(
    role: &str,
    service_config: Option<&std::path::Path>,
    default_master_cfg: &std::path::Path,
) -> Result<()> {
    let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("/usr/local/bin/zilog-fs"));
    let (unit_name, exec_start, desc) = match role {
        "worker" => {
            let cfg = service_config.unwrap_or_else(|| std::path::Path::new("/etc/zilog-fs/worker.toml"));
            (
                "zilog-fs-worker.service",
                format!("{} worker --worker-config {}", exe.display(), cfg.display()),
                "zilog-FS Storage Worker",
            )
        }
        "master" => {
            let cfg = service_config.unwrap_or(default_master_cfg);
            (
                "zilog-fs-master.service",
                format!("{} --config {} master", exe.display(), cfg.display()),
                "zilog-FS Master (S3 + Control API + Scrub)",
            )
        }
        other => {
            return Err(zilog_fs::ZilogError::InvalidPath(format!(
                "Unknown service role '{other}' (expected 'worker' or 'master')"
            )));
        }
    };

    let unit_path = PathBuf::from("/etc/systemd/system").join(unit_name);
    let content = format!(
        "[Unit]\nDescription={desc}\nAfter=network-online.target\nWants=network-online.target\n\n[Service]\nType=simple\nExecStart={exec_start}\nRestart=always\nRestartSec=3\n\n[Install]\nWantedBy=multi-user.target\n"
    );
    fs::write(&unit_path, content)?;
    println!("Installed {}", unit_path.display());
    println!("Run: systemctl daemon-reload && systemctl enable --now {unit_name}");
    Ok(())
}

fn load_id_map(path: &str) -> HashMap<u32, String> {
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

fn resolve_name_or_id(token: &str, etc_path: &str, kind: &str) -> Result<u32> {
    if let Ok(id) = token.parse::<u32>() {
        return Ok(id);
    }
    let map = load_id_map(etc_path);
    for (id, name) in map {
        if name == token {
            return Ok(id);
        }
    }
    Err(zilog_fs::ZilogError::InvalidPath(format!(
        "Unknown {kind} '{token}'"
    )))
}

fn parse_owner_spec(spec: &str) -> Result<(Option<u32>, Option<u32>)> {
    if let Some((u, g)) = spec.split_once(':') {
        let uid = if u.is_empty() {
            None
        } else {
            Some(resolve_name_or_id(u, "/etc/passwd", "user")?)
        };
        let gid = if g.is_empty() {
            None
        } else {
            Some(resolve_name_or_id(g, "/etc/group", "group")?)
        };
        if uid.is_none() && gid.is_none() {
            return Err(zilog_fs::ZilogError::InvalidPath(format!(
                "Invalid owner spec '{spec}'"
            )));
        }
        Ok((uid, gid))
    } else {
        let uid = resolve_name_or_id(spec, "/etc/passwd", "user")?;
        Ok((Some(uid), None))
    }
}

fn require_active_master(config_path: &std::path::Path) -> Result<()> {
    let Ok(cfg) = zilog_fs::ZilogConfig::load(config_path) else {
        return Ok(());
    };
    let Some(ref vip) = cfg.vip else {
        return Ok(());
    };
    let ip_only = vip.split('/').next().unwrap_or(vip);
    let iface = cfg.vip_interface.as_deref().unwrap_or("eth0");
    let has_vip = process::Command::new("ip")
        .args(["-o", "addr", "show", "dev", iface])
        .output()
        .ok()
        .is_some_and(|o| String::from_utf8_lossy(&o.stdout).contains(ip_only));
    if !has_vip {
        return Err(zilog_fs::ZilogError::PermissionDenied(format!(
            "Standby/passive master cannot run mutating cluster commands (VIP {vip} is not active on {iface}). Run this command on the active Primary Master holding {vip}."
        )));
    }
    Ok(())
}

fn main() {
    let cli = Cli::parse();
    if let Err(err) = run(cli) {
        eprintln!("Error: {err}");
        process::exit(1);
    }
}
