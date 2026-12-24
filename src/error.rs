use thiserror::Error;

pub type Result<T> = std::result::Result<T, ZilogError>;

#[derive(Debug, Error)]
pub enum ZilogError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Failed to parse config TOML: {0}")]
    ConfigParse(#[from] toml::de::Error),

    #[error("Failed to serialize config TOML: {0}")]
    ConfigSerialize(#[from] toml::ser::Error),

    #[error("Metadata JSON error: {0}")]
    MetadataJson(#[from] serde_json::Error),

    #[error("Metadata SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("Metadata DB error: {0}")]
    MetadataDb(String),

    #[error("Invalid replication configuration: requested {requested}, minimum allowed is {min}")]
    InvalidReplication { requested: usize, min: usize },

    #[error("Disk '{0}' already exists in configuration")]
    DiskAlreadyExists(String),

    #[error("Disk path '{}' is already in use by disk '{disk_id}'", path.display())]
    DiskPathAlreadyInUse {
        path: std::path::PathBuf,
        disk_id: String,
    },

    #[error("Disk '{0}' not found in configuration")]
    DiskNotFound(String),

    #[error("Disk '{0}' is already decommissioned")]
    DiskAlreadyDecommissioned(String),

    #[error(
        "Cannot decommission disk '{disk_id}': active disks would drop to {active_after}, below min_replication ({min_replication})"
    )]
    CannotDecommissionBelowMin {
        disk_id: String,
        active_after: usize,
        min_replication: usize,
    },

    #[error("No healthy replica found for '{0}'")]
    NoHealthyReplica(String),

    #[error("File '{0}' not found in zilog-FS")]
    FileNotFound(String),

    #[error(
        "Checksum mismatch for '{path}' on disk '{disk_id}': expected {expected}, got {actual}"
    )]
    ChecksumMismatch {
        path: String,
        disk_id: String,
        expected: String,
        actual: String,
    },

    #[error("No active disks available")]
    NoActiveDisks,

    #[error("Invalid virtual path: '{0}'")]
    InvalidPath(String),

    #[error("Path is required when recommissioning a new disk '{0}'")]
    MissingDiskPath(String),

    #[error("Permission denied: '{0}'")]
    PermissionDenied(String),

    #[error("Remote worker error: {0}")]
    RemoteError(String),

    #[error("Insufficient disk space: {0}")]
    InsufficientSpace(String),

    #[error("Operation cancelled: {0}")]
    Cancelled(String),
}
