use serde::{Deserialize, Serialize};

/// Synchronization strategy between Left (source) and Right (destination).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SyncMode {
    /// Make Right match Left exactly (copies new/updated, deletes extra on Right).
    Mirror,
    /// Copy new and updated files from Left to Right without deleting on Right.
    Update,
    /// Copy new/updated files from Left to Right; never delete; ignore conflicts.
    Copy,
    /// Propagate changes in both directions using the state DB to detect deletions/conflicts.
    TwoWay,
}

/// How two files with the same relative path are compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompareMode {
    /// Fast comparison using modification time (within tolerance) and file size.
    TimeAndSize,
    /// Compare only by byte size.
    SizeOnly,
    /// Compare by cryptographic content hash (SHA-256 or BLAKE3).
    ContentHash,
}

/// Supported hash algorithms.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HashAlgo {
    Sha256,
    Blake3,
}

/// Type of filesystem entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntryKind {
    File,
    Directory,
    Symlink,
}

/// Normalized metadata for a file or directory on any backend.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileEntry {
    /// Relative path from sync root using forward slashes (`/`), no leading/trailing slash.
    pub rel_path: String,
    pub kind: EntryKind,
    pub size: u64,
    /// Modification time in nanoseconds since UNIX epoch.
    pub mtime_ns: i64,
    /// Optional content hash (lowercase hex).
    pub hash: Option<String>,
    /// Backend-specific identifier (e.g. Google Drive `fileId`).
    pub remote_id: Option<String>,
}

/// Action planned for a single relative path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SyncAction {
    CreateDirRight,
    CreateDirLeft,
    CopyToRight,
    CopyToLeft,
    DeleteRight,
    DeleteLeft,
    Conflict,
    Skip,
}

/// A single planned operation in a `SyncPlan`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlannedOp {
    pub rel_path: String,
    pub action: SyncAction,
    pub left: Option<FileEntry>,
    pub right: Option<FileEntry>,
    pub bytes_to_transfer: u64,
}

/// Summary statistics and operations produced by the planner.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SyncPlan {
    pub ops: Vec<PlannedOp>,
    pub copy_to_right_count: usize,
    pub copy_to_left_count: usize,
    pub delete_right_count: usize,
    pub delete_left_count: usize,
    pub dir_create_count: usize,
    pub conflict_count: usize,
    pub unchanged_count: usize,
    pub total_bytes_to_transfer: u64,
}

impl SyncPlan {
    /// Returns only actionable operations (excluding `Skip`).
    pub fn actionable_ops(&self) -> impl Iterator<Item = &PlannedOp> {
        self.ops.iter().filter(|op| op.action != SyncAction::Skip)
    }
}

/// How deleted or overwritten files are handled (mirrors FreeFileSync `DeletionVariant`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum DeletionPolicy {
    /// Overwrite and delete files permanently (substitutive).
    #[default]
    Permanent,
    /// Move overwritten/deleted files to a versioning folder before replacing/removing.
    Versioning,
}

/// Naming scheme for archived file versions (mirrors FreeFileSync `VersioningStyle`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum VersioningStyle {
    /// Keep only the latest overwritten/deleted copy without timestamp.
    Replace,
    /// Group versions into timestamped subfolders: `<root>/<YYYY-MM-DD HHMMSS>/<rel_path>`.
    #[default]
    TimestampFolder,
    /// Append timestamp to filename: `<root>/<dir>/<stem> <YYYY-MM-DD HHMMSS>.<ext>`.
    TimestampFile,
}

/// Configuration for a synchronization run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncConfig {
    pub pair_id: String,
    pub mode: SyncMode,
    pub compare: CompareMode,
    /// Modification time tolerance in seconds (e.g. 2s for FAT32/cloud rounding).
    pub mtime_tolerance_secs: i64,
    /// If true, compute plan without mutating either side.
    pub dry_run: bool,
    /// Delete temp files leftover from interrupted transfers (`.fairsync_tmp`).
    pub cleanup_temp_files: bool,
    /// How overwritten/deleted files are handled (`Permanent` vs `Versioning`).
    pub deletion_policy: DeletionPolicy,
    /// Versioning naming convention when `deletion_policy == DeletionPolicy::Versioning`.
    pub versioning_style: VersioningStyle,
    /// Destination directory for archived versions (required for `DeletionPolicy::Versioning`).
    pub versioning_folder: Option<String>,
}

impl Default for SyncConfig {
    fn default() -> Self {
        Self {
            pair_id: "default".to_string(),
            mode: SyncMode::Mirror,
            compare: CompareMode::TimeAndSize,
            mtime_tolerance_secs: 2,
            dry_run: false,
            cleanup_temp_files: true,
            deletion_policy: DeletionPolicy::Permanent,
            versioning_style: VersioningStyle::TimestampFolder,
            versioning_folder: None,
        }
    }
}
