pub mod auth;
pub mod gdrive;
pub mod local;

use crate::error::Result;
use crate::filter::FilterRules;
use crate::model::{FileEntry, HashAlgo};
use async_trait::async_trait;
use std::path::Path;
use tokio_util::sync::CancellationToken;

pub type ProgressFn<'a> = &'a (dyn Fn(u64) + Send + Sync);

/// Unified abstraction for local filesystems and cloud storage providers (e.g. Google Drive).
#[async_trait]
pub trait StorageBackend: Send + Sync {
    /// Human-readable backend name (e.g. `"local:/home/user/Docs"` or `"gdrive:root"`).
    fn name(&self) -> &str;

    /// Returns `Some(root_path)` if this backend operates directly on a mounted local directory.
    fn local_root(&self) -> Option<&Path> {
        None
    }

    /// Scans all entries under this backend's root matching `filter`.
    async fn scan(
        &self,
        filter: &FilterRules,
        cancel: &CancellationToken,
        on_scanned: Option<ProgressFn<'_>>,
    ) -> Result<Vec<FileEntry>>;

    /// Ensures a directory exists at `rel_path` (creating parent directories if needed).
    async fn create_dir(&self, rel_path: &str) -> Result<()>;

    /// Deletes a file at `rel_path`.
    async fn delete_file(&self, rel_path: &str) -> Result<()>;

    /// Deletes a directory at `rel_path` (must be empty or recursive depending on backend).
    async fn delete_dir(&self, rel_path: &str) -> Result<()>;

    /// Computes a content hash (`Sha256` or `Blake3`) for `rel_path`.
    async fn compute_hash(&self, rel_path: &str, algo: HashAlgo) -> Result<String>;

    /// Downloads/reads `rel_path` from this backend into a local file at `dest_abs`
    /// transactionally, reporting bytes transferred via `on_bytes`.
    async fn copy_to_local(
        &self,
        rel_path: &str,
        dest_abs: &Path,
        mtime_ns: i64,
        cancel: &CancellationToken,
        on_bytes: ProgressFn<'_>,
    ) -> Result<()>;

    /// Uploads/writes a local file at `src_abs` to `rel_path` on this backend,
    /// reporting bytes transferred via `on_bytes`.
    async fn copy_from_local(
        &self,
        src_abs: &Path,
        rel_path: &str,
        mtime_ns: i64,
        cancel: &CancellationToken,
        on_bytes: ProgressFn<'_>,
    ) -> Result<()>;
}
