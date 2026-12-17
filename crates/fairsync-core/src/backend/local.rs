use crate::backend::{ProgressFn, StorageBackend};
use crate::db::StateDb;
use crate::error::{FairSyncError, Result};
use crate::filter::FilterRules;
use crate::model::{EntryKind, FileEntry, HashAlgo};
use async_trait::async_trait;
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, UNIX_EPOCH};
use tokio_util::sync::CancellationToken;

const CHUNK_SIZE: usize = 1024 * 1024; // 1 MiB
#[cfg(target_os = "linux")]
const COPY_RANGE_CHUNK: usize = 4 * 1024 * 1024; // 4 MiB zero-copy kernel chunk
pub const TEMP_SUFFIX: &str = ".fairsync_tmp";

/// Local filesystem backend supporting parallel `jwalk` traversal,
/// transactional `.fairsync_tmp` copies, and SQLite hash caching.
pub struct LocalBackend {
    root: PathBuf,
    display_name: String,
    state_db: Option<StateDb>,
}

impl LocalBackend {
    pub fn new(root: impl Into<PathBuf>, state_db: Option<StateDb>) -> Result<Self> {
        let root = root.into();
        let display_name = format!("local:{}", root.display());
        Ok(Self {
            root,
            display_name,
            state_db,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn resolve_rel(&self, rel_path: &str) -> PathBuf {
        let mut p = self.root.clone();
        for part in rel_path.split('/').filter(|s| !s.is_empty()) {
            p.push(part);
        }
        p
    }
}

#[async_trait]
impl StorageBackend for LocalBackend {
    fn name(&self) -> &str {
        &self.display_name
    }

    fn local_root(&self) -> Option<&Path> {
        Some(&self.root)
    }

    async fn scan(
        &self,
        filter: &FilterRules,
        cancel: &CancellationToken,
        on_scanned: Option<ProgressFn<'_>>,
    ) -> Result<Vec<FileEntry>> {
        let root = self.root.clone();
        let filter = filter.clone();
        let cancel = cancel.clone();
        let state_db = self.state_db.clone();
        let root_id = self.display_name.clone();

        if !root.exists() {
            return Ok(Vec::new());
        }

        // Run parallel jwalk traversal on blocking pool so we don't stall async runtime.
        let mut entries = tokio::task::spawn_blocking(move || -> Result<Vec<FileEntry>> {
            let mut out = Vec::new();
            let walker = jwalk::WalkDir::new(&root)
                .skip_hidden(filter.ignore_hidden)
                .parallelism(jwalk::Parallelism::RayonNewPool(0));

            for item in walker {
                if cancel.is_cancelled() {
                    return Err(FairSyncError::Cancelled);
                }
                let entry = match item {
                    Ok(e) => e,
                    Err(err) => {
                        tracing::warn!("Scan warning under {}: {}", root.display(), err);
                        continue;
                    }
                };
                if entry.depth == 0 {
                    continue;
                }
                let entry_path = entry.path();
                let rel = match entry_path.strip_prefix(&root) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let rel_path = normalize_rel_path(rel);
                if rel_path.is_empty() {
                    continue;
                }
                let is_dir = entry.file_type().is_dir();
                if !filter.is_included(&rel_path, is_dir) {
                    continue;
                }

                let meta = match entry.metadata() {
                    Ok(m) => m,
                    Err(_) => continue,
                };
                let kind = if meta.is_dir() {
                    EntryKind::Directory
                } else if meta.file_type().is_symlink() {
                    EntryKind::Symlink
                } else {
                    EntryKind::File
                };
                let size = if kind == EntryKind::File {
                    meta.len()
                } else {
                    0
                };
                let mtime_ns = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_nanos() as i64)
                    .unwrap_or(0);

                let hash = if kind == EntryKind::File {
                    state_db
                        .as_ref()
                        .and_then(|db| db.get_cached_sha256(&root_id, &rel_path, size, mtime_ns).ok())
                        .flatten()
                } else {
                    None
                };

                out.push(FileEntry {
                    rel_path,
                    kind,
                    size,
                    mtime_ns,
                    hash,
                    remote_id: None,
                });
            }
            Ok(out)
        })
        .await
        .map_err(|e| FairSyncError::InvalidConfig(format!("Scan task join error: {e}")))??;

        if let Some(cb) = on_scanned {
            cb(entries.len() as u64);
        }
        entries.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
        Ok(entries)
    }

    async fn create_dir(&self, rel_path: &str) -> Result<()> {
        let abs = self.resolve_rel(rel_path);
        tokio::task::spawn_blocking(move || {
            fs::create_dir_all(&abs).map_err(|e| FairSyncError::io(abs.display().to_string(), e))
        })
        .await
        .map_err(|e| FairSyncError::InvalidConfig(e.to_string()))?
    }

    async fn delete_file(&self, rel_path: &str) -> Result<()> {
        let abs = self.resolve_rel(rel_path);
        tokio::task::spawn_blocking(move || {
            if abs.exists() {
                fs::remove_file(&abs).map_err(|e| FairSyncError::io(abs.display().to_string(), e))
            } else {
                Ok(())
            }
        })
        .await
        .map_err(|e| FairSyncError::InvalidConfig(e.to_string()))?
    }

    async fn delete_dir(&self, rel_path: &str) -> Result<()> {
        let abs = self.resolve_rel(rel_path);
        tokio::task::spawn_blocking(move || {
            if abs.exists() {
                fs::remove_dir_all(&abs)
                    .map_err(|e| FairSyncError::io(abs.display().to_string(), e))
            } else {
                Ok(())
            }
        })
        .await
        .map_err(|e| FairSyncError::InvalidConfig(e.to_string()))?
    }

    async fn compute_hash(&self, rel_path: &str, algo: HashAlgo) -> Result<String> {
        let abs = self.resolve_rel(rel_path);
        let state_db = self.state_db.clone();
        let root_id = self.display_name.clone();
        let rel_owned = rel_path.to_string();

        tokio::task::spawn_blocking(move || {
            let meta = fs::metadata(&abs)
                .map_err(|e| FairSyncError::io(abs.display().to_string(), e))?;
            let size = meta.len();
            let mtime_ns = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_nanos() as i64)
                .unwrap_or(0);

            if algo == HashAlgo::Sha256
                && let Some(db) = &state_db
                    && let Ok(Some(cached)) = db.get_cached_sha256(&root_id, &rel_owned, size, mtime_ns) {
                        return Ok(cached);
                    }

            let digest = hash_file_blocking(&abs, algo)?;
            if algo == HashAlgo::Sha256
                && let Some(db) = &state_db {
                    let _ = db.put_cached_sha256(&root_id, &rel_owned, size, mtime_ns, &digest);
                }
            Ok(digest)
        })
        .await
        .map_err(|e| FairSyncError::InvalidConfig(e.to_string()))?
    }

    async fn copy_to_local(
        &self,
        rel_path: &str,
        dest_abs: &Path,
        mtime_ns: i64,
        cancel: &CancellationToken,
        on_bytes: ProgressFn<'_>,
    ) -> Result<()> {
        let src_abs = self.resolve_rel(rel_path);
        copy_local_transactional(&src_abs, dest_abs, mtime_ns, cancel, on_bytes)
    }

    async fn copy_from_local(
        &self,
        src_abs: &Path,
        rel_path: &str,
        mtime_ns: i64,
        cancel: &CancellationToken,
        on_bytes: ProgressFn<'_>,
    ) -> Result<()> {
        let dest_abs = self.resolve_rel(rel_path);
        copy_local_transactional(src_abs, &dest_abs, mtime_ns, cancel, on_bytes)
    }
}

/// Copies `src_abs` to `dest_abs` via a `.fairsync_tmp` staging file in 1 MiB chunks,
/// reporting incremental progress, checking cancellation, preserving `mtime`, and atomically renaming.
pub fn copy_local_transactional(
    src_abs: &Path,
    dest_abs: &Path,
    mtime_ns: i64,
    cancel: &CancellationToken,
    on_bytes: ProgressFn<'_>,
) -> Result<()> {
    if let Some(parent) = dest_abs.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| FairSyncError::io(parent.display().to_string(), e))?;
    }

    let tmp_path = make_temp_path(dest_abs);
    let mut reader =
        File::open(src_abs).map_err(|e| FairSyncError::io(src_abs.display().to_string(), e))?;
    let src_len = reader
        .metadata()
        .map_err(|e| FairSyncError::io(src_abs.display().to_string(), e))?
        .len();
    let mut writer =
        File::create(&tmp_path).map_err(|e| FairSyncError::io(tmp_path.display().to_string(), e))?;

    // Preallocate extents when file is non-empty to reduce fragmentation on mechanical disks.
    if src_len > 0 {
        let _ = writer.set_len(src_len);
    }

    let copy_res = copy_file_contents(
        &mut reader,
        &mut writer,
        src_abs,
        &tmp_path,
        src_len,
        cancel,
        on_bytes,
    );

    if let Err(err) = copy_res {
        drop(writer);
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }
    drop(writer);

    if mtime_ns > 0 {
        let sys_time = UNIX_EPOCH + Duration::from_nanos(mtime_ns as u64);
        if let Ok(f) = fs::OpenOptions::new().write(true).open(&tmp_path) {
            let _ = f.set_modified(sys_time);
        }
    }

    fs::rename(&tmp_path, dest_abs)
        .map_err(|e| FairSyncError::io(dest_abs.display().to_string(), e))?;
    Ok(())
}

fn copy_file_contents(
    reader: &mut File,
    writer: &mut File,
    src_abs: &Path,
    tmp_path: &Path,
    src_len: u64,
    cancel: &CancellationToken,
    on_bytes: ProgressFn<'_>,
) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        let in_fd = reader.as_raw_fd();
        let out_fd = writer.as_raw_fd();
        let mut remaining = src_len;
        let mut zero_copy_supported = true;

        while remaining > 0 {
            if cancel.is_cancelled() {
                return Err(FairSyncError::Cancelled);
            }
            let to_copy = (remaining as usize).min(COPY_RANGE_CHUNK);
            // SAFETY: in_fd and out_fd are valid open file descriptors for the duration of this call;
            // null offsets tell the kernel to advance the file descriptors' current offsets.
            let n = unsafe {
                libc::copy_file_range(
                    in_fd,
                    std::ptr::null_mut(),
                    out_fd,
                    std::ptr::null_mut(),
                    to_copy,
                    0,
                )
            };
            if n < 0 {
                let err = std::io::Error::last_os_error();
                let errno = err.raw_os_error().unwrap_or(0);
                if remaining == src_len
                    && matches!(
                        errno,
                        libc::EXDEV | libc::ENOSYS | libc::EINVAL | libc::EOPNOTSUPP
                    )
                {
                    zero_copy_supported = false;
                    break;
                }
                if errno == libc::EINTR {
                    continue;
                }
                return Err(FairSyncError::io(tmp_path.display().to_string(), err));
            }
            if n == 0 {
                break;
            }
            let copied = n as u64;
            remaining = remaining.saturating_sub(copied);
            on_bytes(copied);
        }

        if zero_copy_supported {
            writer
                .flush()
                .map_err(|e| FairSyncError::io(tmp_path.display().to_string(), e))?;
            return Ok(());
        }
    }

    let _ = src_len;
    let mut buf = vec![0u8; CHUNK_SIZE];
    loop {
        if cancel.is_cancelled() {
            return Err(FairSyncError::Cancelled);
        }
        let n = reader
            .read(&mut buf)
            .map_err(|e| FairSyncError::io(src_abs.display().to_string(), e))?;
        if n == 0 {
            break;
        }
        writer
            .write_all(&buf[..n])
            .map_err(|e| FairSyncError::io(tmp_path.display().to_string(), e))?;
        on_bytes(n as u64);
    }
    writer
        .flush()
        .map_err(|e| FairSyncError::io(tmp_path.display().to_string(), e))?;
    Ok(())
}

pub fn make_temp_path(dest: &Path) -> PathBuf {
    let file_name = dest
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "file".to_string());
    let tmp_name = format!(".{file_name}{TEMP_SUFFIX}");
    dest.with_file_name(tmp_name)
}

fn hash_file_blocking(path: &Path, algo: HashAlgo) -> Result<String> {
    let mut file =
        File::open(path).map_err(|e| FairSyncError::io(path.display().to_string(), e))?;
    let mut buf = vec![0u8; CHUNK_SIZE];
    match algo {
        HashAlgo::Sha256 => {
            let mut hasher = Sha256::new();
            loop {
                let n = file
                    .read(&mut buf)
                    .map_err(|e| FairSyncError::io(path.display().to_string(), e))?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
            }
            Ok(hex::encode(hasher.finalize()))
        }
        HashAlgo::Blake3 => {
            let mut hasher = blake3::Hasher::new();
            loop {
                let n = file
                    .read(&mut buf)
                    .map_err(|e| FairSyncError::io(path.display().to_string(), e))?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
            }
            Ok(hasher.finalize().to_hex().to_string())
        }
    }
}

fn normalize_rel_path(rel: &Path) -> String {
    rel.components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => Some(s.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tempfile::TempDir;

    #[tokio::test]
    async fn local_scan_and_transactional_copy() {
        let src = TempDir::new().unwrap();
        let dst = TempDir::new().unwrap();

        fs::create_dir_all(src.path().join("sub")).unwrap();
        fs::write(src.path().join("sub/hello.txt"), b"hello fairsync").unwrap();

        let db = StateDb::open_in_memory().unwrap();
        let left = LocalBackend::new(src.path(), Some(db.clone())).unwrap();
        let right = LocalBackend::new(dst.path(), Some(db)).unwrap();

        let cancel = CancellationToken::new();
        let entries = left
            .scan(&FilterRules::default(), &cancel, None)
            .await
            .unwrap();
        assert_eq!(entries.len(), 2);

        let copied = AtomicU64::new(0);
        right
            .copy_from_local(
                &src.path().join("sub/hello.txt"),
                "sub/hello.txt",
                entries[1].mtime_ns,
                &cancel,
                &|n| {
                    copied.fetch_add(n, Ordering::Relaxed);
                },
            )
            .await
            .unwrap();

        assert_eq!(copied.load(Ordering::Relaxed), 14);
        assert_eq!(
            fs::read(dst.path().join("sub/hello.txt")).unwrap(),
            b"hello fairsync"
        );
        let h1 = left.compute_hash("sub/hello.txt", HashAlgo::Sha256).await.unwrap();
        let h2 = right
            .compute_hash("sub/hello.txt", HashAlgo::Sha256)
            .await
            .unwrap();
        assert_eq!(h1, h2);
    }
}
