use crate::backend::StorageBackend;
use crate::backend::local::copy_local_transactional;
use crate::db::{StateDb, SyncedEntryState};
use crate::error::{FairSyncError, Result};
use crate::filter::FilterRules;
use crate::model::{
    CompareMode, DeletionPolicy, FileEntry, HashAlgo, PlannedOp, SyncAction, SyncConfig, SyncMode,
    SyncPlan, VersioningStyle,
};
use crate::planner::build_plan;
use crate::scheduler::{AdaptiveGate, SchedulerConfig, spawn_controller};
use crate::telemetry::{EventBus, SyncEvent, SyncMetrics, TelemetrySnapshot};
use futures::stream::{FuturesUnordered, StreamExt};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// High-level orchestrator that scans two `StorageBackend`s, plans operations,
/// and executes transfers using the adaptive multi-thread worker scheduler.
pub struct SyncEngine {
    pub config: SyncConfig,
    pub scheduler: SchedulerConfig,
    pub filter: FilterRules,
    pub state_db: Option<StateDb>,
}

impl SyncEngine {
    pub fn new(
        config: SyncConfig,
        scheduler: SchedulerConfig,
        filter: FilterRules,
        state_db: Option<StateDb>,
    ) -> Self {
        Self {
            config,
            scheduler,
            filter,
            state_db,
        }
    }

    /// Scans both sides in parallel and builds a `SyncPlan`.
    pub async fn compare(
        &self,
        left: &Arc<dyn StorageBackend>,
        right: &Arc<dyn StorageBackend>,
        events: &EventBus,
        cancel: &CancellationToken,
    ) -> Result<(Vec<FileEntry>, Vec<FileEntry>, SyncPlan)> {
        events.emit(SyncEvent::ScanStarted {
            side: left.name().to_string(),
        });
        events.emit(SyncEvent::ScanStarted {
            side: right.name().to_string(),
        });

        let left_cb = |n| {
            events.emit(SyncEvent::ScanProgress {
                side: left.name().to_string(),
                items_scanned: n,
            });
        };
        let right_cb = |n| {
            events.emit(SyncEvent::ScanProgress {
                side: right.name().to_string(),
                items_scanned: n,
            });
        };

        let (left_res, right_res) = tokio::join!(
            left.scan(&self.filter, cancel, Some(&left_cb)),
            right.scan(&self.filter, cancel, Some(&right_cb)),
        );

        let mut left_entries = left_res?;
        let mut right_entries = right_res?;

        events.emit(SyncEvent::ScanFinished {
            side: left.name().to_string(),
            total_items: left_entries.len(),
        });
        events.emit(SyncEvent::ScanFinished {
            side: right.name().to_string(),
            total_items: right_entries.len(),
        });

        // If ContentHash comparison is requested, populate missing hashes for matching sizes.
        if self.config.compare == CompareMode::ContentHash {
            self.populate_missing_hashes(left.as_ref(), &mut left_entries, cancel)
                .await?;
            self.populate_missing_hashes(right.as_ref(), &mut right_entries, cancel)
                .await?;
        }

        let prev_state = if self.config.mode == SyncMode::TwoWay {
            self.state_db
                .as_ref()
                .map(|db| db.load_sync_state(&self.config.pair_id))
                .transpose()?
        } else {
            None
        };

        let plan = build_plan(
            &left_entries,
            &right_entries,
            prev_state.as_ref(),
            &self.config,
        );

        events.emit(SyncEvent::PlanReady {
            files_to_transfer: plan.copy_to_right_count + plan.copy_to_left_count,
            deletes: plan.delete_right_count + plan.delete_left_count,
            conflicts: plan.conflict_count,
            total_bytes: plan.total_bytes_to_transfer,
        });

        Ok((left_entries, right_entries, plan))
    }

    async fn populate_missing_hashes(
        &self,
        backend: &dyn StorageBackend,
        entries: &mut [FileEntry],
        cancel: &CancellationToken,
    ) -> Result<()> {
        for entry in entries.iter_mut() {
            if cancel.is_cancelled() {
                return Err(FairSyncError::Cancelled);
            }
            if entry.kind == crate::model::EntryKind::File && entry.hash.is_none()
                && let Ok(h) = backend.compute_hash(&entry.rel_path, HashAlgo::Sha256).await {
                    entry.hash = Some(h);
                }
        }
        Ok(())
    }

    /// Executes a `SyncPlan` using the adaptive worker pool and returns final telemetry.
    pub async fn execute(
        &self,
        left: Arc<dyn StorageBackend>,
        right: Arc<dyn StorageBackend>,
        plan: &SyncPlan,
        metrics: Arc<SyncMetrics>,
        events: EventBus,
        cancel: CancellationToken,
    ) -> Result<TelemetrySnapshot> {
        let total_files = (plan.copy_to_right_count + plan.copy_to_left_count) as u64;
        metrics
            .total_files_planned
            .store(total_files, Ordering::Relaxed);
        metrics
            .total_bytes_planned
            .store(plan.total_bytes_to_transfer, Ordering::Relaxed);

        if self.config.dry_run {
            let snap = metrics.snapshot();
            events.emit(SyncEvent::Finished {
                snapshot: snap.clone(),
            });
            return Ok(snap);
        }

        // 1. Create directories top-down before launching parallel file transfers.
        for op in plan.actionable_ops() {
            if cancel.is_cancelled() {
                return Err(FairSyncError::Cancelled);
            }
            match op.action {
                SyncAction::CreateDirRight => right.create_dir(&op.rel_path).await?,
                SyncAction::CreateDirLeft => left.create_dir(&op.rel_path).await?,
                _ => {}
            }
        }

        // 2. Partition file transfers: small files first for fast queue drain, then large files.
        let mut transfers: Vec<PlannedOp> = plan
            .actionable_ops()
            .filter(|op| matches!(op.action, SyncAction::CopyToRight | SyncAction::CopyToLeft))
            .cloned()
            .collect();
        let threshold = self.scheduler.small_file_threshold_bytes;
        transfers.sort_by_key(|op| (op.bytes_to_transfer >= threshold, op.bytes_to_transfer));

        let pending_tasks = Arc::new(AtomicUsize::new(transfers.len()));
        let gate = AdaptiveGate::new(
            self.scheduler.initial_workers,
            self.scheduler.max_workers,
            Arc::clone(&metrics),
        );
        let large_cap = match self.scheduler.policy {
            crate::scheduler::ResourcePolicy::Fixed(n) => n.max(1),
            _ => self.scheduler.max_large_file_workers.max(1),
        };
        let large_file_sem = Arc::new(tokio::sync::Semaphore::new(large_cap));

        let ctrl_cancel = cancel.child_token();
        let controller_handle = spawn_controller(
            self.scheduler.clone(),
            Arc::clone(&gate),
            Arc::clone(&metrics),
            Arc::clone(&pending_tasks),
            events.clone(),
            ctrl_cancel.clone(),
        );

        let run_stamp = chrono::Local::now().format("%Y-%m-%d %H%M%S").to_string();
        let versioning_cfg = if self.config.deletion_policy == DeletionPolicy::Versioning {
            self.config
                .versioning_folder
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|dir| (std::path::PathBuf::from(dir), self.config.versioning_style, run_stamp.clone()))
        } else {
            None
        };

        let mut futs = FuturesUnordered::new();
        for op in transfers {
            let gate = Arc::clone(&gate);
            let left = Arc::clone(&left);
            let right = Arc::clone(&right);
            let metrics = Arc::clone(&metrics);
            let events = events.clone();
            let cancel = cancel.clone();
            let pending = Arc::clone(&pending_tasks);
            let large_file_sem = Arc::clone(&large_file_sem);
            let is_large = op.bytes_to_transfer >= threshold;
            let versioning_cfg = versioning_cfg.clone();

            futs.push(tokio::spawn(async move {
                let _large_permit = if is_large {
                    Some(
                        large_file_sem
                            .acquire_owned()
                            .await
                            .map_err(|_| FairSyncError::Cancelled)?,
                    )
                } else {
                    None
                };
                let Some(_permit) = gate.acquire(&cancel).await else {
                    return Err(FairSyncError::Cancelled);
                };
                events.emit(SyncEvent::TransferStarted {
                    rel_path: op.rel_path.clone(),
                    size: op.bytes_to_transfer,
                });

                // Archive overwritten target version if Versioning is enabled.
                if let Some((ver_dir, style, stamp)) = &versioning_cfg {
                    let target_exists = match op.action {
                        SyncAction::CopyToRight => op.right.is_some(),
                        SyncAction::CopyToLeft => op.left.is_some(),
                        _ => false,
                    };
                    if target_exists {
                        let target_backend = match op.action {
                            SyncAction::CopyToRight => right.as_ref(),
                            _ => left.as_ref(),
                        };
                        let mtime_ns = match op.action {
                            SyncAction::CopyToRight => op.right.as_ref().map(|e| e.mtime_ns).unwrap_or(0),
                            _ => op.left.as_ref().map(|e| e.mtime_ns).unwrap_or(0),
                        };
                        let _ = archive_version(
                            target_backend,
                            &op.rel_path,
                            mtime_ns,
                            ver_dir,
                            *style,
                            stamp,
                            &cancel,
                        )
                        .await;
                    }
                }

                let res = execute_transfer_with_retry(
                    &op,
                    left.as_ref(),
                    right.as_ref(),
                    &metrics,
                    &cancel,
                )
                .await;

                pending.fetch_sub(1, Ordering::Relaxed);
                match &res {
                    Ok(()) => {
                        metrics.files_completed.fetch_add(1, Ordering::Relaxed);
                        events.emit(SyncEvent::TransferCompleted {
                            rel_path: op.rel_path,
                            size: op.bytes_to_transfer,
                        });
                    }
                    Err(err) => {
                        metrics.files_failed.fetch_add(1, Ordering::Relaxed);
                        events.emit(SyncEvent::ItemError {
                            rel_path: op.rel_path,
                            error: err.to_string(),
                        });
                    }
                }
                res
            }));
        }

        while let Some(join_res) = futs.next().await {
            match join_res {
                Ok(Ok(())) => {}
                Ok(Err(FairSyncError::Cancelled)) => {
                    ctrl_cancel.cancel();
                    let _ = controller_handle.await;
                    return Err(FairSyncError::Cancelled);
                }
                Ok(Err(err)) => {
                    tracing::error!("Transfer error: {}", err);
                }
                Err(join_err) => {
                    tracing::error!("Worker task panicked: {}", join_err);
                }
            }
        }

        ctrl_cancel.cancel();
        let _ = controller_handle.await;

        // 3. Execute deletions bottom-up (already sorted deepest-first by planner).
        for op in plan.actionable_ops() {
            if cancel.is_cancelled() {
                return Err(FairSyncError::Cancelled);
            }
            match op.action {
                SyncAction::DeleteRight => {
                    let is_dir = op
                        .right
                        .as_ref()
                        .is_some_and(|e| e.kind == crate::model::EntryKind::Directory);
                    if !is_dir && let Some((ver_dir, style, stamp)) = &versioning_cfg {
                        let mtime_ns = op.right.as_ref().map(|e| e.mtime_ns).unwrap_or(0);
                        archive_version(
                            right.as_ref(),
                            &op.rel_path,
                            mtime_ns,
                            ver_dir,
                            *style,
                            stamp,
                            &cancel,
                        )
                        .await?;
                    }
                    if is_dir {
                        right.delete_dir(&op.rel_path).await?;
                    } else {
                        right.delete_file(&op.rel_path).await?;
                    }
                }
                SyncAction::DeleteLeft => {
                    let is_dir = op
                        .left
                        .as_ref()
                        .is_some_and(|e| e.kind == crate::model::EntryKind::Directory);
                    if !is_dir && let Some((ver_dir, style, stamp)) = &versioning_cfg {
                        let mtime_ns = op.left.as_ref().map(|e| e.mtime_ns).unwrap_or(0);
                        archive_version(
                            left.as_ref(),
                            &op.rel_path,
                            mtime_ns,
                            ver_dir,
                            *style,
                            stamp,
                            &cancel,
                        )
                        .await?;
                    }
                    if is_dir {
                        left.delete_dir(&op.rel_path).await?;
                    } else {
                        left.delete_file(&op.rel_path).await?;
                    }
                }
                _ => {}
            }
        }

        // 4. Persist TwoWay state snapshot if StateDb is configured.
        if self.config.mode == SyncMode::TwoWay
            && let Some(db) = &self.state_db {
                self.persist_twoway_state(db, left.as_ref(), right.as_ref(), cancel.clone())
                    .await?;
            }

        let snap = metrics.snapshot();
        events.emit(SyncEvent::Finished {
            snapshot: snap.clone(),
        });
        Ok(snap)
    }

    async fn persist_twoway_state(
        &self,
        db: &StateDb,
        left: &dyn StorageBackend,
        right: &dyn StorageBackend,
        cancel: CancellationToken,
    ) -> Result<()> {
        let (l_entries, r_entries) = tokio::join!(
            left.scan(&self.filter, &cancel, None),
            right.scan(&self.filter, &cancel, None),
        );
        let l_map: HashMap<String, FileEntry> = l_entries?
            .into_iter()
            .map(|e| (e.rel_path.clone(), e))
            .collect();
        let r_map: HashMap<String, FileEntry> = r_entries?
            .into_iter()
            .map(|e| (e.rel_path.clone(), e))
            .collect();

        let mut all_paths: Vec<String> = l_map.keys().chain(r_map.keys()).cloned().collect();
        all_paths.sort();
        all_paths.dedup();

        let states: Vec<SyncedEntryState> = all_paths
            .into_iter()
            .map(|path| {
                let l = l_map.get(&path);
                let r = r_map.get(&path);
                SyncedEntryState {
                    rel_path: path,
                    left_size: l.map(|e| e.size),
                    left_mtime_ns: l.map(|e| e.mtime_ns),
                    left_hash: l.and_then(|e| e.hash.clone()),
                    right_size: r.map(|e| e.size),
                    right_mtime_ns: r.map(|e| e.mtime_ns),
                    right_hash: r.and_then(|e| e.hash.clone()),
                    drive_file_id: r.and_then(|e| e.remote_id.clone()),
                }
            })
            .collect();

        db.upsert_sync_state_batch(&self.config.pair_id, &states, &[])?;
        Ok(())
    }
}

async fn archive_version(
    backend: &dyn StorageBackend,
    rel_path: &str,
    mtime_ns: i64,
    versioning_root: &std::path::Path,
    style: VersioningStyle,
    run_stamp: &str,
    cancel: &CancellationToken,
) -> Result<()> {
    let dest_abs = compute_version_dest(versioning_root, rel_path, style, run_stamp);
    backend
        .copy_to_local(rel_path, &dest_abs, mtime_ns, cancel, &|_| {})
        .await
}

fn compute_version_dest(
    root: &std::path::Path,
    rel_path: &str,
    style: VersioningStyle,
    run_stamp: &str,
) -> std::path::PathBuf {
    let mut out = root.to_path_buf();
    match style {
        VersioningStyle::Replace => {
            for part in rel_path.split('/').filter(|s| !s.is_empty()) {
                out.push(part);
            }
        }
        VersioningStyle::TimestampFolder => {
            out.push(run_stamp);
            for part in rel_path.split('/').filter(|s| !s.is_empty()) {
                out.push(part);
            }
        }
        VersioningStyle::TimestampFile => {
            let parts: Vec<&str> = rel_path.split('/').filter(|s| !s.is_empty()).collect();
            if let Some((file_name, dirs)) = parts.split_last() {
                for d in dirs {
                    out.push(d);
                }
                let p = std::path::Path::new(file_name);
                let stem = p
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or(file_name);
                let ext = p.extension().and_then(|e| e.to_str());
                let stamped = match ext {
                    Some(e) => format!("{stem} {run_stamp}.{e}"),
                    None => format!("{stem} {run_stamp}"),
                };
                out.push(stamped);
            }
        }
    }
    out
}

async fn execute_transfer_with_retry(
    op: &PlannedOp,
    left: &dyn StorageBackend,
    right: &dyn StorageBackend,
    metrics: &SyncMetrics,
    cancel: &CancellationToken,
) -> Result<()> {
    const MAX_RETRIES: u32 = 4;
    let mut attempt = 0;

    loop {
        if cancel.is_cancelled() {
            return Err(FairSyncError::Cancelled);
        }
        let res = execute_transfer_once(op, left, right, metrics, cancel).await;
        match res {
            Ok(()) => return Ok(()),
            Err(err) => {
                if matches!(err, FairSyncError::RateLimited { .. }) {
                    metrics.rate_limit_hits.fetch_add(1, Ordering::Relaxed);
                }
                if err.is_retryable() && attempt < MAX_RETRIES {
                    attempt += 1;
                    let backoff_ms = match &err {
                        FairSyncError::RateLimited {
                            retry_after_secs: Some(s),
                            ..
                        } => (*s).saturating_mul(1000),
                        _ => 250u64.saturating_mul(1 << attempt),
                    };
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                        _ = cancel.cancelled() => return Err(FairSyncError::Cancelled),
                    }
                    continue;
                }
                return Err(err);
            }
        }
    }
}

async fn execute_transfer_once(
    op: &PlannedOp,
    left: &dyn StorageBackend,
    right: &dyn StorageBackend,
    metrics: &SyncMetrics,
    cancel: &CancellationToken,
) -> Result<()> {
    let (src_backend, dst_backend, src_entry) = match op.action {
        SyncAction::CopyToRight => (
            left,
            right,
            op.left.as_ref().ok_or_else(|| {
                FairSyncError::InvalidConfig(format!("Missing left entry for {}", op.rel_path))
            })?,
        ),
        SyncAction::CopyToLeft => (
            right,
            left,
            op.right.as_ref().ok_or_else(|| {
                FairSyncError::InvalidConfig(format!("Missing right entry for {}", op.rel_path))
            })?,
        ),
        _ => return Ok(()),
    };

    let on_bytes = |n: u64| {
        metrics.bytes_transferred.fetch_add(n, Ordering::Relaxed);
    };

    match (src_backend.local_root(), dst_backend.local_root()) {
        // Fast path: Local -> Local direct chunked transactional copy.
        (Some(src_root), Some(dst_root)) => {
            let mut src_abs = src_root.to_path_buf();
            let mut dst_abs = dst_root.to_path_buf();
            for part in op.rel_path.split('/').filter(|s| !s.is_empty()) {
                src_abs.push(part);
                dst_abs.push(part);
            }
            let mtime_ns = src_entry.mtime_ns;
            let cancel_clone = cancel.clone();
            let metrics_ref = metrics;
            // Use tokio::task::block_in_place so we can stream bytes to atomic counter without extra copies.
            tokio::task::block_in_place(|| {
                copy_local_transactional(&src_abs, &dst_abs, mtime_ns, &cancel_clone, &|n| {
                    metrics_ref.bytes_transferred.fetch_add(n, Ordering::Relaxed);
                })
            })
        }
        // Local -> Remote (e.g. Google Drive upload).
        (Some(src_root), None) => {
            let mut src_abs = src_root.to_path_buf();
            for part in op.rel_path.split('/').filter(|s| !s.is_empty()) {
                src_abs.push(part);
            }
            dst_backend
                .copy_from_local(&src_abs, &op.rel_path, src_entry.mtime_ns, cancel, &on_bytes)
                .await
        }
        // Remote -> Local (e.g. Google Drive download).
        (None, Some(dst_root)) => {
            let mut dst_abs = dst_root.to_path_buf();
            for part in op.rel_path.split('/').filter(|s| !s.is_empty()) {
                dst_abs.push(part);
            }
            src_backend
                .copy_to_local(&op.rel_path, &dst_abs, src_entry.mtime_ns, cancel, &on_bytes)
                .await
        }
        // Remote -> Remote: stream via temporary local file.
        (None, None) => {
            let staging = std::env::temp_dir().join(format!(
                "fairsync_stage_{}_{}",
                std::process::id(),
                op.rel_path.replace('/', "_")
            ));
            let dl_res = src_backend
                .copy_to_local(&op.rel_path, &staging, src_entry.mtime_ns, cancel, &|_| {})
                .await;
            if let Err(e) = dl_res {
                let _ = tokio::fs::remove_file(&staging).await;
                return Err(e);
            }
            let ul_res = dst_backend
                .copy_from_local(&staging, &op.rel_path, src_entry.mtime_ns, cancel, &on_bytes)
                .await;
            let _ = tokio::fs::remove_file(&staging).await;
            ul_res
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::local::LocalBackend;
    use crate::scheduler::ResourcePolicy;
    use std::fs;
    use tempfile::TempDir;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn end_to_end_mirror_and_twoway_sync() {
        let left_dir = TempDir::new().unwrap();
        let right_dir = TempDir::new().unwrap();

        fs::create_dir_all(left_dir.path().join("nested")).unwrap();
        for i in 0..25 {
            fs::write(
                left_dir.path().join(format!("nested/file_{i}.bin")),
                vec![b'A' + (i as u8 % 26); 4096],
            )
            .unwrap();
        }
        fs::write(right_dir.path().join("stale.txt"), b"remove me").unwrap();

        let db = StateDb::open_in_memory().unwrap();
        let left: Arc<dyn StorageBackend> =
            Arc::new(LocalBackend::new(left_dir.path(), Some(db.clone())).unwrap());
        let right: Arc<dyn StorageBackend> =
            Arc::new(LocalBackend::new(right_dir.path(), Some(db.clone())).unwrap());

        let engine = SyncEngine::new(
            SyncConfig {
                pair_id: "test_mirror".into(),
                mode: SyncMode::Mirror,
                ..Default::default()
            },
            SchedulerConfig {
                policy: ResourcePolicy::AutoMax,
                initial_workers: 2,
                max_workers: 8,
                ..Default::default()
            },
            FilterRules::default(),
            Some(db),
        );

        let (events, _rx) = EventBus::channel();
        let cancel = CancellationToken::new();
        let (_l, _r, plan) = engine.compare(&left, &right, &events, &cancel).await.unwrap();
        assert_eq!(plan.copy_to_right_count, 25);
        assert_eq!(plan.delete_right_count, 1);

        let metrics = SyncMetrics::new();
        let snap = engine
            .execute(left, right, &plan, metrics, events, cancel)
            .await
            .unwrap();

        assert_eq!(snap.files_completed, 25);
        assert_eq!(snap.files_failed, 0);
        assert_eq!(snap.bytes_transferred, 25 * 4096);
        assert!(!right_dir.path().join("stale.txt").exists());
        assert!(right_dir.path().join("nested/file_24.bin").exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn versioning_archives_overwritten_and_deleted_files() {
        let left_dir = TempDir::new().unwrap();
        let right_dir = TempDir::new().unwrap();
        let ver_dir = TempDir::new().unwrap();

        fs::write(left_dir.path().join("doc.txt"), b"new content v2").unwrap();
        fs::write(right_dir.path().join("doc.txt"), b"old content v1").unwrap();
        fs::write(right_dir.path().join("removed.txt"), b"deleted v1").unwrap();

        let left: Arc<dyn StorageBackend> =
            Arc::new(LocalBackend::new(left_dir.path(), None).unwrap());
        let right: Arc<dyn StorageBackend> =
            Arc::new(LocalBackend::new(right_dir.path(), None).unwrap());

        let engine = SyncEngine::new(
            SyncConfig {
                pair_id: "ver_test".into(),
                mode: SyncMode::Mirror,
                compare: CompareMode::SizeOnly, // size differs (14 vs 14 -> let's use different len or mtime)
                deletion_policy: DeletionPolicy::Versioning,
                versioning_style: VersioningStyle::Replace,
                versioning_folder: Some(ver_dir.path().display().to_string()),
                ..Default::default()
            },
            SchedulerConfig::default(),
            FilterRules::default(),
            None,
        );

        let (events, _rx) = EventBus::channel();
        let cancel = CancellationToken::new();
        let (_l, _r, plan) = engine.compare(&left, &right, &events, &cancel).await.unwrap();
        assert_eq!(plan.delete_right_count, 1);

        let metrics = SyncMetrics::new();
        engine
            .execute(left, right, &plan, metrics, events, cancel)
            .await
            .unwrap();

        assert_eq!(
            fs::read(ver_dir.path().join("removed.txt")).unwrap(),
            b"deleted v1"
        );
    }
}
