use crate::db::SyncedEntryState;
use crate::model::{
    CompareMode, EntryKind, FileEntry, PlannedOp, SyncAction, SyncConfig, SyncMode, SyncPlan,
};
use std::collections::{BTreeSet, HashMap};

/// Computes a deterministic `SyncPlan` from scanned left & right entries.
///
/// Operations are ordered so directory creations happen top-down before file transfers,
/// and deletions happen bottom-up (files before parent directories).
pub fn build_plan(
    left_entries: &[FileEntry],
    right_entries: &[FileEntry],
    prev_state: Option<&HashMap<String, SyncedEntryState>>,
    config: &SyncConfig,
) -> SyncPlan {
    let left_map: HashMap<&str, &FileEntry> = left_entries
        .iter()
        .map(|e| (e.rel_path.as_str(), e))
        .collect();
    let right_map: HashMap<&str, &FileEntry> = right_entries
        .iter()
        .map(|e| (e.rel_path.as_str(), e))
        .collect();

    let mut all_paths = BTreeSet::new();
    for e in left_entries {
        all_paths.insert(e.rel_path.as_str());
    }
    for e in right_entries {
        all_paths.insert(e.rel_path.as_str());
    }

    let mut plan = SyncPlan::default();
    let mut dir_creates = Vec::new();
    let mut transfers = Vec::new();
    let mut deletes = Vec::new();
    let mut others = Vec::new();

    for path in all_paths {
        let left = left_map.get(path).copied();
        let right = right_map.get(path).copied();
        let prev = prev_state.and_then(|m| m.get(path));

        let action = decide_action(left, right, prev, config);
        let bytes = match action {
            SyncAction::CopyToRight => left.map(|e| e.size).unwrap_or(0),
            SyncAction::CopyToLeft => right.map(|e| e.size).unwrap_or(0),
            _ => 0,
        };

        match action {
            SyncAction::CopyToRight => {
                plan.copy_to_right_count += 1;
                plan.total_bytes_to_transfer += bytes;
            }
            SyncAction::CopyToLeft => {
                plan.copy_to_left_count += 1;
                plan.total_bytes_to_transfer += bytes;
            }
            SyncAction::DeleteRight => plan.delete_right_count += 1,
            SyncAction::DeleteLeft => plan.delete_left_count += 1,
            SyncAction::CreateDirRight | SyncAction::CreateDirLeft => plan.dir_create_count += 1,
            SyncAction::Conflict => plan.conflict_count += 1,
            SyncAction::Skip => plan.unchanged_count += 1,
        }

        let op = PlannedOp {
            rel_path: path.to_string(),
            action,
            left: left.cloned(),
            right: right.cloned(),
            bytes_to_transfer: bytes,
        };

        match action {
            SyncAction::CreateDirRight | SyncAction::CreateDirLeft => dir_creates.push(op),
            SyncAction::CopyToRight | SyncAction::CopyToLeft => transfers.push(op),
            SyncAction::DeleteRight | SyncAction::DeleteLeft => deletes.push(op),
            SyncAction::Conflict | SyncAction::Skip => others.push(op),
        }
    }

    // Deletions must run deepest-first so directories are empty when removed.
    deletes.sort_by(|a, b| {
        let a_is_dir = a
            .right
            .as_ref()
            .or(a.left.as_ref())
            .is_some_and(|e| e.kind == EntryKind::Directory);
        let b_is_dir = b
            .right
            .as_ref()
            .or(b.left.as_ref())
            .is_some_and(|e| e.kind == EntryKind::Directory);
        a_is_dir
            .cmp(&b_is_dir)
            .then_with(|| b.rel_path.len().cmp(&a.rel_path.len()))
    });

    plan.ops.extend(dir_creates);
    plan.ops.extend(transfers);
    plan.ops.extend(deletes);
    plan.ops.extend(others);
    plan
}

fn decide_action(
    left: Option<&FileEntry>,
    right: Option<&FileEntry>,
    prev: Option<&SyncedEntryState>,
    config: &SyncConfig,
) -> SyncAction {
    match (left, right) {
        (Some(l), None) => match config.mode {
            SyncMode::Mirror | SyncMode::Update | SyncMode::Copy => {
                if l.kind == EntryKind::Directory {
                    SyncAction::CreateDirRight
                } else {
                    SyncAction::CopyToRight
                }
            }
            SyncMode::TwoWay => {
                // If it existed on Right in previous sync and is now gone on Right, propagate delete to Left
                // unless Left was also modified since last sync.
                if let Some(p) = prev
                    && p.right_size.is_some() && !entry_changed_from_prev_left(l, p, config) {
                        return SyncAction::DeleteLeft;
                    }
                if l.kind == EntryKind::Directory {
                    SyncAction::CreateDirRight
                } else {
                    SyncAction::CopyToRight
                }
            }
        },
        (None, Some(r)) => match config.mode {
            SyncMode::Mirror => SyncAction::DeleteRight,
            SyncMode::Update | SyncMode::Copy => SyncAction::Skip,
            SyncMode::TwoWay => {
                if let Some(p) = prev
                    && p.left_size.is_some() && !entry_changed_from_prev_right(r, p, config) {
                        return SyncAction::DeleteRight;
                    }
                if r.kind == EntryKind::Directory {
                    SyncAction::CreateDirLeft
                } else {
                    SyncAction::CopyToLeft
                }
            }
        },
        (Some(l), Some(r)) => {
            if l.kind == EntryKind::Directory && r.kind == EntryKind::Directory {
                return SyncAction::Skip;
            }
            if l.kind != r.kind {
                return SyncAction::Conflict;
            }
            if entries_equal(l, r, config) {
                return SyncAction::Skip;
            }

            let tol_ns = config.mtime_tolerance_secs.saturating_mul(1_000_000_000);
            match config.mode {
                SyncMode::Mirror | SyncMode::Copy => SyncAction::CopyToRight,
                SyncMode::Update => {
                    if l.mtime_ns > r.mtime_ns.saturating_add(tol_ns) || l.size != r.size {
                        if r.mtime_ns > l.mtime_ns.saturating_add(tol_ns) {
                            // Right is strictly newer in Update mode: keep Right.
                            SyncAction::Skip
                        } else {
                            SyncAction::CopyToRight
                        }
                    } else {
                        SyncAction::Skip
                    }
                }
                SyncMode::TwoWay => {
                    if let Some(p) = prev {
                        let l_changed = entry_changed_from_prev_left(l, p, config);
                        let r_changed = entry_changed_from_prev_right(r, p, config);
                        match (l_changed, r_changed) {
                            (true, false) => SyncAction::CopyToRight,
                            (false, true) => SyncAction::CopyToLeft,
                            (true, true) => SyncAction::Conflict,
                            (false, false) => SyncAction::Skip,
                        }
                    } else if l.mtime_ns > r.mtime_ns.saturating_add(tol_ns) {
                        SyncAction::CopyToRight
                    } else if r.mtime_ns > l.mtime_ns.saturating_add(tol_ns) {
                        SyncAction::CopyToLeft
                    } else {
                        SyncAction::Conflict
                    }
                }
            }
        }
        (None, None) => SyncAction::Skip,
    }
}

fn entries_equal(a: &FileEntry, b: &FileEntry, config: &SyncConfig) -> bool {
    match config.compare {
        CompareMode::SizeOnly => a.size == b.size,
        CompareMode::TimeAndSize => {
            if a.size != b.size {
                return false;
            }
            let tol_ns = config.mtime_tolerance_secs.saturating_mul(1_000_000_000);
            (a.mtime_ns - b.mtime_ns).abs() <= tol_ns
        }
        CompareMode::ContentHash => {
            if a.size != b.size {
                return false;
            }
            match (&a.hash, &b.hash) {
                (Some(ha), Some(hb)) => ha == hb,
                _ => false,
            }
        }
    }
}

fn entry_changed_from_prev_left(
    l: &FileEntry,
    p: &SyncedEntryState,
    config: &SyncConfig,
) -> bool {
    let tol_ns = config.mtime_tolerance_secs.saturating_mul(1_000_000_000);
    if p.left_size != Some(l.size) {
        return true;
    }
    if let (Some(h1), Some(h2)) = (&l.hash, &p.left_hash) {
        return h1 != h2;
    }
    match p.left_mtime_ns {
        Some(pm) => (l.mtime_ns - pm).abs() > tol_ns,
        None => true,
    }
}

fn entry_changed_from_prev_right(
    r: &FileEntry,
    p: &SyncedEntryState,
    config: &SyncConfig,
) -> bool {
    let tol_ns = config.mtime_tolerance_secs.saturating_mul(1_000_000_000);
    if p.right_size != Some(r.size) {
        return true;
    }
    if let (Some(h1), Some(h2)) = (&r.hash, &p.right_hash) {
        return h1 != h2;
    }
    match p.right_mtime_ns {
        Some(pm) => (r.mtime_ns - pm).abs() > tol_ns,
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(path: &str, size: u64, mtime_s: i64) -> FileEntry {
        FileEntry {
            rel_path: path.into(),
            kind: EntryKind::File,
            size,
            mtime_ns: mtime_s * 1_000_000_000,
            hash: None,
            remote_id: None,
        }
    }

    #[test]
    fn mirror_copies_and_deletes() {
        let left = vec![file("a.txt", 10, 100), file("b.txt", 20, 200)];
        let right = vec![file("a.txt", 10, 100), file("old.txt", 5, 50)];
        let cfg = SyncConfig {
            mode: SyncMode::Mirror,
            ..Default::default()
        };
        let plan = build_plan(&left, &right, None, &cfg);
        assert_eq!(plan.copy_to_right_count, 1);
        assert_eq!(plan.delete_right_count, 1);
        assert_eq!(plan.unchanged_count, 1);
        assert_eq!(plan.total_bytes_to_transfer, 20);
    }

    #[test]
    fn twoway_detects_deletion_and_conflict() {
        let mut prev = HashMap::new();
        prev.insert(
            "deleted_on_right.txt".into(),
            SyncedEntryState {
                rel_path: "deleted_on_right.txt".into(),
                left_size: Some(10),
                left_mtime_ns: Some(100_000_000_000),
                left_hash: None,
                right_size: Some(10),
                right_mtime_ns: Some(100_000_000_000),
                right_hash: None,
                drive_file_id: None,
            },
        );
        prev.insert(
            "conflict.txt".into(),
            SyncedEntryState {
                rel_path: "conflict.txt".into(),
                left_size: Some(10),
                left_mtime_ns: Some(100_000_000_000),
                left_hash: None,
                right_size: Some(10),
                right_mtime_ns: Some(100_000_000_000),
                right_hash: None,
                drive_file_id: None,
            },
        );

        let left = vec![
            file("deleted_on_right.txt", 10, 100),
            file("conflict.txt", 12, 110),
        ];
        let right = vec![file("conflict.txt", 15, 120)];
        let cfg = SyncConfig {
            mode: SyncMode::TwoWay,
            ..Default::default()
        };
        let plan = build_plan(&left, &right, Some(&prev), &cfg);
        assert_eq!(plan.delete_left_count, 1);
        assert_eq!(plan.conflict_count, 1);
    }
}
