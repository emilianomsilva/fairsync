use crossbeam_channel::{Receiver, Sender, unbounded};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// Lock-free atomic counters updated by all active workers in real time.
#[derive(Debug, Default)]
pub struct SyncMetrics {
    pub bytes_transferred: AtomicU64,
    pub total_bytes_planned: AtomicU64,
    pub files_completed: AtomicU64,
    pub files_failed: AtomicU64,
    pub total_files_planned: AtomicU64,
    pub active_workers: AtomicUsize,
    pub target_workers: AtomicUsize,
    pub max_workers: AtomicUsize,
    pub rate_limit_hits: AtomicU64,
    /// Instantaneous throughput in bytes/sec (updated by controller tick).
    pub throughput_bps: AtomicU64,
    /// Instantaneous operations/sec (updated by controller tick).
    pub ops_per_sec: AtomicU64,
    /// CPU usage percentage scaled by 10 (e.g. 755 = 75.5%).
    pub cpu_usage_tenths: AtomicU64,
}

impl SyncMetrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn snapshot(&self) -> TelemetrySnapshot {
        TelemetrySnapshot {
            bytes_transferred: self.bytes_transferred.load(Ordering::Relaxed),
            total_bytes_planned: self.total_bytes_planned.load(Ordering::Relaxed),
            files_completed: self.files_completed.load(Ordering::Relaxed),
            files_failed: self.files_failed.load(Ordering::Relaxed),
            total_files_planned: self.total_files_planned.load(Ordering::Relaxed),
            active_workers: self.active_workers.load(Ordering::Relaxed),
            target_workers: self.target_workers.load(Ordering::Relaxed),
            max_workers: self.max_workers.load(Ordering::Relaxed),
            rate_limit_hits: self.rate_limit_hits.load(Ordering::Relaxed),
            throughput_bps: self.throughput_bps.load(Ordering::Relaxed),
            ops_per_sec: self.ops_per_sec.load(Ordering::Relaxed),
            cpu_usage_pct: self.cpu_usage_tenths.load(Ordering::Relaxed) as f32 / 10.0,
        }
    }
}

/// Point-in-time snapshot suitable for UI rendering or CLI progress bars.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TelemetrySnapshot {
    pub bytes_transferred: u64,
    pub total_bytes_planned: u64,
    pub files_completed: u64,
    pub files_failed: u64,
    pub total_files_planned: u64,
    pub active_workers: usize,
    pub target_workers: usize,
    pub max_workers: usize,
    pub rate_limit_hits: u64,
    pub throughput_bps: u64,
    pub ops_per_sec: u64,
    pub cpu_usage_pct: f32,
}

/// Discrete lifecycle events emitted during scan, planning, and execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SyncEvent {
    ScanStarted { side: String },
    ScanProgress { side: String, items_scanned: u64 },
    ScanFinished { side: String, total_items: usize },
    PlanReady {
        files_to_transfer: usize,
        deletes: usize,
        conflicts: usize,
        total_bytes: u64,
    },
    TransferStarted { rel_path: String, size: u64 },
    TransferCompleted { rel_path: String, size: u64 },
    WorkerPoolAdjusted {
        previous: usize,
        new_target: usize,
        reason: String,
    },
    ItemError { rel_path: String, error: String },
    Finished { snapshot: TelemetrySnapshot },
}

/// Event bus wrapper for decoupling `fairsync-core` from CLI/GUI frontends.
#[derive(Clone)]
pub struct EventBus {
    tx: Sender<SyncEvent>,
}

impl EventBus {
    pub fn channel() -> (Self, Receiver<SyncEvent>) {
        let (tx, rx) = unbounded();
        (Self { tx }, rx)
    }

    pub fn emit(&self, event: SyncEvent) {
        let _ = self.tx.try_send(event);
    }
}
