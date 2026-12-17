use crate::telemetry::{EventBus, SyncEvent, SyncMetrics};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use sysinfo::System;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

/// Policy controlling how aggressively FairSync scales active workers.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[derive(Default)]
pub enum ResourcePolicy {
    /// Dynamically scale workers up to full system/device saturation.
    #[default]
    AutoMax,
    /// Dynamically scale workers while keeping total CPU usage below `max_cpu_pct`.
    Balanced { max_cpu_pct: f32 },
    /// Fixed number of concurrent workers (disables auto-scaling).
    Fixed(usize),
}


/// Configuration for the adaptive worker controller.
#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    pub policy: ResourcePolicy,
    pub min_workers: usize,
    pub max_workers: usize,
    pub initial_workers: usize,
    pub tick_interval: Duration,
    /// Files smaller than this threshold are prioritized in high-concurrency batches.
    pub small_file_threshold_bytes: u64,
    /// Maximum concurrent workers allowed for large-file streaming (`>= small_file_threshold_bytes`)
    /// to prevent disk head thrashing on mechanical/SATA drives.
    pub max_large_file_workers: usize,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        let max_workers = (cores * 4).clamp(4, 64);
        Self {
            policy: ResourcePolicy::AutoMax,
            min_workers: 1,
            max_workers,
            initial_workers: cores.clamp(2, 8),
            tick_interval: Duration::from_millis(300),
            small_file_threshold_bytes: 1024 * 1024, // 1 MiB
            max_large_file_workers: cores.clamp(2, 4),
        }
    }
}

/// Dynamic concurrency gate that allows resizing the active worker limit at runtime
/// without tearing down tasks or losing in-flight work.
pub struct AdaptiveGate {
    active: AtomicUsize,
    target: AtomicUsize,
    max_workers: usize,
    notify: Notify,
    metrics: Arc<SyncMetrics>,
}

impl AdaptiveGate {
    pub fn new(initial: usize, max_workers: usize, metrics: Arc<SyncMetrics>) -> Arc<Self> {
        let initial = initial.clamp(1, max_workers.max(1));
        metrics.target_workers.store(initial, Ordering::Relaxed);
        metrics.max_workers.store(max_workers, Ordering::Relaxed);
        Arc::new(Self {
            active: AtomicUsize::new(0),
            target: AtomicUsize::new(initial),
            max_workers: max_workers.max(1),
            notify: Notify::new(),
            metrics,
        })
    }

    pub fn target_workers(&self) -> usize {
        self.target.load(Ordering::Relaxed)
    }

    pub fn active_workers(&self) -> usize {
        self.active.load(Ordering::Relaxed)
    }

    pub fn set_target(&self, new_target: usize) {
        let clamped = new_target.clamp(1, self.max_workers);
        let prev = self.target.swap(clamped, Ordering::Relaxed);
        self.metrics.target_workers.store(clamped, Ordering::Relaxed);
        if clamped > prev {
            self.notify.notify_waiters();
        }
    }

    /// Acquires a worker slot, waiting asynchronously if `active >= target`.
    pub async fn acquire(self: &Arc<Self>, cancel: &CancellationToken) -> Option<WorkerPermit> {
        loop {
            if cancel.is_cancelled() {
                return None;
            }
            let notified = self.notify.notified();
            let current = self.active.load(Ordering::Acquire);
            let limit = self.target.load(Ordering::Relaxed);
            if current < limit {
                if self
                    .active
                    .compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    self.metrics
                        .active_workers
                        .store(current + 1, Ordering::Relaxed);
                    return Some(WorkerPermit {
                        gate: Arc::clone(self),
                    });
                }
                continue;
            }
            tokio::select! {
                _ = notified => {}
                _ = cancel.cancelled() => return None,
            }
        }
    }
}

/// RAII permit that releases a worker slot on drop and wakes waiting tasks.
pub struct WorkerPermit {
    gate: Arc<AdaptiveGate>,
}

impl Drop for WorkerPermit {
    fn drop(&mut self) {
        let prev = self.gate.active.fetch_sub(1, Ordering::AcqRel);
        self.gate
            .metrics
            .active_workers
            .store(prev.saturating_sub(1), Ordering::Relaxed);
        self.gate.notify.notify_one();
    }
}

/// Pure AIMD / hill-climbing decision state (separated for deterministic unit testing).
#[derive(Debug, Clone)]
pub struct AimdState {
    pub current_target: usize,
    pub min_workers: usize,
    pub max_workers: usize,
    pub prev_throughput_bps: u64,
    pub cooldown_ticks: u8,
    pub last_direction_up: bool,
}

impl AimdState {
    pub fn new(initial: usize, min_workers: usize, max_workers: usize) -> Self {
        Self {
            current_target: initial.clamp(min_workers, max_workers),
            min_workers: min_workers.max(1),
            max_workers: max_workers.max(min_workers.max(1)),
            prev_throughput_bps: 0,
            cooldown_ticks: 0,
            last_direction_up: false,
        }
    }

    /// Evaluates one control tick and returns `Some((new_target, reason))` if adjusted.
    pub fn step(
        &mut self,
        policy: ResourcePolicy,
        throughput_bps: u64,
        rate_limit_delta: u64,
        cpu_usage_pct: f32,
        pending_tasks: usize,
    ) -> Option<(usize, &'static str)> {
        if let ResourcePolicy::Fixed(fixed) = policy {
            let clamped = fixed.clamp(self.min_workers, self.max_workers);
            if clamped != self.current_target {
                self.current_target = clamped;
                return Some((clamped, "fixed policy"));
            }
            return None;
        }

        // 1. Immediate multiplicative backoff on remote rate limits (HTTP 429 / 403).
        if rate_limit_delta > 0 {
            let next = (self.current_target * 3 / 4).max(self.min_workers);
            self.cooldown_ticks = 3;
            self.last_direction_up = false;
            self.prev_throughput_bps = throughput_bps;
            if next != self.current_target {
                self.current_target = next;
                return Some((next, "rate-limit backoff"));
            }
            return None;
        }

        if self.cooldown_ticks > 0 {
            self.cooldown_ticks -= 1;
            self.prev_throughput_bps = throughput_bps;
            return None;
        }

        // 2. Respect CPU ceiling in Balanced mode.
        if let ResourcePolicy::Balanced { max_cpu_pct } = policy
            && cpu_usage_pct > max_cpu_pct && self.current_target > self.min_workers {
                let next = (self.current_target - 1).max(self.min_workers);
                self.current_target = next;
                self.last_direction_up = false;
                self.prev_throughput_bps = throughput_bps;
                return Some((next, "cpu ceiling reached"));
            }

        // 3. Hill-climbing: if scaling up caused a >20% throughput drop, back off (thrashing).
        if self.last_direction_up
            && self.prev_throughput_bps > 0
            && throughput_bps < (self.prev_throughput_bps * 4) / 5
            && self.current_target > self.min_workers
        {
            let step_down = (self.current_target / 4).max(1);
            let next = self
                .current_target
                .saturating_sub(step_down)
                .max(self.min_workers);
            self.cooldown_ticks = 2;
            self.last_direction_up = false;
            self.prev_throughput_bps = throughput_bps;
            if next != self.current_target {
                self.current_target = next;
                return Some((next, "contention/thrashing backoff"));
            }
            return None;
        }

        // 4. Scale up while work remains and we haven't hit max_workers.
        if pending_tasks > self.current_target && self.current_target < self.max_workers {
            let cpu_headroom = match policy {
                ResourcePolicy::Balanced { max_cpu_pct } => cpu_usage_pct < max_cpu_pct - 5.0,
                ResourcePolicy::AutoMax => cpu_usage_pct < 95.0,
                ResourcePolicy::Fixed(_) => false,
            };
            if cpu_headroom {
                let step = if throughput_bps >= self.prev_throughput_bps && self.current_target >= 4
                {
                    2
                } else {
                    1
                };
                let next = (self.current_target + step).min(self.max_workers);
                self.last_direction_up = true;
                self.prev_throughput_bps = throughput_bps;
                if next != self.current_target {
                    self.current_target = next;
                    return Some((next, "scaling up for throughput"));
                }
            }
        }

        self.prev_throughput_bps = throughput_bps;
        None
    }
}

/// Spawns the background adaptive controller loop that samples metrics & CPU
/// and dynamically tunes `AdaptiveGate`.
pub fn spawn_controller(
    config: SchedulerConfig,
    gate: Arc<AdaptiveGate>,
    metrics: Arc<SyncMetrics>,
    pending_tasks: Arc<AtomicUsize>,
    events: EventBus,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let initial = match config.policy {
        ResourcePolicy::Fixed(n) => n.clamp(config.min_workers, config.max_workers),
        _ => config.initial_workers,
    };
    gate.set_target(initial);

    tokio::spawn(async move {
        let mut sys = System::new();
        sys.refresh_cpu_usage();
        let mut aimd = AimdState::new(initial, config.min_workers, config.max_workers);

        let mut last_bytes = metrics.bytes_transferred.load(Ordering::Relaxed);
        let mut last_files = metrics.files_completed.load(Ordering::Relaxed);
        let mut last_rate_limits = metrics.rate_limit_hits.load(Ordering::Relaxed);
        let mut last_tick = Instant::now();

        let mut interval = tokio::time::interval(config.tick_interval);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = interval.tick() => {}
            }

            let now = Instant::now();
            let dt = now.duration_since(last_tick).as_secs_f64().max(0.001);
            last_tick = now;

            let cur_bytes = metrics.bytes_transferred.load(Ordering::Relaxed);
            let cur_files = metrics.files_completed.load(Ordering::Relaxed);
            let cur_rl = metrics.rate_limit_hits.load(Ordering::Relaxed);

            let bps = ((cur_bytes.saturating_sub(last_bytes)) as f64 / dt) as u64;
            let ops = ((cur_files.saturating_sub(last_files)) as f64 / dt) as u64;
            let rl_delta = cur_rl.saturating_sub(last_rate_limits);

            last_bytes = cur_bytes;
            last_files = cur_files;
            last_rate_limits = cur_rl;

            sys.refresh_cpu_usage();
            let cpu_pct = sys.global_cpu_usage();

            metrics.throughput_bps.store(bps, Ordering::Relaxed);
            metrics.ops_per_sec.store(ops, Ordering::Relaxed);
            metrics
                .cpu_usage_tenths
                .store((cpu_pct * 10.0) as u64, Ordering::Relaxed);

            let pending = pending_tasks.load(Ordering::Relaxed);
            let prev_target = aimd.current_target;
            if let Some((new_target, reason)) =
                aimd.step(config.policy, bps, rl_delta, cpu_pct, pending)
            {
                gate.set_target(new_target);
                events.emit(SyncEvent::WorkerPoolAdjusted {
                    previous: prev_target,
                    new_target,
                    reason: reason.to_string(),
                });
            }
        }
    })
}

/// Helper to track latency moving average if needed by callers.
#[derive(Debug, Default)]
pub struct LatencyTracker {
    total_us: AtomicU64,
    count: AtomicU64,
}

impl LatencyTracker {
    pub fn record(&self, elapsed: Duration) {
        self.total_us
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn avg_ms(&self) -> f64 {
        let c = self.count.load(Ordering::Relaxed);
        if c == 0 {
            0.0
        } else {
            (self.total_us.load(Ordering::Relaxed) as f64 / c as f64) / 1000.0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aimd_scales_up_and_backs_off_on_thrashing_or_rate_limit() {
        let mut aimd = AimdState::new(2, 1, 16);

        // Scales up when pending tasks > current_target and CPU has headroom.
        let adj = aimd.step(ResourcePolicy::AutoMax, 50_000_000, 0, 30.0, 20);
        assert_eq!(adj, Some((3, "scaling up for throughput")));

        // Contention/thrashing: throughput drops >20% after scaling up -> backs off.
        let adj = aimd.step(ResourcePolicy::AutoMax, 20_000_000, 0, 40.0, 20);
        assert_eq!(adj, Some((2, "contention/thrashing backoff")));

        // Cooldown prevents immediate oscillation.
        assert_eq!(
            aimd.step(ResourcePolicy::AutoMax, 25_000_000, 0, 40.0, 20),
            None
        );

        // Rate limit triggers immediate backoff even during cooldown.
        aimd.current_target = 8;
        let adj = aimd.step(ResourcePolicy::AutoMax, 25_000_000, 2, 40.0, 20);
        assert_eq!(adj, Some((6, "rate-limit backoff")));
    }

    #[tokio::test]
    async fn gate_respects_dynamic_resize() {
        let metrics = SyncMetrics::new();
        let gate = AdaptiveGate::new(1, 4, metrics);
        let cancel = CancellationToken::new();

        let p1 = gate.acquire(&cancel).await.unwrap();
        assert_eq!(gate.active_workers(), 1);

        gate.set_target(2);
        let p2 = gate.acquire(&cancel).await.unwrap();
        assert_eq!(gate.active_workers(), 2);

        drop(p1);
        drop(p2);
        assert_eq!(gate.active_workers(), 0);
    }
}
