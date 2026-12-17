mod modals;
mod profiles;

use crossbeam_channel::{Receiver, Sender, unbounded};
use eframe::egui;
use egui_extras::{Column, TableBuilder};
use egui_plot::{Line, Plot, PlotPoints};
use fairsync_core::{
    CompareMode, DeletionPolicy, EventBus, FileEntry, FilterRules, GoogleDriveBackend,
    GoogleDriveConfig, LocalBackend, OAuthAppCredentials, PlannedOp, ResourcePolicy,
    SchedulerConfig, StateDb, StorageBackend, SyncAction, SyncConfig, SyncEngine, SyncEvent,
    SyncMetrics, SyncMode, SyncPlan, TelemetrySnapshot, TokenStore, VersioningStyle,
    authorize_google_drive_desktop, refresh_google_drive_token,
};
use modals::{
    ModalState, render_about_modal, render_cmp_settings_modal, render_filter_settings_modal,
    render_ls_modal, render_oauth_modal, render_preferences_modal, render_sync_settings_modal,
};
use profiles::{
    AppSettings, EndpointConfig, EndpointKind, FolderPairConfig, PolicyKind, SyncJobProfile,
    load_profiles, load_settings, save_profiles, save_settings,
};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::runtime::Runtime;
use tokio_util::sync::CancellationToken;

fn main() -> eframe::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("warn")
        .try_init();

    let mut viewport = egui::ViewportBuilder::default()
        .with_app_id("fairsync-gui")
        .with_inner_size([1360.0, 880.0])
        .with_min_inner_size([960.0, 620.0])
        .with_title("FairSync — Multi-Threaded Sync & Backup");

    if let Ok(icon) =
        eframe::icon_data::from_png_bytes(include_bytes!(concat!(env!("OUT_DIR"), "/fairsync_icon.png")))
    {
        viewport = viewport.with_icon(Arc::new(icon));
    }

    let options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };

    eframe::run_native(
        "fairsync-gui",
        options,
        Box::new(|cc| {
            let app = FairSyncApp::new();
            configure_style(&cc.egui_ctx, app.settings.dark_mode);
            Ok(Box::new(app))
        }),
    )
}

fn configure_style(ctx: &egui::Context, dark: bool) {
    let mut style = (*ctx.style()).clone();
    style.visuals = if dark {
        egui::Visuals::dark()
    } else {
        egui::Visuals::light()
    };
    style.spacing.item_spacing = egui::vec2(8.0, 6.0);
    style.spacing.button_padding = egui::vec2(10.0, 5.0);
    style.visuals.window_corner_radius = egui::CornerRadius::same(8);
    style.visuals.widgets.noninteractive.corner_radius = egui::CornerRadius::same(6);
    style.visuals.widgets.inactive.corner_radius = egui::CornerRadius::same(6);
    style.visuals.widgets.hovered.corner_radius = egui::CornerRadius::same(6);
    style.visuals.widgets.active.corner_radius = egui::CornerRadius::same(6);
    ctx.set_style(style);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlanFilter {
    All,
    CopyRight,
    CopyLeft,
    Deletes,
    Conflicts,
    Unchanged,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunState {
    Idle,
    Scanning,
    PlanReady,
    Syncing,
    Finished,
    Cancelled,
    Error,
}

#[derive(Debug, Clone)]
struct DisplayOp {
    pair_idx: usize,
    op: PlannedOp,
}

#[derive(Debug, Clone, Default)]
struct OverviewFolder {
    path: String,
    items: usize,
    bytes: u64,
}

enum BackendMsg {
    PlanComputed {
        pair_plans: Vec<SyncPlan>,
        display_ops: Vec<DisplayOp>,
        overview_folders: Vec<OverviewFolder>,
    },
    Finished(TelemetrySnapshot),
    Failed(String),
    AuthResult(Result<String, String>),
    AuthUrlReady(String),
    LsResult(Result<Vec<FileEntry>, String>),
}

struct FairSyncApp {
    rt: Option<Runtime>,
    settings: AppSettings,
    modals: ModalState,

    // Layout visibility toggles (Tools menu, FreeFileSync-style)
    show_config_panel: bool,
    show_overview_panel: bool,
    show_folders_panel: bool,
    show_view_filter_bar: bool,
    show_telemetry_plot: bool,
    show_logs: bool,
    show_find_bar: bool,

    // Saved job profiles
    profiles: Vec<SyncJobProfile>,
    selected_profile: Option<usize>,
    new_profile_name: String,

    // Active job configuration
    pairs: Vec<FolderPairConfig>,
    sync_mode: SyncMode,
    compare_mode: CompareMode,
    dry_run: bool,
    policy_kind: PolicyKind,
    balanced_cpu_pct: f32,
    fixed_workers: usize,
    exclude_globs: String,
    include_globs: String,
    ignore_hidden: bool,
    custom_pair_id: String,
    deletion_policy: DeletionPolicy,
    versioning_style: VersioningStyle,
    versioning_folder: String,

    // Comparison & selection state
    run_state: RunState,
    status_message: String,
    pair_plans: Vec<SyncPlan>,
    display_ops: Vec<DisplayOp>,
    overview_folders: Vec<OverviewFolder>,
    selected_overview_prefix: Option<String>,
    unchecked_ops: HashSet<(usize, String)>,
    plan_filter: PlanFilter,
    search_query: String,

    // Live telemetry
    metrics: Arc<SyncMetrics>,
    cancel_token: Option<CancellationToken>,
    event_rx: Option<Receiver<SyncEvent>>,
    msg_tx: Sender<BackendMsg>,
    msg_rx: Receiver<BackendMsg>,

    run_started_at: Option<Instant>,
    last_sample_at: Option<Instant>,
    throughput_history: VecDeque<[f64; 2]>,
    workers_history: VecDeque<[f64; 2]>,
    target_workers_history: VecDeque<[f64; 2]>,
    logs: VecDeque<String>,

    // Google Drive OAuth2 modal state
    oauth_account: String,
    oauth_client_id: String,
    oauth_client_secret: String,
    oauth_status: String,
    oauth_url: String,
    oauth_busy: bool,

    // Target browser (`ls`) modal state
    ls_target: String,
    ls_entries: Vec<FileEntry>,
    ls_status: String,
    ls_busy: bool,
}

impl FairSyncApp {
    fn new() -> Self {
        let rt = Some(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("Failed to create Tokio runtime"),
        );
        let (msg_tx, msg_rx) = unbounded();
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);

        let profiles = load_profiles();
        let settings = load_settings();
        let (oauth_client_id, oauth_client_secret) =
            match OAuthAppCredentials::load_for_gdrive() {
                Ok(Some(c)) => (c.client_id, c.client_secret),
                _ => (String::new(), String::new()),
            };

        Self {
            rt,
            settings,
            modals: ModalState::default(),
            show_config_panel: true,
            show_overview_panel: true,
            show_folders_panel: true,
            show_view_filter_bar: true,
            show_telemetry_plot: true,
            show_logs: false,
            show_find_bar: true,
            profiles,
            selected_profile: None,
            new_profile_name: "My Backup".to_string(),
            pairs: vec![FolderPairConfig::default()],
            sync_mode: SyncMode::Mirror,
            compare_mode: CompareMode::TimeAndSize,
            dry_run: false,
            policy_kind: PolicyKind::AutoMax,
            balanced_cpu_pct: 75.0,
            fixed_workers: cores,
            exclude_globs: "*.tmp, *.fairsync_tmp, *.ffs_tmp".to_string(),
            include_globs: String::new(),
            ignore_hidden: false,
            custom_pair_id: String::new(),
            deletion_policy: DeletionPolicy::Permanent,
            versioning_style: VersioningStyle::TimestampFolder,
            versioning_folder: String::new(),
            run_state: RunState::Idle,
            status_message: "Ready — configure folder pairs and press Compare (F5).".to_string(),
            pair_plans: Vec::new(),
            display_ops: Vec::new(),
            overview_folders: Vec::new(),
            selected_overview_prefix: None,
            unchecked_ops: HashSet::new(),
            plan_filter: PlanFilter::All,
            search_query: String::new(),
            metrics: SyncMetrics::new(),
            cancel_token: None,
            event_rx: None,
            msg_tx,
            msg_rx,
            run_started_at: None,
            last_sample_at: None,
            throughput_history: VecDeque::with_capacity(240),
            workers_history: VecDeque::with_capacity(240),
            target_workers_history: VecDeque::with_capacity(240),
            logs: VecDeque::with_capacity(300),
            oauth_account: "default".to_string(),
            oauth_client_id,
            oauth_client_secret,
            oauth_status: String::new(),
            oauth_url: String::new(),
            oauth_busy: false,
            ls_target: String::new(),
            ls_entries: Vec::new(),
            ls_status: String::new(),
            ls_busy: false,
        }
    }

    fn is_busy(&self) -> bool {
        matches!(self.run_state, RunState::Scanning | RunState::Syncing)
    }

    fn push_log(&mut self, msg: impl Into<String>) {
        if self.logs.len() >= 300 {
            self.logs.pop_front();
        }
        self.logs.push_back(msg.into());
    }

    fn reset_job(&mut self) {
        if self.is_busy() {
            return;
        }
        self.selected_profile = None;
        self.new_profile_name = "New Job".to_string();
        self.pairs = vec![FolderPairConfig::default()];
        self.pair_plans.clear();
        self.display_ops.clear();
        self.overview_folders.clear();
        self.selected_overview_prefix = None;
        self.unchecked_ops.clear();
        self.run_state = RunState::Idle;
        self.status_message = "New configuration created.".to_string();
    }

    fn reset_layout(&mut self) {
        self.show_config_panel = true;
        self.show_overview_panel = true;
        self.show_folders_panel = true;
        self.show_view_filter_bar = true;
        self.show_telemetry_plot = true;
        self.show_find_bar = true;
        self.show_logs = false;
    }

    fn active_profile_snapshot(&self, name: String) -> SyncJobProfile {
        SyncJobProfile {
            name,
            pairs: self.pairs.clone(),
            sync_mode: self.sync_mode,
            compare_mode: self.compare_mode,
            policy_kind: self.policy_kind,
            balanced_cpu_pct: self.balanced_cpu_pct,
            fixed_workers: self.fixed_workers,
            exclude_globs: self.exclude_globs.clone(),
            include_globs: self.include_globs.clone(),
            ignore_hidden: self.ignore_hidden,
            custom_pair_id: self.custom_pair_id.clone(),
            deletion_policy: self.deletion_policy,
            versioning_style: self.versioning_style,
            versioning_folder: self.versioning_folder.clone(),
        }
    }

    fn apply_profile(&mut self, idx: usize) {
        if let Some(p) = self.profiles.get(idx).cloned() {
            self.selected_profile = Some(idx);
            self.new_profile_name = p.name;
            self.pairs = if p.pairs.is_empty() {
                vec![FolderPairConfig::default()]
            } else {
                p.pairs
            };
            self.sync_mode = p.sync_mode;
            self.compare_mode = p.compare_mode;
            self.policy_kind = p.policy_kind;
            self.balanced_cpu_pct = p.balanced_cpu_pct;
            self.fixed_workers = p.fixed_workers;
            self.exclude_globs = p.exclude_globs;
            self.include_globs = p.include_globs;
            self.ignore_hidden = p.ignore_hidden;
            self.custom_pair_id = p.custom_pair_id;
            self.deletion_policy = p.deletion_policy;
            self.versioning_style = p.versioning_style;
            self.versioning_folder = p.versioning_folder;
            self.pair_plans.clear();
            self.display_ops.clear();
            self.overview_folders.clear();
            self.selected_overview_prefix = None;
            self.unchecked_ops.clear();
            self.run_state = RunState::Idle;
            self.status_message = format!("Loaded configuration '{}'.", self.new_profile_name);
        }
    }

    fn save_current_profile(&mut self) {
        let name = self.new_profile_name.trim().to_string();
        if name.is_empty() {
            return;
        }
        let snap = self.active_profile_snapshot(name.clone());
        if let Some(idx) = self.profiles.iter().position(|p| p.name == name) {
            self.profiles[idx] = snap;
            self.selected_profile = Some(idx);
        } else {
            self.profiles.push(snap);
            self.selected_profile = Some(self.profiles.len() - 1);
        }
        save_profiles(&self.profiles);
        self.status_message = format!("Saved configuration '{name}'.");
    }

    fn export_json(&mut self) {
        if self.pair_plans.is_empty() {
            self.status_message = "Nothing to export — run Compare first.".to_string();
            return;
        }
        if let Some(path) = rfd::FileDialog::new()
            .set_file_name("fairsync_report.json")
            .save_file()
        {
            let report = serde_json::json!({
                "telemetry": self.metrics.snapshot(),
                "plans": self.pair_plans,
            });
            match serde_json::to_string_pretty(&report)
                .map_err(|e| e.to_string())
                .and_then(|s| std::fs::write(&path, s).map_err(|e| e.to_string()))
            {
                Ok(()) => self.status_message = format!("Exported JSON to {}", path.display()),
                Err(e) => self.status_message = format!("JSON export failed: {e}"),
            }
        }
    }

    fn start_ls_scan(&mut self) {
        if self.ls_busy {
            return;
        }
        let target = self.ls_target.trim().to_string();
        if target.is_empty() {
            self.ls_status = "Enter a local path or gdrive:<folder_id>".to_string();
            return;
        }
        let filter = match self.build_filter() {
            Ok(f) => f,
            Err(e) => {
                self.ls_status = e.to_string();
                return;
            }
        };
        let ep = if let Some(rest) = target.strip_prefix("gdrive:") {
            let (acct, fid) = match rest.split_once('@') {
                Some((a, f)) => (a.to_string(), f.to_string()),
                None => (
                    "default".to_string(),
                    if rest.is_empty() {
                        "root".to_string()
                    } else {
                        rest.to_string()
                    },
                ),
            };
            EndpointConfig {
                kind: EndpointKind::GoogleDrive,
                local_path: String::new(),
                gdrive_account: acct,
                gdrive_folder_id: fid,
            }
        } else {
            EndpointConfig::local(&target)
        };

        let ignore_docs = self.settings.ignore_google_workspace_docs;
        let db_path = resolve_db_path(&self.settings.custom_db_path);
        self.ls_busy = true;
        self.ls_status = format!("Listing {target}...");
        let msg_tx = self.msg_tx.clone();
        if let Some(rt) = &self.rt {
            rt.spawn(async move {
            let db = StateDb::open(db_path).ok();
            let backend = match build_backend(&ep, db, ignore_docs).await {
                Ok(b) => b,
                Err(e) => {
                    let _ = msg_tx.send(BackendMsg::LsResult(Err(e.to_string())));
                    return;
                }
            };
            let cancel = CancellationToken::new();
            let res = backend.scan(&filter, &cancel, None).await;
            let _ = msg_tx.send(BackendMsg::LsResult(res.map_err(|e| e.to_string())));
        });
        }
    }

    fn export_ls_json(&mut self) {
        if self.ls_entries.is_empty() {
            return;
        }
        if let Some(path) = rfd::FileDialog::new()
            .set_file_name("fairsync_ls.json")
            .save_file()
            && let Ok(json) = serde_json::to_string_pretty(&self.ls_entries)
        {
            let _ = std::fs::write(&path, json);
            self.ls_status = format!("Exported JSON to {}", path.display());
        }
    }

    fn export_csv(&mut self) {
        if self.display_ops.is_empty() {
            self.status_message = "Nothing to export — run Compare first.".to_string();
            return;
        }
        if let Some(path) = rfd::FileDialog::new()
            .set_file_name("fairsync_file_list.csv")
            .save_file()
        {
            let mut out = String::from("pair_index,action,rel_path,left_size,right_size\n");
            for d in &self.display_ops {
                let l_sz = d.op.left.as_ref().map(|e| e.size).unwrap_or(0);
                let r_sz = d.op.right.as_ref().map(|e| e.size).unwrap_or(0);
                let escaped = d.op.rel_path.replace('"', "\"\"");
                out.push_str(&format!(
                    "{},{:?},\"{}\",{},{}\n",
                    d.pair_idx, d.op.action, escaped, l_sz, r_sz
                ));
            }
            match std::fs::write(&path, out) {
                Ok(()) => self.status_message = format!("Exported CSV to {}", path.display()),
                Err(e) => self.status_message = format!("Export failed: {e}"),
            }
        }
    }

    fn build_filter(&self) -> fairsync_core::Result<FilterRules> {
        let ex: Vec<&str> = self
            .exclude_globs
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        let inc: Vec<&str> = self
            .include_globs
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        FilterRules::new(&ex, &inc, self.ignore_hidden)
    }

    fn resource_policy(&self) -> ResourcePolicy {
        match self.policy_kind {
            PolicyKind::AutoMax => ResourcePolicy::AutoMax,
            PolicyKind::Balanced => ResourcePolicy::Balanced {
                max_cpu_pct: self.balanced_cpu_pct,
            },
            PolicyKind::Fixed => ResourcePolicy::Fixed(self.fixed_workers.max(1)),
        }
    }

    fn start_compare(&mut self) {
        if self.is_busy() {
            return;
        }
        let filter = match self.build_filter() {
            Ok(f) => f,
            Err(e) => {
                self.run_state = RunState::Error;
                self.status_message = e.to_string();
                return;
            }
        };

        let pairs = self.pairs.clone();
        let sync_mode = self.sync_mode;
        let compare_mode = self.compare_mode;
        let dry_run = self.dry_run;
        let policy = self.resource_policy();
        let settings = self.settings.clone();
        let custom_pair_id = self.custom_pair_id.trim().to_string();
        let deletion_policy = self.deletion_policy;
        let versioning_style = self.versioning_style;
        let versioning_folder = (!self.versioning_folder.trim().is_empty())
            .then(|| self.versioning_folder.trim().to_string());

        let (events, rx) = EventBus::channel();
        let cancel = CancellationToken::new();
        self.event_rx = Some(rx);
        self.cancel_token = Some(cancel.clone());
        self.run_state = RunState::Scanning;
        self.status_message = format!("Scanning {} folder pair(s)...", pairs.len());
        self.pair_plans.clear();
        self.display_ops.clear();
        self.overview_folders.clear();
        self.selected_overview_prefix = None;
        self.unchecked_ops.clear();
        self.push_log(format!("Compare started ({} pair(s))...", pairs.len()));

        let msg_tx = self.msg_tx.clone();
        if let Some(rt) = &self.rt {
            rt.spawn(async move {
            let db = StateDb::open(resolve_db_path(&settings.custom_db_path)).ok();
            let mut plans = Vec::with_capacity(pairs.len());
            let mut display_ops = Vec::new();

            for (idx, pair) in pairs.iter().enumerate() {
                let left = match build_backend(
                    &pair.left,
                    db.clone(),
                    settings.ignore_google_workspace_docs,
                )
                .await
                {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = msg_tx.send(BackendMsg::Failed(e.to_string()));
                        return;
                    }
                };
                let right = match build_backend(
                    &pair.right,
                    db.clone(),
                    settings.ignore_google_workspace_docs,
                )
                .await
                {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = msg_tx.send(BackendMsg::Failed(e.to_string()));
                        return;
                    }
                };
                let pair_id = if custom_pair_id.is_empty() {
                    format!("gui:{idx}:{}<->{}", left.name(), right.name())
                } else if pairs.len() == 1 {
                    custom_pair_id.clone()
                } else {
                    format!("{custom_pair_id}:{idx}")
                };
                let sync_cfg = SyncConfig {
                    pair_id,
                    mode: sync_mode,
                    compare: compare_mode,
                    mtime_tolerance_secs: settings.mtime_tolerance_secs,
                    dry_run,
                    cleanup_temp_files: settings.cleanup_temp_files,
                    deletion_policy,
                    versioning_style,
                    versioning_folder: versioning_folder.clone(),
                };
                let sched_cfg = SchedulerConfig {
                    policy,
                    small_file_threshold_bytes: settings.small_file_threshold_kib * 1024,
                    max_large_file_workers: settings.max_large_file_workers.max(1),
                    ..Default::default()
                };
                let engine = SyncEngine::new(sync_cfg, sched_cfg, filter.clone(), db.clone());
                match engine.compare(&left, &right, &events, &cancel).await {
                    Ok((_l, _r, plan)) => {
                        for op in &plan.ops {
                            display_ops.push(DisplayOp {
                                pair_idx: idx,
                                op: op.clone(),
                            });
                        }
                        plans.push(plan);
                    }
                    Err(e) => {
                        let _ = msg_tx.send(BackendMsg::Failed(e.to_string()));
                        return;
                    }
                }
            }

            let overview_folders = build_overview_tree(&display_ops);
            let _ = msg_tx.send(BackendMsg::PlanComputed {
                pair_plans: plans,
                display_ops,
                overview_folders,
            });
        });
        }
    }

    fn start_sync(&mut self) {
        if self.is_busy() || self.pair_plans.is_empty() {
            return;
        }
        let filter = match self.build_filter() {
            Ok(f) => f,
            Err(e) => {
                self.run_state = RunState::Error;
                self.status_message = e.to_string();
                return;
            }
        };

        let mut filtered_plans = self.pair_plans.clone();
        for (idx, plan) in filtered_plans.iter_mut().enumerate() {
            for op in &mut plan.ops {
                if self.unchecked_ops.contains(&(idx, op.rel_path.clone())) {
                    op.action = SyncAction::Skip;
                    op.bytes_to_transfer = 0;
                }
            }
            recompute_plan_counts(plan);
        }

        let pairs = self.pairs.clone();
        let sync_mode = self.sync_mode;
        let compare_mode = self.compare_mode;
        let dry_run = self.dry_run;
        let policy = self.resource_policy();
        let settings = self.settings.clone();
        let custom_pair_id = self.custom_pair_id.trim().to_string();
        let deletion_policy = self.deletion_policy;
        let versioning_style = self.versioning_style;
        let versioning_folder = (!self.versioning_folder.trim().is_empty())
            .then(|| self.versioning_folder.trim().to_string());

        self.metrics = SyncMetrics::new();
        let metrics = Arc::clone(&self.metrics);
        let (events, rx) = EventBus::channel();
        let cancel = CancellationToken::new();
        self.event_rx = Some(rx);
        self.cancel_token = Some(cancel.clone());
        self.run_state = RunState::Syncing;
        self.status_message = if self.dry_run {
            "Running Dry-Run...".to_string()
        } else {
            "Synchronizing...".to_string()
        };
        self.run_started_at = Some(Instant::now());
        self.last_sample_at = None;
        self.throughput_history.clear();
        self.workers_history.clear();
        self.target_workers_history.clear();
        self.push_log("Synchronization started...");

        let msg_tx = self.msg_tx.clone();
        if let Some(rt) = &self.rt {
            rt.spawn(async move {
            let db = StateDb::open(resolve_db_path(&settings.custom_db_path)).ok();
            let mut last_snap = TelemetrySnapshot::default();

            for (idx, (pair, plan)) in pairs.iter().zip(filtered_plans.iter()).enumerate() {
                let left = match build_backend(
                    &pair.left,
                    db.clone(),
                    settings.ignore_google_workspace_docs,
                )
                .await
                {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = msg_tx.send(BackendMsg::Failed(e.to_string()));
                        return;
                    }
                };
                let right = match build_backend(
                    &pair.right,
                    db.clone(),
                    settings.ignore_google_workspace_docs,
                )
                .await
                {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = msg_tx.send(BackendMsg::Failed(e.to_string()));
                        return;
                    }
                };
                let pair_id = if custom_pair_id.is_empty() {
                    format!("gui:{idx}:{}<->{}", left.name(), right.name())
                } else if pairs.len() == 1 {
                    custom_pair_id.clone()
                } else {
                    format!("{custom_pair_id}:{idx}")
                };
                let sync_cfg = SyncConfig {
                    pair_id,
                    mode: sync_mode,
                    compare: compare_mode,
                    mtime_tolerance_secs: settings.mtime_tolerance_secs,
                    dry_run,
                    cleanup_temp_files: settings.cleanup_temp_files,
                    deletion_policy,
                    versioning_style,
                    versioning_folder: versioning_folder.clone(),
                };
                let sched_cfg = SchedulerConfig {
                    policy,
                    small_file_threshold_bytes: settings.small_file_threshold_kib * 1024,
                    max_large_file_workers: settings.max_large_file_workers.max(1),
                    ..Default::default()
                };
                let engine = SyncEngine::new(sync_cfg, sched_cfg, filter.clone(), db.clone());
                match engine
                    .execute(
                        left,
                        right,
                        plan,
                        Arc::clone(&metrics),
                        events.clone(),
                        cancel.clone(),
                    )
                    .await
                {
                    Ok(snap) => last_snap = snap,
                    Err(e) => {
                        let _ = msg_tx.send(BackendMsg::Failed(e.to_string()));
                        return;
                    }
                }
            }
            let _ = msg_tx.send(BackendMsg::Finished(last_snap));
        });
        }
    }

    fn start_oauth_flow(&mut self) {
        if self.oauth_busy {
            return;
        }
        let cid = self.oauth_client_id.trim().to_string();
        let csec = self.oauth_client_secret.trim().to_string();
        let acc = if self.oauth_account.trim().is_empty() {
            "default".to_string()
        } else {
            self.oauth_account.trim().to_string()
        };
        if cid.is_empty() || csec.is_empty() {
            self.oauth_status = "Please enter both Client ID and Client Secret.".to_string();
            return;
        }

        let creds = OAuthAppCredentials {
            client_id: cid,
            client_secret: csec,
        };
        if let Err(e) = creds.save_to_config_env() {
            self.oauth_status = format!("Failed to save credentials: {e}");
            return;
        }

        self.oauth_busy = true;
        self.oauth_status = "Waiting for browser authorization on localhost...".to_string();
        self.oauth_url.clear();
        let msg_tx = self.msg_tx.clone();
        if let Some(rt) = &self.rt {
            rt.spawn(async move {
            let tx_url = msg_tx.clone();
            let res = authorize_google_drive_desktop(&acc, &creds, move |url| {
                let _ = tx_url.send(BackendMsg::AuthUrlReady(url.to_string()));
            })
            .await;
            match res {
                Ok(_) => {
                    let _ = msg_tx.send(BackendMsg::AuthResult(Ok(format!(
                        "Authorized Google Drive account '{acc}' successfully!"
                    ))));
                }
                Err(e) => {
                    let _ = msg_tx.send(BackendMsg::AuthResult(Err(e.to_string())));
                }
            }
        });
        }
    }

    fn stop_active(&mut self) {
        if let Some(cancel) = &self.cancel_token {
            cancel.cancel();
            self.run_state = RunState::Cancelled;
            self.status_message = "Cancelling active workers...".to_string();
            self.push_log("Cancellation requested by user.");
        }
    }

    fn handle_shortcuts(&mut self, ctx: &egui::Context) {
        let mut f4 = false;
        let mut f5 = false;
        let mut f6 = false;
        let mut f7 = false;
        let mut f8 = false;
        let mut f9 = false;
        let mut ctrl_n = false;
        let mut ctrl_s = false;
        let mut ctrl_f = false;
        let mut ctrl_comma = false;

        ctx.input(|i| {
            f4 = i.key_pressed(egui::Key::F4);
            f5 = i.key_pressed(egui::Key::F5);
            f6 = i.key_pressed(egui::Key::F6);
            f7 = i.key_pressed(egui::Key::F7);
            f8 = i.key_pressed(egui::Key::F8);
            f9 = i.key_pressed(egui::Key::F9);
            ctrl_n = i.modifiers.ctrl && i.key_pressed(egui::Key::N);
            ctrl_s = i.modifiers.ctrl && i.key_pressed(egui::Key::S);
            ctrl_f = i.modifiers.ctrl && i.key_pressed(egui::Key::F);
            ctrl_comma = i.modifiers.ctrl && i.key_pressed(egui::Key::Comma);
        });

        if f4 {
            self.show_logs = !self.show_logs;
        }
        if f5 {
            self.start_compare();
        }
        if f6 {
            self.modals.show_cmp_settings = !self.modals.show_cmp_settings;
        }
        if f7 {
            self.modals.show_filter_settings = !self.modals.show_filter_settings;
        }
        if f8 {
            self.modals.show_sync_settings = !self.modals.show_sync_settings;
        }
        if f9 {
            self.start_sync();
        }
        if ctrl_n {
            self.reset_job();
        }
        if ctrl_s {
            self.save_current_profile();
        }
        if ctrl_f {
            self.show_find_bar = true;
        }
        if ctrl_comma {
            self.modals.show_preferences = !self.modals.show_preferences;
        }
    }

    fn poll_backend(&mut self) {
        while let Ok(msg) = self.msg_rx.try_recv() {
            match msg {
                BackendMsg::PlanComputed {
                    pair_plans,
                    display_ops,
                    overview_folders,
                } => {
                    let copy_n: usize = pair_plans
                        .iter()
                        .map(|p| p.copy_to_right_count + p.copy_to_left_count)
                        .sum();
                    let bytes_n: u64 = pair_plans.iter().map(|p| p.total_bytes_to_transfer).sum();
                    let del_n: usize = pair_plans
                        .iter()
                        .map(|p| p.delete_right_count + p.delete_left_count)
                        .sum();
                    let conf_n: usize = pair_plans.iter().map(|p| p.conflict_count).sum();

                    self.status_message = format!(
                        "Plan ready: {copy_n} to copy ({}), {del_n} to delete, {conf_n} conflicts",
                        format_bytes(bytes_n)
                    );
                    self.push_log(self.status_message.clone());
                    self.pair_plans = pair_plans;
                    self.display_ops = display_ops;
                    self.overview_folders = overview_folders;
                    self.run_state = RunState::PlanReady;
                }
                BackendMsg::Finished(snap) => {
                    self.status_message = format!(
                        "Done: {} files transferred ({}), {} failed",
                        snap.files_completed,
                        format_bytes(snap.bytes_transferred),
                        snap.files_failed
                    );
                    self.push_log(self.status_message.clone());
                    self.run_state = RunState::Finished;
                }
                BackendMsg::Failed(err) => {
                    self.status_message = format!("Error: {err}");
                    self.push_log(format!("[ERROR] {err}"));
                    self.run_state = if err.contains("cancelled") {
                        RunState::Cancelled
                    } else {
                        RunState::Error
                    };
                }
                BackendMsg::AuthUrlReady(url) => {
                    self.oauth_url = url;
                }
                BackendMsg::AuthResult(res) => {
                    self.oauth_busy = false;
                    match res {
                        Ok(msg) => {
                            self.oauth_status = msg.clone();
                            self.push_log(msg);
                        }
                        Err(e) => {
                            self.oauth_status = format!("Auth error: {e}");
                            self.push_log(format!("[AUTH ERROR] {e}"));
                        }
                    }
                }
                BackendMsg::LsResult(res) => {
                    self.ls_busy = false;
                    match res {
                        Ok(entries) => {
                            self.ls_status = format!("Listed {} entries.", entries.len());
                            self.ls_entries = entries;
                        }
                        Err(e) => {
                            self.ls_status = format!("List error: {e}");
                        }
                    }
                }
            }
        }

        if let Some(rx) = &self.event_rx {
            let mut buffered = Vec::new();
            while let Ok(ev) = rx.try_recv() {
                buffered.push(ev);
            }
            for ev in buffered {
                match ev {
                    SyncEvent::ScanFinished { side, total_items } => {
                        self.push_log(format!("Scanned {side}: {total_items} items"));
                    }
                    SyncEvent::WorkerPoolAdjusted {
                        previous,
                        new_target,
                        reason,
                    } => {
                        self.push_log(format!(
                            "Workers adjusted: {previous} -> {new_target} ({reason})"
                        ));
                    }
                    SyncEvent::ItemError { rel_path, error } => {
                        self.push_log(format!("[ITEM ERROR] {rel_path}: {error}"));
                    }
                    _ => {}
                }
            }
        }

        if self.run_state == RunState::Syncing {
            let now = Instant::now();
            let should_sample = self
                .last_sample_at
                .is_none_or(|t| now.duration_since(t) >= Duration::from_millis(200));
            if should_sample {
                self.last_sample_at = Some(now);
                let t = self
                    .run_started_at
                    .map(|s| now.duration_since(s).as_secs_f64())
                    .unwrap_or(0.0);
                let snap = self.metrics.snapshot();
                let mbps = snap.throughput_bps as f64 / (1024.0 * 1024.0);
                if self.throughput_history.len() >= 240 {
                    self.throughput_history.pop_front();
                    self.workers_history.pop_front();
                    self.target_workers_history.pop_front();
                }
                self.throughput_history.push_back([t, mbps]);
                self.workers_history
                    .push_back([t, snap.active_workers as f64]);
                self.target_workers_history
                    .push_back([t, snap.target_workers as f64]);
            }
        }
    }
}

impl Drop for FairSyncApp {
    fn drop(&mut self) {
        if let Some(cancel) = &self.cancel_token {
            cancel.cancel();
        }
        if let Some(rt) = self.rt.take() {
            rt.shutdown_background();
        }
    }
}

impl eframe::App for FairSyncApp {
    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        if let Some(cancel) = &self.cancel_token {
            cancel.cancel();
        }
        save_settings(&self.settings);
        if let Some(rt) = self.rt.take() {
            rt.shutdown_background();
        }
        std::process::exit(0);
    }

    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if ctx.input(|i| i.viewport().close_requested()) {
            if let Some(cancel) = &self.cancel_token {
                cancel.cancel();
            }
            save_settings(&self.settings);
            if let Some(rt) = self.rt.take() {
                rt.shutdown_background();
            }
            std::process::exit(0);
        }
        self.poll_backend();
        self.handle_shortcuts(ctx);
        if self.is_busy() || self.oauth_busy || self.ls_busy {
            ctx.request_repaint_after(Duration::from_millis(100));
        }

        // Top Menu Bar (File | Actions | Tools | Help — FreeFileSync-style)
        egui::TopBottomPanel::top("menu_bar").show(ctx, |ui| {
            egui::menu::bar(ui, |ui| {
                ui.menu_button("File", |ui| {
                    if ui.button("New  (Ctrl+N)").clicked() {
                        self.reset_job();
                        ui.close_menu();
                    }
                    if ui.button("Save  (Ctrl+S)").clicked() {
                        self.save_current_profile();
                        ui.close_menu();
                    }
                    ui.separator();
                    if ui.button("Exit").clicked() {
                        if let Some(cancel) = &self.cancel_token {
                            cancel.cancel();
                        }
                        save_settings(&self.settings);
                        if let Some(rt) = self.rt.take() {
                            rt.shutdown_background();
                        }
                        std::process::exit(0);
                    }
                });

                ui.menu_button("Actions", |ui| {
                    if ui.button("Show Log  (F4)").clicked() {
                        self.show_logs = !self.show_logs;
                        ui.close_menu();
                    }
                    ui.separator();
                    if ui.add_enabled(!self.is_busy(), egui::Button::new("Compare  (F5)")).clicked() {
                        self.start_compare();
                        ui.close_menu();
                    }
                    ui.separator();
                    if ui.button("Comparison Settings  (F6)").clicked() {
                        self.modals.show_cmp_settings = true;
                        ui.close_menu();
                    }
                    if ui.button("Filter Settings  (F7)").clicked() {
                        self.modals.show_filter_settings = true;
                        ui.close_menu();
                    }
                    if ui.button("Synchronization Settings  (F8)").clicked() {
                        self.modals.show_sync_settings = true;
                        ui.close_menu();
                    }
                    ui.separator();
                    if ui
                        .add_enabled(!self.is_busy() && !self.pair_plans.is_empty(), egui::Button::new("Synchronize  (F9)"))
                        .clicked()
                    {
                        self.start_sync();
                        ui.close_menu();
                    }
                });

                ui.menu_button("Tools", |ui| {
                    if ui.button("Preferences...  (Ctrl+,)").clicked() {
                        self.modals.show_preferences = true;
                        ui.close_menu();
                    }
                    if ui.button("Google Drive OAuth2...").clicked() {
                        self.modals.show_oauth = true;
                        ui.close_menu();
                    }
                    if ui.button("Target Browser (ls)...").clicked() {
                        self.modals.show_ls = true;
                        ui.close_menu();
                    }
                    ui.separator();
                    if ui.button("Find...  (Ctrl+F)").clicked() {
                        self.show_find_bar = !self.show_find_bar;
                        ui.close_menu();
                    }
                    if ui.button("Export File List (CSV)...").clicked() {
                        self.export_csv();
                        ui.close_menu();
                    }
                    if ui.button("Export Plan & Telemetry (JSON)...").clicked() {
                        self.export_json();
                        ui.close_menu();
                    }
                    ui.separator();
                    ui.checkbox(&mut self.show_config_panel, "Show Configurations");
                    ui.checkbox(&mut self.show_overview_panel, "Show Overview Tree");
                    ui.checkbox(&mut self.show_folders_panel, "Show Folder Pairs");
                    ui.checkbox(&mut self.show_view_filter_bar, "Show View Filter");
                    ui.checkbox(&mut self.show_telemetry_plot, "Show Adaptive Graph");
                    if ui.button("Reset Layout").clicked() {
                        self.reset_layout();
                        ui.close_menu();
                    }
                });

                ui.menu_button("Help", |ui| {
                    if ui.button("About FairSync").clicked() {
                        self.modals.show_about = true;
                        ui.close_menu();
                    }
                });
            });
        });

        // Left Sidebar: Configurations + Overview Tree (FreeFileSync-style)
        if self.show_config_panel || self.show_overview_panel {
            egui::SidePanel::left("left_sidebar")
                .resizable(true)
                .default_width(230.0)
                .min_width(180.0)
                .show(ctx, |ui| {
                    if self.show_config_panel {
                        ui.heading("Configurations");
                        ui.horizontal(|ui| {
                            ui.add(
                                egui::TextEdit::singleline(&mut self.new_profile_name)
                                    .hint_text("Job name...")
                                    .desired_width(130.0),
                            );
                            if ui.button("Save").clicked() {
                                self.save_current_profile();
                            }
                        });
                        ui.add_space(4.0);
                        let mut load_idx = None;
                        let mut del_idx = None;
                        egui::ScrollArea::vertical()
                            .id_salt("cfg_scroll")
                            .max_height(if self.show_overview_panel { 190.0 } else { 520.0 })
                            .show(ui, |ui| {
                                for (idx, prof) in self.profiles.iter().enumerate() {
                                    let selected = self.selected_profile == Some(idx);
                                    ui.horizontal(|ui| {
                                        if ui
                                            .selectable_label(selected, format!("📁 {}", prof.name))
                                            .clicked()
                                        {
                                            load_idx = Some(idx);
                                        }
                                        ui.with_layout(
                                            egui::Layout::right_to_left(egui::Align::Center),
                                            |ui| {
                                                if ui.small_button("×").clicked() {
                                                    del_idx = Some(idx);
                                                }
                                            },
                                        );
                                    });
                                }
                                if self.profiles.is_empty() {
                                    ui.label(
                                        egui::RichText::new("No saved configurations.")
                                            .weak()
                                            .small(),
                                    );
                                }
                            });
                        if let Some(idx) = load_idx {
                            self.apply_profile(idx);
                        }
                        if let Some(idx) = del_idx {
                            self.profiles.remove(idx);
                            if self.selected_profile == Some(idx) {
                                self.selected_profile = None;
                            }
                            save_profiles(&self.profiles);
                        }
                    }

                    if self.show_config_panel && self.show_overview_panel {
                        ui.separator();
                    }

                    if self.show_overview_panel {
                        ui.horizontal(|ui| {
                            ui.heading("Overview");
                            if self.selected_overview_prefix.is_some()
                                && ui.small_button("All").clicked()
                            {
                                self.selected_overview_prefix = None;
                            }
                        });
                        egui::ScrollArea::vertical()
                            .id_salt("overview_scroll")
                            .show(ui, |ui| {
                                let is_root = self.selected_overview_prefix.is_none();
                                if ui
                                    .selectable_label(
                                        is_root,
                                        format!("📂 <All Folders> ({})", self.display_ops.len()),
                                    )
                                    .clicked()
                                {
                                    self.selected_overview_prefix = None;
                                }
                                for f in &self.overview_folders {
                                    let active =
                                        self.selected_overview_prefix.as_deref() == Some(&f.path);
                                    let label = format!(
                                        "📁 {} ({} · {})",
                                        f.path,
                                        f.items,
                                        format_bytes(f.bytes)
                                    );
                                    if ui.selectable_label(active, label).clicked() {
                                        self.selected_overview_prefix = Some(f.path.clone());
                                    }
                                }
                            });
                    }
                });
        }

        // Top Action Header + Folder Pairs
        egui::TopBottomPanel::top("top_action_bar")
            .frame(egui::Frame::side_top_panel(&ctx.style()).inner_margin(10.0))
            .show(ctx, |ui| {
                ui.horizontal_wrapped(|ui| {
                    let busy = self.is_busy();

                    let compare_btn = egui::Button::new(
                        egui::RichText::new("🔍 Compare (F5)").strong().size(15.0),
                    )
                    .fill(egui::Color32::from_rgb(38, 99, 200));
                    if ui.add_enabled(!busy, compare_btn).clicked() {
                        self.start_compare();
                    }

                    if ui
                        .button(format!("⚖ F6: {:?}", self.compare_mode))
                        .on_hover_text("Comparison Settings (F6)")
                        .clicked()
                    {
                        self.modals.show_cmp_settings = true;
                    }
                    if ui
                        .button("🔍 F7: Filter")
                        .on_hover_text("Filter Settings (F7)")
                        .clicked()
                    {
                        self.modals.show_filter_settings = true;
                    }
                    let mode_badge = if self.deletion_policy == DeletionPolicy::Versioning {
                        format!("🔄 F8: {:?} + Versioning", self.sync_mode)
                    } else {
                        format!("🔄 F8: {:?}", self.sync_mode)
                    };
                    if ui
                        .button(mode_badge)
                        .on_hover_text("Synchronization & Deletion/Versioning Settings (F8)")
                        .clicked()
                    {
                        self.modals.show_sync_settings = true;
                    }

                    let can_sync = !busy && !self.pair_plans.is_empty();
                    let sync_btn = egui::Button::new(
                        egui::RichText::new("⚡ Synchronize (F9)").strong().size(15.0),
                    )
                    .fill(egui::Color32::from_rgb(34, 139, 84));
                    if ui.add_enabled(can_sync, sync_btn).clicked() {
                        self.start_sync();
                    }

                    if ui.add_enabled(busy, egui::Button::new("⏹ Stop")).clicked() {
                        self.stop_active();
                    }
                    ui.checkbox(&mut self.dry_run, "Dry Run");

                    ui.separator();
                    let workers_lbl = match self.policy_kind {
                        PolicyKind::AutoMax => "Workers: Auto (Max)".to_string(),
                        PolicyKind::Balanced => format!("Workers: {:.0}% CPU", self.balanced_cpu_pct),
                        PolicyKind::Fixed => format!("Workers: {}", self.fixed_workers),
                    };
                    if ui.button(workers_lbl).clicked() {
                        self.modals.show_sync_settings = true;
                    }
                    if ui.button("🔑 Drive Auth").clicked() {
                        self.modals.show_oauth = true;
                    }
                    if ui.button("⚙ Settings").clicked() {
                        self.modals.show_preferences = true;
                    }
                    let theme_lbl = if self.settings.dark_mode {
                        "☀ Light"
                    } else {
                        "🌙 Dark"
                    };
                    if ui.button(theme_lbl).clicked() {
                        self.settings.dark_mode = !self.settings.dark_mode;
                        configure_style(ctx, self.settings.dark_mode);
                        save_settings(&self.settings);
                    }
                });

                if self.show_folders_panel {
                    ui.add_space(6.0);
                    let not_busy = !self.is_busy();
                    let mut remove_pair_idx = None;
                    let pair_count = self.pairs.len();

                    egui::ScrollArea::vertical()
                        .id_salt("pairs_scroll")
                        .max_height(145.0)
                        .show(ui, |ui| {
                            for (idx, pair) in self.pairs.iter_mut().enumerate() {
                                ui.horizontal(|ui| {
                                    ui.allocate_ui_with_layout(
                                        egui::vec2((ui.available_width() - 95.0) / 2.0, 56.0),
                                        egui::Layout::top_down(egui::Align::LEFT),
                                        |ui| {
                                            render_endpoint_card(
                                                ui,
                                                &format!("Left #{}", idx + 1),
                                                &mut pair.left,
                                                not_busy,
                                            );
                                        },
                                    );

                                    ui.vertical(|ui| {
                                        ui.add_space(16.0);
                                        if ui
                                            .add_enabled(not_busy, egui::Button::new("⇄"))
                                            .on_hover_text("Swap Left and Right")
                                            .clicked()
                                        {
                                            std::mem::swap(&mut pair.left, &mut pair.right);
                                        }
                                        if pair_count > 1
                                            && ui
                                                .add_enabled(not_busy, egui::Button::new("×"))
                                                .on_hover_text("Remove folder pair")
                                                .clicked()
                                        {
                                            remove_pair_idx = Some(idx);
                                        }
                                    });

                                    ui.allocate_ui_with_layout(
                                        egui::vec2(ui.available_width(), 56.0),
                                        egui::Layout::top_down(egui::Align::LEFT),
                                        |ui| {
                                            render_endpoint_card(
                                                ui,
                                                &format!("Right #{}", idx + 1),
                                                &mut pair.right,
                                                not_busy,
                                            );
                                        },
                                    );
                                });
                            }
                        });

                    if let Some(idx) = remove_pair_idx {
                        self.pairs.remove(idx);
                    }

                    ui.horizontal(|ui| {
                        if ui
                            .add_enabled(not_busy, egui::Button::new("+ Add Folder Pair"))
                            .clicked()
                        {
                            self.pairs.push(FolderPairConfig::default());
                        }
                    });
                }
            });

        // Bottom Status + F4 Activity Log
        egui::TopBottomPanel::bottom("status_bar").show(ctx, |ui| {
            if self.show_logs {
                ui.horizontal(|ui| {
                    ui.label(egui::RichText::new("Activity Log (F4)").strong());
                    if ui.small_button("Clear").clicked() {
                        self.logs.clear();
                    }
                });
                egui::ScrollArea::vertical()
                    .id_salt("log_scroll")
                    .max_height(125.0)
                    .stick_to_bottom(true)
                    .show(ui, |ui| {
                        for line in &self.logs {
                            ui.monospace(line);
                        }
                    });
                ui.separator();
            }
            ui.horizontal(|ui| {
                let state_color = match self.run_state {
                    RunState::Idle => egui::Color32::GRAY,
                    RunState::Scanning | RunState::Syncing => egui::Color32::LIGHT_BLUE,
                    RunState::PlanReady | RunState::Finished => egui::Color32::LIGHT_GREEN,
                    RunState::Cancelled => egui::Color32::YELLOW,
                    RunState::Error => egui::Color32::LIGHT_RED,
                };
                ui.colored_label(state_color, format!("[{:?}]", self.run_state));
                ui.label(&self.status_message);
            });
        });

        // Center Workspace: Telemetry + Real-time Graph + View Filter + Dual-Side Grid
        egui::CentralPanel::default().show(ctx, |ui| {
            let snap = self.metrics.snapshot();
            render_telemetry_bar(ui, &snap);

            if self.show_telemetry_plot && !self.throughput_history.is_empty() {
                ui.add_space(6.0);
                render_realtime_plot(
                    ui,
                    &self.throughput_history,
                    &self.workers_history,
                    &self.target_workers_history,
                );
            }

            ui.add_space(6.0);
            let can_toggle = !self.is_busy();
            render_dual_comparison_grid(
                ui,
                &mut self.display_ops,
                &self.pair_plans,
                &mut self.unchecked_ops,
                &mut self.plan_filter,
                &mut self.search_query,
                self.selected_overview_prefix.as_deref(),
                self.show_view_filter_bar,
                self.show_find_bar,
                can_toggle,
            );
        });

        // Modals
        render_cmp_settings_modal(
            ctx,
            &mut self.modals.show_cmp_settings,
            &mut self.compare_mode,
            &mut self.settings,
            &save_settings,
        );
        render_filter_settings_modal(
            ctx,
            &mut self.modals.show_filter_settings,
            &mut self.exclude_globs,
            &mut self.include_globs,
            &mut self.ignore_hidden,
        );
        render_sync_settings_modal(
            ctx,
            &mut self.modals.show_sync_settings,
            &mut self.sync_mode,
            &mut self.policy_kind,
            &mut self.balanced_cpu_pct,
            &mut self.fixed_workers,
            &mut self.custom_pair_id,
            &mut self.deletion_policy,
            &mut self.versioning_style,
            &mut self.versioning_folder,
            &mut self.settings,
            &save_settings,
        );
        render_preferences_modal(
            ctx,
            &mut self.modals.show_preferences,
            &mut self.settings,
            &|dark| configure_style(ctx, dark),
            &save_settings,
        );
        let mut trigger_oauth = false;
        render_oauth_modal(
            ctx,
            &mut self.modals.show_oauth,
            &mut self.oauth_account,
            &mut self.oauth_client_id,
            &mut self.oauth_client_secret,
            &self.oauth_url,
            &self.oauth_status,
            self.oauth_busy,
            &mut || trigger_oauth = true,
        );
        if trigger_oauth {
            self.start_oauth_flow();
        }
        let mut trigger_ls_scan = false;
        let mut trigger_ls_export = false;
        render_ls_modal(
            ctx,
            &mut self.modals.show_ls,
            &mut self.ls_target,
            &self.ls_entries,
            &self.ls_status,
            self.ls_busy,
            &mut || trigger_ls_scan = true,
            &mut || trigger_ls_export = true,
        );
        if trigger_ls_scan {
            self.start_ls_scan();
        }
        if trigger_ls_export {
            self.export_ls_json();
        }
        render_about_modal(ctx, &mut self.modals.show_about);
    }
}

fn render_endpoint_card(
    ui: &mut egui::Ui,
    title: &str,
    ep: &mut EndpointConfig,
    enabled: bool,
) {
    egui::Frame::group(ui.style()).show(ui, |ui| {
        if !enabled {
            ui.disable();
        }
        ui.horizontal(|ui| {
            ui.label(egui::RichText::new(title).strong());
            ui.selectable_value(&mut ep.kind, EndpointKind::Local, "Local");
            ui.selectable_value(&mut ep.kind, EndpointKind::GoogleDrive, "Google Drive");
        });
        ui.horizontal(|ui| match ep.kind {
            EndpointKind::Local => {
                ui.add(
                    egui::TextEdit::singleline(&mut ep.local_path)
                        .hint_text("/path/to/folder")
                        .desired_width((ui.available_width() - 82.0).max(80.0)),
                );
                if ui.button("Browse...").clicked()
                    && let Some(folder) = rfd::FileDialog::new().pick_folder()
                {
                    ep.local_path = folder.display().to_string();
                }
            }
            EndpointKind::GoogleDrive => {
                ui.label("Acct:");
                ui.add(egui::TextEdit::singleline(&mut ep.gdrive_account).desired_width(75.0));
                ui.label("Folder ID:");
                ui.add(
                    egui::TextEdit::singleline(&mut ep.gdrive_folder_id)
                        .hint_text("root")
                        .desired_width((ui.available_width() - 60.0).max(70.0)),
                );
            }
        });
    });
}

fn render_telemetry_bar(ui: &mut egui::Ui, snap: &TelemetrySnapshot) {
    ui.columns(4, |cols| {
        egui::Frame::group(cols[0].style()).show(&mut cols[0], |ui| {
            ui.label("Active Workers");
            ui.heading(format!(
                "{} / {} (max {})",
                snap.active_workers, snap.target_workers, snap.max_workers
            ));
        });
        egui::Frame::group(cols[1].style()).show(&mut cols[1], |ui| {
            ui.label("Throughput");
            ui.heading(format!("{}/s", format_bytes(snap.throughput_bps)));
        });
        egui::Frame::group(cols[2].style()).show(&mut cols[2], |ui| {
            ui.label("Transferred");
            ui.heading(format!(
                "{} / {}",
                format_bytes(snap.bytes_transferred),
                format_bytes(snap.total_bytes_planned)
            ));
        });
        egui::Frame::group(cols[3].style()).show(&mut cols[3], |ui| {
            ui.label("CPU / Files");
            ui.heading(format!(
                "{:.0}% | {}/{}",
                snap.cpu_usage_pct, snap.files_completed, snap.total_files_planned
            ));
        });
    });

    if snap.total_bytes_planned > 0 {
        let frac = (snap.bytes_transferred as f32 / snap.total_bytes_planned as f32).clamp(0.0, 1.0);
        ui.add(egui::ProgressBar::new(frac).show_percentage());
    }
}

fn render_realtime_plot(
    ui: &mut egui::Ui,
    throughput: &VecDeque<[f64; 2]>,
    workers: &VecDeque<[f64; 2]>,
    target_workers: &VecDeque<[f64; 2]>,
) {
    Plot::new("adaptive_telemetry_plot")
        .height(125.0)
        .legend(egui_plot::Legend::default())
        .show(ui, |plot_ui| {
            let tp_pts: PlotPoints = throughput.iter().copied().collect();
            let wk_pts: PlotPoints = workers.iter().copied().collect();
            let tg_pts: PlotPoints = target_workers.iter().copied().collect();

            plot_ui.line(Line::new(tp_pts).name("Throughput (MiB/s)"));
            plot_ui.line(Line::new(wk_pts).name("Active Workers"));
            plot_ui.line(Line::new(tg_pts).name("Target Workers"));
        });
}

#[allow(clippy::too_many_arguments)]
fn render_dual_comparison_grid(
    ui: &mut egui::Ui,
    display_ops: &mut [DisplayOp],
    pair_plans: &[SyncPlan],
    unchecked_ops: &mut HashSet<(usize, String)>,
    filter: &mut PlanFilter,
    search: &mut String,
    overview_prefix: Option<&str>,
    show_view_filter: bool,
    show_find: bool,
    can_toggle: bool,
) {
    if show_view_filter || show_find {
        let total_all = display_ops.len();
        let copy_r: usize = pair_plans.iter().map(|p| p.copy_to_right_count).sum();
        let copy_l: usize = pair_plans.iter().map(|p| p.copy_to_left_count).sum();
        let dels: usize = pair_plans
            .iter()
            .map(|p| p.delete_right_count + p.delete_left_count)
            .sum();
        let confs: usize = pair_plans.iter().map(|p| p.conflict_count).sum();
        let unch: usize = pair_plans.iter().map(|p| p.unchanged_count).sum();

        ui.horizontal_wrapped(|ui| {
            if show_view_filter {
                ui.selectable_value(filter, PlanFilter::All, format!("All ({total_all})"));
                ui.selectable_value(filter, PlanFilter::CopyRight, format!("➡ Copy R ({copy_r})"));
                ui.selectable_value(filter, PlanFilter::CopyLeft, format!("⬅ Copy L ({copy_l})"));
                ui.selectable_value(filter, PlanFilter::Deletes, format!("🗑 Delete ({dels})"));
                ui.selectable_value(filter, PlanFilter::Conflicts, format!("⚠ Conflicts ({confs})"));
                ui.selectable_value(filter, PlanFilter::Unchanged, format!("= Equal ({unch})"));
            }
            if show_find {
                ui.separator();
                ui.label("Find:");
                ui.add(
                    egui::TextEdit::singleline(search)
                        .hint_text("search path...")
                        .desired_width(150.0),
                );
            }
            if can_toggle && !display_ops.is_empty() {
                if ui.small_button("Select All").clicked() {
                    unchecked_ops.clear();
                }
                if ui.small_button("Deselect All").clicked() {
                    for d in display_ops.iter() {
                        unchecked_ops.insert((d.pair_idx, d.op.rel_path.clone()));
                    }
                }
            }
        });
    }

    if display_ops.is_empty() {
        ui.centered_and_justified(|ui| {
            ui.label("No comparison results yet. Choose folders above and press 🔍 Compare (F5).");
        });
        return;
    }

    let q = search.trim().to_ascii_lowercase();
    let visible_indices: Vec<usize> = display_ops
        .iter()
        .enumerate()
        .filter(|(_, d)| match filter {
            PlanFilter::All => true,
            PlanFilter::CopyRight => matches!(
                d.op.action,
                SyncAction::CopyToRight | SyncAction::CreateDirRight
            ),
            PlanFilter::CopyLeft => matches!(
                d.op.action,
                SyncAction::CopyToLeft | SyncAction::CreateDirLeft
            ),
            PlanFilter::Deletes => {
                matches!(d.op.action, SyncAction::DeleteRight | SyncAction::DeleteLeft)
            }
            PlanFilter::Conflicts => d.op.action == SyncAction::Conflict,
            PlanFilter::Unchanged => d.op.action == SyncAction::Skip,
        })
        .filter(|(_, d)| {
            overview_prefix.is_none_or(|pref| {
                d.op.rel_path == pref || d.op.rel_path.starts_with(&format!("{pref}/"))
            })
        })
        .filter(|(_, d)| q.is_empty() || d.op.rel_path.to_ascii_lowercase().contains(&q))
        .map(|(i, _)| i)
        .collect();

    let mut override_action: Option<(usize, SyncAction)> = None;

    TableBuilder::new(ui)
        .striped(true)
        .resizable(true)
        .column(Column::initial(28.0).at_least(26.0))
        .column(Column::remainder().at_least(180.0))
        .column(Column::initial(85.0).at_least(65.0))
        .column(Column::initial(125.0).at_least(100.0))
        .column(Column::remainder().at_least(180.0))
        .column(Column::initial(85.0).at_least(65.0))
        .header(24.0, |mut header| {
            header.col(|ui| {
                ui.strong("✓");
            });
            header.col(|ui| {
                ui.strong("Left Item");
            });
            header.col(|ui| {
                ui.strong("Size");
            });
            header.col(|ui| {
                ui.strong("Action");
            });
            header.col(|ui| {
                ui.strong("Right Item");
            });
            header.col(|ui| {
                ui.strong("Size");
            });
        })
        .body(|body| {
            body.rows(21.0, visible_indices.len(), |mut row| {
                let idx = visible_indices[row.index()];
                let d = &display_ops[idx];
                let op = &d.op;
                let key = (d.pair_idx, op.rel_path.clone());
                let mut checked = !unchecked_ops.contains(&key);

                row.col(|ui| {
                    if op.action != SyncAction::Skip
                        && ui
                            .add_enabled(can_toggle, egui::Checkbox::without_text(&mut checked))
                            .changed()
                    {
                        if checked {
                            unchecked_ops.remove(&key);
                        } else {
                            unchecked_ops.insert(key);
                        }
                    }
                });

                row.col(|ui| {
                    if op.left.is_some() {
                        ui.label(&op.rel_path);
                    } else {
                        ui.label(egui::RichText::new("—").weak());
                    }
                });
                row.col(|ui| {
                    if let Some(l) = &op.left {
                        ui.label(format_bytes(l.size));
                    }
                });

                row.col(|ui| {
                    let (label, color) = match op.action {
                        SyncAction::CopyToRight => ("➡ Copy", egui::Color32::LIGHT_BLUE),
                        SyncAction::CopyToLeft => ("⬅ Copy", egui::Color32::LIGHT_GREEN),
                        SyncAction::CreateDirRight => ("📁➡ Mkdir", egui::Color32::from_rgb(130, 190, 255)),
                        SyncAction::CreateDirLeft => ("⬅📁 Mkdir", egui::Color32::from_rgb(130, 230, 150)),
                        SyncAction::DeleteRight => ("🗑 Del R", egui::Color32::LIGHT_RED),
                        SyncAction::DeleteLeft => ("🗑 Del L", egui::Color32::LIGHT_RED),
                        SyncAction::Conflict => ("⚠ Conflict", egui::Color32::YELLOW),
                        SyncAction::Skip => ("=", egui::Color32::GRAY),
                    };
                    let resp = ui.colored_label(color, label);
                    if can_toggle {
                        resp.context_menu(|ui| {
                            if op.left.is_some() && ui.button("➡ Copy Left -> Right").clicked() {
                                override_action = Some((idx, SyncAction::CopyToRight));
                                ui.close_menu();
                            }
                            if op.right.is_some() && ui.button("⬅ Copy Right -> Left").clicked() {
                                override_action = Some((idx, SyncAction::CopyToLeft));
                                ui.close_menu();
                            }
                            if ui.button("= Do Nothing (Skip)").clicked() {
                                override_action = Some((idx, SyncAction::Skip));
                                ui.close_menu();
                            }
                        });
                    }
                });

                row.col(|ui| {
                    if op.right.is_some() {
                        ui.label(&op.rel_path);
                    } else {
                        ui.label(egui::RichText::new("—").weak());
                    }
                });
                row.col(|ui| {
                    if let Some(r) = &op.right {
                        ui.label(format_bytes(r.size));
                    }
                });
            });
        });

    if let Some((idx, new_action)) = override_action {
        display_ops[idx].op.action = new_action;
    }
}

fn build_overview_tree(display_ops: &[DisplayOp]) -> Vec<OverviewFolder> {
    let mut map: BTreeMap<String, (usize, u64)> = BTreeMap::new();
    for d in display_ops {
        let top = d
            .op
            .rel_path
            .split('/')
            .next()
            .unwrap_or("")
            .to_string();
        if top.is_empty() {
            continue;
        }
        let sz = d
            .op
            .left
            .as_ref()
            .or(d.op.right.as_ref())
            .map(|e| e.size)
            .unwrap_or(0);
        let entry = map.entry(top).or_insert((0, 0));
        entry.0 += 1;
        entry.1 += sz;
    }
    map.into_iter()
        .map(|(path, (items, bytes))| OverviewFolder { path, items, bytes })
        .collect()
}

fn recompute_plan_counts(plan: &mut SyncPlan) {
    plan.copy_to_right_count = 0;
    plan.copy_to_left_count = 0;
    plan.delete_right_count = 0;
    plan.delete_left_count = 0;
    plan.dir_create_count = 0;
    plan.conflict_count = 0;
    plan.unchanged_count = 0;
    plan.total_bytes_to_transfer = 0;

    for op in &plan.ops {
        match op.action {
            SyncAction::CopyToRight => {
                plan.copy_to_right_count += 1;
                plan.total_bytes_to_transfer += op.bytes_to_transfer;
            }
            SyncAction::CopyToLeft => {
                plan.copy_to_left_count += 1;
                plan.total_bytes_to_transfer += op.bytes_to_transfer;
            }
            SyncAction::DeleteRight => plan.delete_right_count += 1,
            SyncAction::DeleteLeft => plan.delete_left_count += 1,
            SyncAction::CreateDirRight | SyncAction::CreateDirLeft => plan.dir_create_count += 1,
            SyncAction::Conflict => plan.conflict_count += 1,
            SyncAction::Skip => plan.unchanged_count += 1,
        }
    }
}

async fn build_backend(
    ep: &EndpointConfig,
    db: Option<StateDb>,
    ignore_google_workspace_docs: bool,
) -> fairsync_core::Result<Arc<dyn StorageBackend>> {
    match ep.kind {
        EndpointKind::Local => Ok(Arc::new(LocalBackend::new(
            PathBuf::from(ep.local_path.trim()),
            db,
        )?)),
        EndpointKind::GoogleDrive => {
            let mut stored = TokenStore::load(&ep.gdrive_account)?.ok_or_else(|| {
                fairsync_core::FairSyncError::Auth(format!(
                    "No Google Drive token for '{}'. Click '🔑 Drive Auth' to authorize.",
                    ep.gdrive_account
                ))
            })?;
            if stored.is_expired()
                && let Some(creds) = OAuthAppCredentials::load_for_gdrive()?
            {
                stored = refresh_google_drive_token(&ep.gdrive_account, &creds, &stored).await?;
            }
            Ok(Arc::new(GoogleDriveBackend::new(
                GoogleDriveConfig {
                    account_id: ep.gdrive_account.clone(),
                    root_folder_id: if ep.gdrive_folder_id.trim().is_empty() {
                        "root".to_string()
                    } else {
                        ep.gdrive_folder_id.trim().to_string()
                    },
                    access_token: stored.access_token,
                    ignore_google_workspace_docs,
                },
                db,
            )?))
        }
    }
}

fn resolve_db_path(custom: &str) -> PathBuf {
    let trimmed = custom.trim();
    if trimmed.is_empty() {
        default_db_path()
    } else {
        PathBuf::from(trimmed)
    }
}

fn default_db_path() -> PathBuf {
    let base = std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/share")))
        .unwrap_or_else(std::env::temp_dir);
    base.join("fairsync").join("state.db")
}

fn format_bytes(bytes: u64) -> String {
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
