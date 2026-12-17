use fairsync_core::{CompareMode, DeletionPolicy, SyncMode, VersioningStyle};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EndpointKind {
    Local,
    GoogleDrive,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EndpointConfig {
    pub kind: EndpointKind,
    pub local_path: String,
    pub gdrive_account: String,
    pub gdrive_folder_id: String,
}

impl EndpointConfig {
    pub fn local(path: &str) -> Self {
        Self {
            kind: EndpointKind::Local,
            local_path: path.to_string(),
            gdrive_account: "default".to_string(),
            gdrive_folder_id: "root".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FolderPairConfig {
    pub left: EndpointConfig,
    pub right: EndpointConfig,
}

impl Default for FolderPairConfig {
    fn default() -> Self {
        Self {
            left: EndpointConfig::local(""),
            right: EndpointConfig::local(""),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PolicyKind {
    AutoMax,
    Balanced,
    Fixed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncJobProfile {
    pub name: String,
    pub pairs: Vec<FolderPairConfig>,
    pub sync_mode: SyncMode,
    pub compare_mode: CompareMode,
    pub policy_kind: PolicyKind,
    pub balanced_cpu_pct: f32,
    pub fixed_workers: usize,
    pub exclude_globs: String,
    pub include_globs: String,
    pub ignore_hidden: bool,
    #[serde(default)]
    pub custom_pair_id: String,
    #[serde(default)]
    pub deletion_policy: DeletionPolicy,
    #[serde(default)]
    pub versioning_style: VersioningStyle,
    #[serde(default)]
    pub versioning_folder: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppSettings {
    pub dark_mode: bool,
    pub mtime_tolerance_secs: i64,
    pub small_file_threshold_kib: u64,
    pub max_large_file_workers: usize,
    pub cleanup_temp_files: bool,
    pub ignore_google_workspace_docs: bool,
    #[serde(default)]
    pub custom_db_path: String,
}

impl Default for AppSettings {
    fn default() -> Self {
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        Self {
            dark_mode: true,
            mtime_tolerance_secs: 2,
            small_file_threshold_kib: 1024,
            max_large_file_workers: cores.clamp(2, 4),
            cleanup_temp_files: true,
            ignore_google_workspace_docs: true,
            custom_db_path: String::new(),
        }
    }
}

pub fn settings_file_path() -> PathBuf {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))
        .unwrap_or_else(std::env::temp_dir);
    base.join("fairsync").join("settings.json")
}

pub fn load_settings() -> AppSettings {
    let path = settings_file_path();
    let Ok(raw) = std::fs::read_to_string(path) else {
        return AppSettings::default();
    };
    serde_json::from_str(&raw).unwrap_or_default()
}

pub fn save_settings(settings: &AppSettings) {
    let path = settings_file_path();
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_string_pretty(settings) {
        let _ = std::fs::write(path, json);
    }
}

pub fn jobs_file_path() -> PathBuf {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))
        .unwrap_or_else(std::env::temp_dir);
    base.join("fairsync").join("jobs.json")
}

pub fn load_profiles() -> Vec<SyncJobProfile> {
    let path = jobs_file_path();
    let Ok(raw) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    serde_json::from_str(&raw).unwrap_or_default()
}

pub fn save_profiles(profiles: &[SyncJobProfile]) {
    let path = jobs_file_path();
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_string_pretty(profiles) {
        let _ = std::fs::write(path, json);
    }
}
