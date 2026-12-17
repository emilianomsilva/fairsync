pub mod backend;
pub mod db;
pub mod engine;
pub mod error;
pub mod filter;
pub mod model;
pub mod planner;
pub mod scheduler;
pub mod telemetry;

pub use backend::auth::{
    OAuthAppCredentials, StoredDriveToken, TokenStore, authorize_google_drive_desktop,
    refresh_google_drive_token,
};
pub use backend::gdrive::{DriveChangeItem, GoogleDriveBackend, GoogleDriveConfig};
pub use backend::local::LocalBackend;
pub use backend::StorageBackend;
pub use db::{StateDb, SyncedEntryState};
pub use engine::SyncEngine;
pub use error::{FairSyncError, Result};
pub use filter::FilterRules;
pub use model::{
    CompareMode, DeletionPolicy, EntryKind, FileEntry, HashAlgo, PlannedOp, SyncAction, SyncConfig,
    SyncMode, SyncPlan, VersioningStyle,
};
pub use scheduler::{AdaptiveGate, ResourcePolicy, SchedulerConfig};
pub use telemetry::{EventBus, SyncEvent, SyncMetrics, TelemetrySnapshot};
