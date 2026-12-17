use crate::backend::local::make_temp_path;
use crate::backend::{ProgressFn, StorageBackend};
use crate::db::StateDb;
use crate::error::{FairSyncError, Result};
use crate::filter::FilterRules;
use crate::model::{EntryKind, FileEntry, HashAlgo};
use async_trait::async_trait;
use chrono::DateTime;
use futures::StreamExt;
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

const DRIVE_API_BASE: &str = "https://www.googleapis.com/drive/v3";
const DRIVE_UPLOAD_BASE: &str = "https://www.googleapis.com/upload/drive/v3";
const RESUMABLE_THRESHOLD_BYTES: u64 = 5 * 1024 * 1024; // 5 MiB
const UPLOAD_CHUNK_BYTES: usize = 2 * 1024 * 1024; // 2 MiB (multiple of 256 KiB)
const FOLDER_MIME: &str = "application/vnd.google-apps.folder";
const WORKSPACE_MIME_PREFIX: &str = "application/vnd.google-apps.";

#[derive(Debug, Clone)]
pub struct DriveChangeItem {
    pub file_id: String,
    pub removed: bool,
    pub name: Option<String>,
    pub trashed: bool,
}

#[derive(Debug, Clone)]
pub struct GoogleDriveConfig {
    pub account_id: String,
    pub root_folder_id: String,
    pub access_token: String,
    pub ignore_google_workspace_docs: bool,
}

/// Native 100% Rust Google Drive v3 backend with:
/// - `files.list` tree indexing & `changes.list` incremental token tracking
/// - `sha256Checksum` metadata support
/// - Resumable uploads for files > 5 MiB
/// - HTTP 429/403 rate-limit signaling for `AdaptiveController`
pub struct GoogleDriveBackend {
    client: Client,
    config: RwLock<GoogleDriveConfig>,
    display_name: String,
    state_db: Option<StateDb>,
    /// Cached mapping from normalized `rel_path` -> Drive `file_id`.
    path_to_id: Arc<RwLock<HashMap<String, String>>>,
}

impl GoogleDriveBackend {
    pub fn new(config: GoogleDriveConfig, state_db: Option<StateDb>) -> Result<Self> {
        let client = Client::builder()
            .user_agent("fairsync/0.1")
            .build()
            .map_err(FairSyncError::Network)?;
        let display_name = format!("gdrive:{}:{}", config.account_id, config.root_folder_id);
        Ok(Self {
            client,
            config: RwLock::new(config),
            display_name,
            state_db,
            path_to_id: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    pub async fn update_access_token(&self, new_token: String) {
        self.config.write().await.access_token = new_token;
    }

    async fn bearer(&self) -> String {
        self.config.read().await.access_token.clone()
    }

    fn map_api_error(status: StatusCode, body: String, retry_after: Option<u64>) -> FairSyncError {
        if status == StatusCode::TOO_MANY_REQUESTS
            || (status == StatusCode::FORBIDDEN && body.contains("rateLimitExceeded"))
        {
            return FairSyncError::RateLimited {
                retry_after_secs: retry_after,
                message: body,
            };
        }
        if status == StatusCode::UNAUTHORIZED {
            return FairSyncError::Auth(format!("Google Drive unauthorized: {body}"));
        }
        FairSyncError::RemoteApi {
            status: status.as_u16(),
            message: body,
        }
    }

    /// Fetches the current `startPageToken` from `changes/startPageToken` and stores it in `StateDb`.
    pub async fn refresh_start_page_token(&self) -> Result<String> {
        let token = self.bearer().await;
        let resp = self
            .client
            .get(format!("{DRIVE_API_BASE}/changes/startPageToken"))
            .query(&[("supportsAllDrives", "true")])
            .bearer_auth(token)
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(Self::map_api_error(status, body, None));
        }

        let parsed: StartPageTokenResp = resp.json().await?;
        if let Some(db) = &self.state_db {
            let account = self.config.read().await.account_id.clone();
            db.set_drive_token(&account, &parsed.start_page_token)?;
        }
        Ok(parsed.start_page_token)
    }

    /// Queries `changes.list` starting from the persisted `startPageToken` in `StateDb`
    /// and updates the token with `newStartPageToken` when complete.
    pub async fn fetch_incremental_changes(&self) -> Result<Vec<DriveChangeItem>> {
        let account = self.config.read().await.account_id.clone();
        let mut page_token = match &self.state_db {
            Some(db) => match db.get_drive_token(&account)? {
                Some(t) => t,
                None => {
                    let _ = self.refresh_start_page_token().await?;
                    return Ok(Vec::new());
                }
            },
            None => return Ok(Vec::new()),
        };

        let token = self.bearer().await;
        let mut changes_out = Vec::new();

        loop {
            let resp = self
                .client
                .get(format!("{DRIVE_API_BASE}/changes"))
                .query(&[
                    ("pageToken", page_token.as_str()),
                    ("supportsAllDrives", "true"),
                    ("includeItemsFromAllDrives", "true"),
                    ("fields", "nextPageToken,newStartPageToken,changes(fileId,removed,file(name,trashed))"),
                ])
                .bearer_auth(&token)
                .send()
                .await?;

            let status = resp.status();
            if !status.is_success() {
                let body = resp.text().await.unwrap_or_default();
                return Err(Self::map_api_error(status, body, None));
            }
            let parsed: DriveChangesListResp = resp.json().await?;
            for c in parsed.changes {
                changes_out.push(DriveChangeItem {
                    file_id: c.file_id,
                    removed: c.removed.unwrap_or(false),
                    name: c.file.as_ref().and_then(|f| f.name.clone()),
                    trashed: c.file.as_ref().and_then(|f| f.trashed).unwrap_or(false),
                });
            }
            if let Some(next) = parsed.next_page_token {
                page_token = next;
                continue;
            }
            if let Some(new_start) = parsed.new_start_page_token
                && let Some(db) = &self.state_db {
                    db.set_drive_token(&account, &new_start)?;
                }
            break;
        }
        Ok(changes_out)
    }

    async fn ensure_parent_folder_id(&self, rel_path: &str) -> Result<String> {
        let root_id = self.config.read().await.root_folder_id.clone();
        let parts: Vec<&str> = rel_path.split('/').filter(|s| !s.is_empty()).collect();
        if parts.len() <= 1 {
            return Ok(root_id);
        }

        let mut current_parent = root_id;
        let mut current_path = String::new();
        for dir_name in &parts[..parts.len() - 1] {
            if !current_path.is_empty() {
                current_path.push('/');
            }
            current_path.push_str(dir_name);

            if let Some(existing) = self.path_to_id.read().await.get(&current_path).cloned() {
                current_parent = existing;
                continue;
            }
            let created_id = self.create_drive_folder(dir_name, &current_parent).await?;
            self.path_to_id
                .write()
                .await
                .insert(current_path.clone(), created_id.clone());
            current_parent = created_id;
        }
        Ok(current_parent)
    }

    async fn create_drive_folder(&self, name: &str, parent_id: &str) -> Result<String> {
        let token = self.bearer().await;
        let payload = serde_json::json!({
            "name": name,
            "mimeType": FOLDER_MIME,
            "parents": [parent_id],
        });
        let resp = self
            .client
            .post(format!("{DRIVE_API_BASE}/files"))
            .query(&[("supportsAllDrives", "true"), ("fields", "id")])
            .bearer_auth(token)
            .json(&payload)
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(Self::map_api_error(status, body, None));
        }
        let created: IdResp = resp.json().await?;
        Ok(created.id)
    }
}

#[async_trait]
impl StorageBackend for GoogleDriveBackend {
    fn name(&self) -> &str {
        &self.display_name
    }

    async fn scan(
        &self,
        filter: &FilterRules,
        cancel: &CancellationToken,
        on_scanned: Option<ProgressFn<'_>>,
    ) -> Result<Vec<FileEntry>> {
        let cfg = self.config.read().await.clone();
        let mut raw_items: Vec<DriveFileItem> = Vec::new();
        let mut page_token: Option<String> = None;

        loop {
            if cancel.is_cancelled() {
                return Err(FairSyncError::Cancelled);
            }
            let mut req = self
                .client
                .get(format!("{DRIVE_API_BASE}/files"))
                .bearer_auth(&cfg.access_token)
                .query(&[
                    ("q", "trashed = false"),
                    ("pageSize", "1000"),
                    ("supportsAllDrives", "true"),
                    ("includeItemsFromAllDrives", "true"),
                    (
                        "fields",
                        "nextPageToken,files(id,name,mimeType,size,modifiedTime,sha256Checksum,parents)",
                    ),
                ]);

            if let Some(pt) = &page_token {
                req = req.query(&[("pageToken", pt.as_str())]);
            }

            let resp = req.send().await?;
            let status = resp.status();
            if !status.is_success() {
                let retry_after = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<u64>().ok());
                let body = resp.text().await.unwrap_or_default();
                return Err(Self::map_api_error(status, body, retry_after));
            }

            let list: DriveFilesListResp = resp.json().await?;
            raw_items.extend(list.files);
            if let Some(cb) = on_scanned {
                cb(raw_items.len() as u64);
            }
            match list.next_page_token {
                Some(next) if !next.is_empty() => page_token = Some(next),
                _ => break,
            }
        }

        // Index by id to resolve relative paths from `root_folder_id`.
        let by_id: HashMap<&str, &DriveFileItem> =
            raw_items.iter().map(|i| (i.id.as_str(), i)).collect();

        let mut entries = Vec::new();
        let mut new_path_map = HashMap::new();

        for item in &raw_items {
            if cfg.ignore_google_workspace_docs
                && item.mime_type != FOLDER_MIME
                && item.mime_type.starts_with(WORKSPACE_MIME_PREFIX)
            {
                continue;
            }

            if let Some(rel_path) = resolve_drive_rel_path(item, &cfg.root_folder_id, &by_id) {
                let is_dir = item.mime_type == FOLDER_MIME;
                if !filter.is_included(&rel_path, is_dir) {
                    continue;
                }
                let size = item
                    .size
                    .as_deref()
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(0);
                let mtime_ns = item
                    .modified_time
                    .as_deref()
                    .and_then(|t| DateTime::parse_from_rfc3339(t).ok())
                    .and_then(|dt| dt.timestamp_nanos_opt())
                    .unwrap_or(0);

                new_path_map.insert(rel_path.clone(), item.id.clone());
                entries.push(FileEntry {
                    rel_path,
                    kind: if is_dir {
                        EntryKind::Directory
                    } else {
                        EntryKind::File
                    },
                    size,
                    mtime_ns,
                    hash: item.sha256_checksum.clone(),
                    remote_id: Some(item.id.clone()),
                });
            }
        }

        *self.path_to_id.write().await = new_path_map;
        entries.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
        Ok(entries)
    }

    async fn create_dir(&self, rel_path: &str) -> Result<()> {
        let dummy = format!("{rel_path}/_");
        let _ = self.ensure_parent_folder_id(&dummy).await?;
        Ok(())
    }

    async fn delete_file(&self, rel_path: &str) -> Result<()> {
        let id = self.path_to_id.read().await.get(rel_path).cloned();
        let Some(file_id) = id else {
            return Ok(());
        };
        let token = self.bearer().await;
        let resp = self
            .client
            .delete(format!("{DRIVE_API_BASE}/files/{file_id}"))
            .query(&[("supportsAllDrives", "true")])
            .bearer_auth(token)
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() && status != StatusCode::NOT_FOUND {
            let body = resp.text().await.unwrap_or_default();
            return Err(Self::map_api_error(status, body, None));
        }
        self.path_to_id.write().await.remove(rel_path);
        Ok(())
    }

    async fn delete_dir(&self, rel_path: &str) -> Result<()> {
        self.delete_file(rel_path).await
    }

    async fn compute_hash(&self, rel_path: &str, algo: HashAlgo) -> Result<String> {
        if algo != HashAlgo::Sha256 {
            return Err(FairSyncError::InvalidConfig(
                "Google Drive natively provides SHA-256 checksums only".into(),
            ));
        }
        let id = self
            .path_to_id
            .read()
            .await
            .get(rel_path)
            .cloned()
            .ok_or_else(|| FairSyncError::InvalidConfig(format!("Unknown Drive path: {rel_path}")))?;

        let token = self.bearer().await;
        let resp = self
            .client
            .get(format!("{DRIVE_API_BASE}/files/{id}"))
            .query(&[("fields", "sha256Checksum"), ("supportsAllDrives", "true")])
            .bearer_auth(token)
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(Self::map_api_error(status, body, None));
        }
        let item: HashResp = resp.json().await?;
        item.sha256_checksum.ok_or_else(|| {
            FairSyncError::InvalidConfig(format!("No sha256Checksum on Drive file {rel_path}"))
        })
    }

    async fn copy_to_local(
        &self,
        rel_path: &str,
        dest_abs: &Path,
        mtime_ns: i64,
        cancel: &CancellationToken,
        on_bytes: ProgressFn<'_>,
    ) -> Result<()> {
        let id = self
            .path_to_id
            .read()
            .await
            .get(rel_path)
            .cloned()
            .ok_or_else(|| FairSyncError::InvalidConfig(format!("Unknown Drive path: {rel_path}")))?;

        if let Some(parent) = dest_abs.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| FairSyncError::io(parent.display().to_string(), e))?;
        }

        let token = self.bearer().await;
        let resp = self
            .client
            .get(format!("{DRIVE_API_BASE}/files/{id}"))
            .query(&[("alt", "media"), ("supportsAllDrives", "true")])
            .bearer_auth(token)
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(Self::map_api_error(status, body, None));
        }

        let tmp_path = make_temp_path(dest_abs);
        let mut writer = File::create(&tmp_path)
            .await
            .map_err(|e| FairSyncError::io(tmp_path.display().to_string(), e))?;
        let mut stream = resp.bytes_stream();

        while let Some(chunk_res) = stream.next().await {
            if cancel.is_cancelled() {
                drop(writer);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(FairSyncError::Cancelled);
            }
            let chunk = chunk_res?;
            writer
                .write_all(&chunk)
                .await
                .map_err(|e| FairSyncError::io(tmp_path.display().to_string(), e))?;
            on_bytes(chunk.len() as u64);
        }
        writer
            .flush()
            .await
            .map_err(|e| FairSyncError::io(tmp_path.display().to_string(), e))?;
        drop(writer);

        if mtime_ns > 0 {
            let sys_time = std::time::UNIX_EPOCH
                + std::time::Duration::from_nanos(mtime_ns as u64);
            if let Ok(f) = std::fs::OpenOptions::new().write(true).open(&tmp_path) {
                let _ = f.set_modified(sys_time);
            }
        }

        tokio::fs::rename(&tmp_path, dest_abs)
            .await
            .map_err(|e| FairSyncError::io(dest_abs.display().to_string(), e))?;
        Ok(())
    }

    async fn copy_from_local(
        &self,
        src_abs: &Path,
        rel_path: &str,
        _mtime_ns: i64,
        cancel: &CancellationToken,
        on_bytes: ProgressFn<'_>,
    ) -> Result<()> {
        let meta = tokio::fs::metadata(src_abs)
            .await
            .map_err(|e| FairSyncError::io(src_abs.display().to_string(), e))?;
        let total_size = meta.len();

        let existing_id = self.path_to_id.read().await.get(rel_path).cloned();
        let parent_id = self.ensure_parent_folder_id(rel_path).await?;
        let file_name = rel_path.rsplit('/').next().unwrap_or(rel_path);
        let token = self.bearer().await;

        if total_size <= RESUMABLE_THRESHOLD_BYTES && existing_id.is_none() {
            // Simple media upload + metadata patch, or resumable session for consistency.
            let bytes = tokio::fs::read(src_abs)
                .await
                .map_err(|e| FairSyncError::io(src_abs.display().to_string(), e))?;
            let resp = self
                .client
                .post(format!("{DRIVE_UPLOAD_BASE}/files"))
                .query(&[("uploadType", "media"), ("supportsAllDrives", "true")])
                .bearer_auth(&token)
                .header("Content-Type", "application/octet-stream")
                .body(bytes)
                .send()
                .await?;
            let status = resp.status();
            if !status.is_success() {
                let body = resp.text().await.unwrap_or_default();
                return Err(Self::map_api_error(status, body, None));
            }
            let created: IdResp = resp.json().await?;
            // Set name & parent metadata.
            let patch = serde_json::json!({
                "name": file_name,
                "addParents": parent_id,
            });
            let _ = self
                .client
                .patch(format!("{DRIVE_API_BASE}/files/{}", created.id))
                .query(&[("supportsAllDrives", "true")])
                .bearer_auth(&token)
                .json(&patch)
                .send()
                .await?;
            on_bytes(total_size);
            self.path_to_id
                .write()
                .await
                .insert(rel_path.to_string(), created.id);
            return Ok(());
        }

        // Resumable Upload session (works for both new files and overwriting existing IDs).
        let (method, url) = match &existing_id {
            Some(id) => (
                reqwest::Method::PATCH,
                format!("{DRIVE_UPLOAD_BASE}/files/{id}"),
            ),
            None => (
                reqwest::Method::POST,
                format!("{DRIVE_UPLOAD_BASE}/files"),
            ),
        };
        let init_meta = if existing_id.is_some() {
            serde_json::json!({ "name": file_name })
        } else {
            serde_json::json!({ "name": file_name, "parents": [parent_id] })
        };

        let init_resp = self
            .client
            .request(method, url)
            .query(&[("uploadType", "resumable"), ("supportsAllDrives", "true")])
            .bearer_auth(&token)
            .header("X-Upload-Content-Length", total_size.to_string())
            .json(&init_meta)
            .send()
            .await?;

        let init_status = init_resp.status();
        if !init_status.is_success() {
            let body = init_resp.text().await.unwrap_or_default();
            return Err(Self::map_api_error(init_status, body, None));
        }
        let session_uri = init_resp
            .headers()
            .get("location")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| FairSyncError::RemoteApi {
                status: 500,
                message: "Missing resumable upload Location header".into(),
            })?
            .to_string();

        let mut file = File::open(src_abs)
            .await
            .map_err(|e| FairSyncError::io(src_abs.display().to_string(), e))?;
        let mut buf = vec![0u8; UPLOAD_CHUNK_BYTES];
        let mut offset: u64 = 0;

        loop {
            if cancel.is_cancelled() {
                return Err(FairSyncError::Cancelled);
            }
            let n = file
                .read(&mut buf)
                .await
                .map_err(|e| FairSyncError::io(src_abs.display().to_string(), e))?;
            if n == 0 && total_size > 0 {
                break;
            }
            let end = offset + n as u64;
            let content_range = if total_size == 0 {
                "bytes */0".to_string()
            } else {
                format!("bytes {offset}-{}/{total_size}", end - 1)
            };

            let chunk_resp = self
                .client
                .put(&session_uri)
                .header("Content-Range", content_range)
                .body(buf[..n].to_vec())
                .send()
                .await?;

            let st = chunk_resp.status();
            if st.as_u16() == 308 {
                offset = end;
                on_bytes(n as u64);
                continue;
            }
            if st.is_success() {
                on_bytes(n as u64);
                let created: IdResp = chunk_resp.json().await?;
                self.path_to_id
                    .write()
                    .await
                    .insert(rel_path.to_string(), created.id);
                break;
            }
            let body = chunk_resp.text().await.unwrap_or_default();
            return Err(Self::map_api_error(st, body, None));
        }

        Ok(())
    }
}

fn resolve_drive_rel_path(
    item: &DriveFileItem,
    root_id: &str,
    by_id: &HashMap<&str, &DriveFileItem>,
) -> Option<String> {
    let mut parts = vec![item.name.as_str()];
    let mut cur_parents = item.parents.as_deref().unwrap_or(&[]);
    let mut depth = 0;
    while let Some(pid) = cur_parents.first() {
        if pid == root_id {
            parts.reverse();
            return Some(parts.join("/"));
        }
        let parent = by_id.get(pid.as_str())?;
        parts.push(parent.name.as_str());
        cur_parents = parent.parents.as_deref().unwrap_or(&[]);
        depth += 1;
        if depth > 64 {
            return None;
        }
    }
    None
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DriveFilesListResp {
    next_page_token: Option<String>,
    files: Vec<DriveFileItem>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DriveFileItem {
    id: String,
    name: String,
    mime_type: String,
    size: Option<String>,
    modified_time: Option<String>,
    sha256_checksum: Option<String>,
    parents: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StartPageTokenResp {
    start_page_token: String,
}

#[derive(Debug, Deserialize)]
struct IdResp {
    id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DriveChangesListResp {
    next_page_token: Option<String>,
    new_start_page_token: Option<String>,
    changes: Vec<DriveChangeRaw>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DriveChangeRaw {
    file_id: String,
    removed: Option<bool>,
    file: Option<DriveChangeFileMeta>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DriveChangeFileMeta {
    name: Option<String>,
    trashed: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HashResp {
    sha256_checksum: Option<String>,
}
