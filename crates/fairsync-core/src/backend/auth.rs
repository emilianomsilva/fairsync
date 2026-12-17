use crate::error::{FairSyncError, Result};
use oauth2::basic::BasicClient;
use oauth2::{
    AuthUrl, AuthorizationCode, ClientId, ClientSecret, CsrfToken, PkceCodeChallenge,
    RedirectUrl, RefreshToken, Scope, TokenResponse, TokenUrl,
};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use url::Url;

const GOOGLE_AUTH_URL: &str = "https://accounts.google.com/o/oauth2/v2/auth";
const GOOGLE_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const DRIVE_SCOPE: &str = "https://www.googleapis.com/auth/drive";
const KEYRING_SERVICE: &str = "fairsync-gdrive";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OAuthAppCredentials {
    pub client_id: String,
    pub client_secret: String,
}

impl OAuthAppCredentials {
    /// Loads Google Drive OAuth app credentials in priority order:
    /// 1. Process environment (`FAIRSYNC_GDRIVE_CLIENT_ID` / `FAIRSYNC_GDRIVE_CLIENT_SECRET`)
    /// 2. `./.env` in the current working directory
    /// 3. `~/.config/fairsync/fairsync.env` (or `$XDG_CONFIG_HOME/fairsync/fairsync.env`)
    pub fn load_for_gdrive() -> Result<Option<Self>> {
        let mut client_id = std::env::var("FAIRSYNC_GDRIVE_CLIENT_ID").ok().filter(|s| !s.is_empty());
        let mut client_secret = std::env::var("FAIRSYNC_GDRIVE_CLIENT_SECRET").ok().filter(|s| !s.is_empty());

        for path in [PathBuf::from(".env"), config_env_path()] {
            if client_id.is_some() && client_secret.is_some() {
                break;
            }
            if let Some(vars) = read_env_file(&path)? {
                if client_id.is_none() {
                    client_id = vars.get("FAIRSYNC_GDRIVE_CLIENT_ID").cloned();
                }
                if client_secret.is_none() {
                    client_secret = vars.get("FAIRSYNC_GDRIVE_CLIENT_SECRET").cloned();
                }
            }
        }

        match (client_id, client_secret) {
            (Some(id), Some(sec)) => Ok(Some(Self {
                client_id: id,
                client_secret: sec,
            })),
            _ => Ok(None),
        }
    }

    /// Saves Google Drive OAuth app credentials to `~/.config/fairsync/fairsync.env` (`0600`).
    pub fn save_to_config_env(&self) -> Result<PathBuf> {
        let path = config_env_path();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| FairSyncError::io(parent.display().to_string(), e))?;
        }
        let mut existing = read_env_file(&path)?.unwrap_or_default();
        existing.insert(
            "FAIRSYNC_GDRIVE_CLIENT_ID".to_string(),
            self.client_id.clone(),
        );
        existing.insert(
            "FAIRSYNC_GDRIVE_CLIENT_SECRET".to_string(),
            self.client_secret.clone(),
        );

        let mut lines = vec![
            "# FairSync configuration (managed with 0600 permissions)".to_string(),
        ];
        let mut keys: Vec<_> = existing.keys().cloned().collect();
        keys.sort();
        for k in keys {
            if let Some(v) = existing.get(&k) {
                lines.push(format!("{k}={v}"));
            }
        }
        let content = format!("{}\n", lines.join("\n"));
        std::fs::write(&path, content.as_bytes())
            .map_err(|e| FairSyncError::io(path.display().to_string(), e))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
        }
        Ok(path)
    }
}

pub fn config_env_path() -> PathBuf {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))
        .unwrap_or_else(std::env::temp_dir);
    base.join("fairsync").join("fairsync.env")
}

fn read_env_file(path: &std::path::Path) -> Result<Option<std::collections::HashMap<String, String>>> {
    if !path.exists() {
        return Ok(None);
    }
    let raw = std::fs::read_to_string(path)
        .map_err(|e| FairSyncError::io(path.display().to_string(), e))?;
    Ok(Some(parse_env_str(&raw)))
}

fn parse_env_str(raw: &str) -> std::collections::HashMap<String, String> {
    let mut map = std::collections::HashMap::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let trimmed = trimmed.strip_prefix("export ").unwrap_or(trimmed).trim();
        if let Some((k, v)) = trimmed.split_once('=') {
            let key = k.trim();
            let mut val = v.trim();
            if (val.starts_with('"') && val.ends_with('"') && val.len() >= 2)
                || (val.starts_with('\'') && val.ends_with('\'') && val.len() >= 2)
            {
                val = &val[1..val.len() - 1];
            }
            if !key.is_empty() && !val.is_empty() {
                map.insert(key.to_string(), val.to_string());
            }
        }
    }
    map
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredDriveToken {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub expires_at_unix: i64,
}

impl StoredDriveToken {
    pub fn is_expired(&self) -> bool {
        let now = chrono::Utc::now().timestamp();
        now >= self.expires_at_unix.saturating_sub(60)
    }
}

/// Persists OAuth2 tokens in the OS keyring, falling back to a private config file
/// when no keyring daemon is available (e.g. headless Linux / CI).
pub struct TokenStore;

impl TokenStore {
    pub fn save(account_id: &str, token: &StoredDriveToken) -> Result<()> {
        let json = serde_json::to_string(token)
            .map_err(|e| FairSyncError::Auth(format!("Serialize token failed: {e}")))?;

        if let Ok(entry) = keyring::Entry::new(KEYRING_SERVICE, account_id)
            && entry.set_password(&json).is_ok() {
                return Ok(());
            }

        let path = fallback_token_path(account_id);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| FairSyncError::io(parent.display().to_string(), e))?;
        }
        std::fs::write(&path, json.as_bytes())
            .map_err(|e| FairSyncError::io(path.display().to_string(), e))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
        }
        Ok(())
    }

    pub fn load(account_id: &str) -> Result<Option<StoredDriveToken>> {
        if let Ok(entry) = keyring::Entry::new(KEYRING_SERVICE, account_id)
            && let Ok(json) = entry.get_password() {
                let parsed: StoredDriveToken = serde_json::from_str(&json)
                    .map_err(|e| FairSyncError::Auth(format!("Corrupt keyring token: {e}")))?;
                return Ok(Some(parsed));
            }

        let path = fallback_token_path(account_id);
        if !path.exists() {
            return Ok(None);
        }
        let json = std::fs::read_to_string(&path)
            .map_err(|e| FairSyncError::io(path.display().to_string(), e))?;
        let parsed: StoredDriveToken = serde_json::from_str(&json)
            .map_err(|e| FairSyncError::Auth(format!("Corrupt token file: {e}")))?;
        Ok(Some(parsed))
    }
}

fn fallback_token_path(account_id: &str) -> PathBuf {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))
        .unwrap_or_else(std::env::temp_dir);
    let safe_id: String = account_id
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect();
    base.join("fairsync").join(format!("gdrive_{safe_id}.json"))
}

/// Runs an interactive OAuth2 Desktop flow with PKCE on `127.0.0.1` and persists the token.
/// Calls `on_auth_url` with the URL the user should open in their browser.
pub async fn authorize_google_drive_desktop<F>(
    account_id: &str,
    app_creds: &OAuthAppCredentials,
    on_auth_url: F,
) -> Result<StoredDriveToken>
where
    F: FnOnce(&str),
{
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| FairSyncError::Auth(format!("Failed to bind localhost callback: {e}")))?;
    let port = listener
        .local_addr()
        .map_err(|e| FairSyncError::Auth(e.to_string()))?
        .port();
    let redirect_uri = format!("http://127.0.0.1:{port}/callback");

    let client = BasicClient::new(ClientId::new(app_creds.client_id.clone()))
        .set_client_secret(ClientSecret::new(app_creds.client_secret.clone()))
        .set_auth_uri(
            AuthUrl::new(GOOGLE_AUTH_URL.to_string())
                .map_err(|e| FairSyncError::Auth(e.to_string()))?,
        )
        .set_token_uri(
            TokenUrl::new(GOOGLE_TOKEN_URL.to_string())
                .map_err(|e| FairSyncError::Auth(e.to_string()))?,
        )
        .set_redirect_uri(
            RedirectUrl::new(redirect_uri.clone())
                .map_err(|e| FairSyncError::Auth(e.to_string()))?,
        );

    let (pkce_challenge, pkce_verifier) = PkceCodeChallenge::new_random_sha256();
    let (auth_url, csrf_state) = client
        .authorize_url(CsrfToken::new_random)
        .add_scope(Scope::new(DRIVE_SCOPE.to_string()))
        .add_extra_param("access_type", "offline")
        .add_extra_param("prompt", "consent")
        .set_pkce_challenge(pkce_challenge)
        .url();

    on_auth_url(auth_url.as_str());

    let code = wait_for_oauth_callback(listener, csrf_state.secret()).await?;

    let http_client = reqwest::ClientBuilder::new()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(FairSyncError::Network)?;

    let token_resp = client
        .exchange_code(AuthorizationCode::new(code))
        .set_pkce_verifier(pkce_verifier)
        .request_async(&http_client)
        .await
        .map_err(|e| FairSyncError::Auth(format!("OAuth2 token exchange failed: {e}")))?;

    let expires_in = token_resp
        .expires_in()
        .map(|d| d.as_secs() as i64)
        .unwrap_or(3600);
    let stored = StoredDriveToken {
        access_token: token_resp.access_token().secret().clone(),
        refresh_token: token_resp.refresh_token().map(|r| r.secret().clone()),
        expires_at_unix: chrono::Utc::now().timestamp() + expires_in,
    };
    TokenStore::save(account_id, &stored)?;
    Ok(stored)
}

/// Refreshes an expired `StoredDriveToken` using its `refresh_token`.
pub async fn refresh_google_drive_token(
    account_id: &str,
    app_creds: &OAuthAppCredentials,
    existing: &StoredDriveToken,
) -> Result<StoredDriveToken> {
    let refresh = existing.refresh_token.as_deref().ok_or_else(|| {
        FairSyncError::Auth("No refresh_token available; please re-authenticate".into())
    })?;

    let client = BasicClient::new(ClientId::new(app_creds.client_id.clone()))
        .set_client_secret(ClientSecret::new(app_creds.client_secret.clone()))
        .set_auth_uri(
            AuthUrl::new(GOOGLE_AUTH_URL.to_string())
                .map_err(|e| FairSyncError::Auth(e.to_string()))?,
        )
        .set_token_uri(
            TokenUrl::new(GOOGLE_TOKEN_URL.to_string())
                .map_err(|e| FairSyncError::Auth(e.to_string()))?,
        );

    let http_client = reqwest::ClientBuilder::new()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(FairSyncError::Network)?;

    let token_resp = client
        .exchange_refresh_token(&RefreshToken::new(refresh.to_string()))
        .request_async(&http_client)
        .await
        .map_err(|e| FairSyncError::Auth(format!("OAuth2 refresh failed: {e}")))?;

    let expires_in = token_resp
        .expires_in()
        .map(|d| d.as_secs() as i64)
        .unwrap_or(3600);
    let updated = StoredDriveToken {
        access_token: token_resp.access_token().secret().clone(),
        refresh_token: token_resp
            .refresh_token()
            .map(|r| r.secret().clone())
            .or_else(|| existing.refresh_token.clone()),
        expires_at_unix: chrono::Utc::now().timestamp() + expires_in,
    };
    TokenStore::save(account_id, &updated)?;
    Ok(updated)
}

async fn wait_for_oauth_callback(listener: TcpListener, expected_state: &str) -> Result<String> {
    let (mut stream, _) = listener
        .accept()
        .await
        .map_err(|e| FairSyncError::Auth(format!("Callback accept failed: {e}")))?;

    let mut reader = BufReader::new(&mut stream);
    let mut request_line = String::new();
    reader
        .read_line(&mut request_line)
        .await
        .map_err(|e| FairSyncError::Auth(format!("Callback read failed: {e}")))?;

    let path_part = request_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| FairSyncError::Auth("Malformed HTTP callback request".into()))?;
    let url = Url::parse(&format!("http://127.0.0.1{path_part}"))
        .map_err(|e| FairSyncError::Auth(format!("Invalid callback URL: {e}")))?;

    let mut code = None;
    let mut state = None;
    let mut err_param = None;
    for (k, v) in url.query_pairs() {
        match k.as_ref() {
            "code" => code = Some(v.into_owned()),
            "state" => state = Some(v.into_owned()),
            "error" => err_param = Some(v.into_owned()),
            _ => {}
        }
    }

    let html = if err_param.is_some() {
        "<html><body><h2>FairSync</h2><p>Authentication failed. You can close this window.</p></body></html>"
    } else {
        "<html><body><h2>FairSync</h2><p>Authentication successful! You can close this window and return to FairSync.</p></body></html>"
    };
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        html.len(),
        html
    );
    let _ = stream.write_all(response.as_bytes()).await;

    if let Some(e) = err_param {
        return Err(FairSyncError::Auth(format!("Google OAuth error: {e}")));
    }
    if state.as_deref() != Some(expected_state) {
        return Err(FairSyncError::Auth("OAuth CSRF state mismatch".into()));
    }
    code.ok_or_else(|| FairSyncError::Auth("Missing authorization code in callback".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_env_handles_comments_quotes_and_exports() {
        let raw = r#"
            # Comment line
            export FAIRSYNC_GDRIVE_CLIENT_ID="abc-123.apps.googleusercontent.com"
            FAIRSYNC_GDRIVE_CLIENT_SECRET='sec-456'
            EMPTY_KEY=
        "#;
        let map = parse_env_str(raw);
        assert_eq!(
            map.get("FAIRSYNC_GDRIVE_CLIENT_ID").map(String::as_str),
            Some("abc-123.apps.googleusercontent.com")
        );
        assert_eq!(
            map.get("FAIRSYNC_GDRIVE_CLIENT_SECRET").map(String::as_str),
            Some("sec-456")
        );
        assert!(!map.contains_key("EMPTY_KEY"));
    }
}
