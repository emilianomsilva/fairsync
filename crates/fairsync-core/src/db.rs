use crate::error::Result;
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

/// Persisted state for a single synced path, used in `TwoWay` mode to detect
/// deletions, renames, and simultaneous modifications (conflicts).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncedEntryState {
    pub rel_path: String,
    pub left_size: Option<u64>,
    pub left_mtime_ns: Option<i64>,
    pub left_hash: Option<String>,
    pub right_size: Option<u64>,
    pub right_mtime_ns: Option<i64>,
    pub right_hash: Option<String>,
    pub drive_file_id: Option<String>,
}

/// Thread-safe SQLite state & hash cache store using WAL mode.
#[derive(Clone)]
pub struct StateDb {
    conn: Arc<Mutex<Connection>>,
}

impl StateDb {
    /// Opens (or creates) the SQLite database at `path` and runs migrations.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        if let Some(parent) = path.as_ref().parent()
            && !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| crate::error::FairSyncError::io(parent.display().to_string(), e))?;
            }
        let conn = Connection::open(path)?;
        Self::init_conn(conn)
    }

    /// Creates an in-memory SQLite database (useful for tests or ephemeral runs).
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        Self::init_conn(conn)
    }

    fn init_conn(conn: Connection) -> Result<Self> {
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA foreign_keys = ON;

            CREATE TABLE IF NOT EXISTS local_hash_cache (
                root_id   TEXT NOT NULL,
                rel_path  TEXT NOT NULL,
                size      INTEGER NOT NULL,
                mtime_ns  INTEGER NOT NULL,
                sha256    TEXT,
                blake3    TEXT,
                PRIMARY KEY (root_id, rel_path)
            );

            CREATE TABLE IF NOT EXISTS sync_state (
                pair_id        TEXT NOT NULL,
                rel_path       TEXT NOT NULL,
                left_size      INTEGER,
                left_mtime_ns  INTEGER,
                left_hash      TEXT,
                right_size     INTEGER,
                right_mtime_ns INTEGER,
                right_hash     TEXT,
                drive_file_id  TEXT,
                PRIMARY KEY (pair_id, rel_path)
            );

            CREATE TABLE IF NOT EXISTS drive_tokens (
                account_id        TEXT PRIMARY KEY,
                start_page_token  TEXT NOT NULL
            );
            ",
        )?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Looks up a cached SHA-256 hash if `size` and `mtime_ns` still match.
    pub fn get_cached_sha256(
        &self,
        root_id: &str,
        rel_path: &str,
        size: u64,
        mtime_ns: i64,
    ) -> Result<Option<String>> {
        let conn = self.conn.lock().expect("StateDb mutex poisoned");
        let res = conn
            .query_row(
                "SELECT sha256 FROM local_hash_cache
                 WHERE root_id = ?1 AND rel_path = ?2 AND size = ?3 AND mtime_ns = ?4",
                params![root_id, rel_path, size as i64, mtime_ns],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten();
        Ok(res)
    }

    /// Upserts a local file hash into the cache.
    pub fn put_cached_sha256(
        &self,
        root_id: &str,
        rel_path: &str,
        size: u64,
        mtime_ns: i64,
        sha256: &str,
    ) -> Result<()> {
        let conn = self.conn.lock().expect("StateDb mutex poisoned");
        conn.execute(
            "INSERT INTO local_hash_cache (root_id, rel_path, size, mtime_ns, sha256)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(root_id, rel_path) DO UPDATE SET
               size = excluded.size,
               mtime_ns = excluded.mtime_ns,
               sha256 = excluded.sha256",
            params![root_id, rel_path, size as i64, mtime_ns, sha256],
        )?;
        Ok(())
    }

    /// Loads all persisted `sync_state` entries for `pair_id` into a map keyed by `rel_path`.
    pub fn load_sync_state(&self, pair_id: &str) -> Result<HashMap<String, SyncedEntryState>> {
        let conn = self.conn.lock().expect("StateDb mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT rel_path, left_size, left_mtime_ns, left_hash,
                    right_size, right_mtime_ns, right_hash, drive_file_id
             FROM sync_state WHERE pair_id = ?1",
        )?;
        let rows = stmt.query_map(params![pair_id], |row| {
            Ok(SyncedEntryState {
                rel_path: row.get(0)?,
                left_size: row.get::<_, Option<i64>>(1)?.map(|v| v as u64),
                left_mtime_ns: row.get(2)?,
                left_hash: row.get(3)?,
                right_size: row.get::<_, Option<i64>>(4)?.map(|v| v as u64),
                right_mtime_ns: row.get(5)?,
                right_hash: row.get(6)?,
                drive_file_id: row.get(7)?,
            })
        })?;

        let mut map = HashMap::new();
        for item in rows {
            let entry = item?;
            map.insert(entry.rel_path.clone(), entry);
        }
        Ok(map)
    }

    /// Persists a batch of `SyncedEntryState` updates inside a single transaction.
    pub fn upsert_sync_state_batch(
        &self,
        pair_id: &str,
        entries: &[SyncedEntryState],
        deleted_paths: &[String],
    ) -> Result<()> {
        let mut conn = self.conn.lock().expect("StateDb mutex poisoned");
        let tx = conn.transaction()?;
        {
            let mut upsert = tx.prepare(
                "INSERT INTO sync_state (
                    pair_id, rel_path, left_size, left_mtime_ns, left_hash,
                    right_size, right_mtime_ns, right_hash, drive_file_id
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT(pair_id, rel_path) DO UPDATE SET
                    left_size = excluded.left_size,
                    left_mtime_ns = excluded.left_mtime_ns,
                    left_hash = excluded.left_hash,
                    right_size = excluded.right_size,
                    right_mtime_ns = excluded.right_mtime_ns,
                    right_hash = excluded.right_hash,
                    drive_file_id = excluded.drive_file_id",
            )?;
            for e in entries {
                upsert.execute(params![
                    pair_id,
                    e.rel_path,
                    e.left_size.map(|v| v as i64),
                    e.left_mtime_ns,
                    e.left_hash,
                    e.right_size.map(|v| v as i64),
                    e.right_mtime_ns,
                    e.right_hash,
                    e.drive_file_id,
                ])?;
            }

            let mut del =
                tx.prepare("DELETE FROM sync_state WHERE pair_id = ?1 AND rel_path = ?2")?;
            for path in deleted_paths {
                del.execute(params![pair_id, path])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn get_drive_token(&self, account_id: &str) -> Result<Option<String>> {
        let conn = self.conn.lock().expect("StateDb mutex poisoned");
        let token = conn
            .query_row(
                "SELECT start_page_token FROM drive_tokens WHERE account_id = ?1",
                params![account_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(token)
    }

    pub fn set_drive_token(&self, account_id: &str, token: &str) -> Result<()> {
        let conn = self.conn.lock().expect("StateDb mutex poisoned");
        conn.execute(
            "INSERT INTO drive_tokens (account_id, start_page_token)
             VALUES (?1, ?2)
             ON CONFLICT(account_id) DO UPDATE SET start_page_token = excluded.start_page_token",
            params![account_id, token],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_cache_and_sync_state_roundtrip() {
        let db = StateDb::open_in_memory().unwrap();
        assert_eq!(db.get_cached_sha256("r1", "a.txt", 10, 100).unwrap(), None);
        db.put_cached_sha256("r1", "a.txt", 10, 100, "deadbeef")
            .unwrap();
        assert_eq!(
            db.get_cached_sha256("r1", "a.txt", 10, 100).unwrap(),
            Some("deadbeef".to_string())
        );
        // Changed size invalidates cache lookup.
        assert_eq!(db.get_cached_sha256("r1", "a.txt", 11, 100).unwrap(), None);

        db.upsert_sync_state_batch(
            "pair1",
            &[SyncedEntryState {
                rel_path: "doc.pdf".into(),
                left_size: Some(42),
                left_mtime_ns: Some(12345),
                left_hash: Some("abc".into()),
                right_size: Some(42),
                right_mtime_ns: Some(12345),
                right_hash: Some("abc".into()),
                drive_file_id: Some("drv_1".into()),
            }],
            &[],
        )
        .unwrap();

        let state = db.load_sync_state("pair1").unwrap();
        assert_eq!(state["doc.pdf"].drive_file_id.as_deref(), Some("drv_1"));
    }
}
