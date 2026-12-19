use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use forkstep_core::{
    decode_event, EventPayload, ForkParent, ForkstepError, Result, RunHead, RunLease, RunStatus,
};
use rusqlite::{params, Connection, OptionalExtension};

use crate::TapeStore;

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS _fs_runs (
  run_id         TEXT PRIMARY KEY,
  parent_run_id  TEXT,
  fork_seq       INTEGER,
  status         TEXT NOT NULL,
  latest_seq     INTEGER NOT NULL DEFAULT 0,
  lease_owner    TEXT,
  lease_expires  INTEGER,
  wake_at_ms     INTEGER,
  overrides_json TEXT,
  etag_version   INTEGER NOT NULL DEFAULT 1,
  created_at     INTEGER NOT NULL,
  updated_at     INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS _fs_events (
  run_id       TEXT NOT NULL,
  seq          INTEGER NOT NULL,
  step_key     TEXT NOT NULL,
  kind         TEXT NOT NULL,
  payload_ref  TEXT,
  payload_raw  BLOB,
  evt_raw      BLOB NOT NULL,
  meta_json    TEXT,
  created_at   INTEGER NOT NULL,
  PRIMARY KEY (run_id, seq)
);

CREATE TABLE IF NOT EXISTS _fs_blobs (
  hash       TEXT PRIMARY KEY,
  raw_len    INTEGER NOT NULL,
  data_zstd  BLOB NOT NULL,
  created_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS _fs_wake_index (
  wake_at_ms  INTEGER NOT NULL,
  run_id      TEXT NOT NULL,
  PRIMARY KEY (wake_at_ms, run_id)
);
"#;

/// Embedded local SQLite `TapeStore` matching the schema in `docs/wire-format-v1.md`.
#[derive(Clone)]
pub struct SqliteStore {
    conn: Arc<Mutex<Connection>>,
}

impl SqliteStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let p = path.as_ref();
        if let Some(parent) = p.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    ForkstepError::Storage(format!("failed to create db dir: {e}"))
                })?;
            }
        }
        let conn = Connection::open(p)
            .map_err(|e| ForkstepError::Storage(format!("sqlite open error: {e}")))?;
        Self::init(conn)
    }

    pub fn in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()
            .map_err(|e| ForkstepError::Storage(format!("sqlite in-memory error: {e}")))?;
        Self::init(conn)
    }

    fn init(conn: Connection) -> Result<Self> {
        conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;")
            .map_err(|e| ForkstepError::Storage(format!("sqlite pragma error: {e}")))?;
        conn.execute_batch(SCHEMA_SQL)
            .map_err(|e| ForkstepError::Storage(format!("sqlite schema error: {e}")))?;
        // Safe migrations for databases created before wake_at_ms / blob created_at were added
        let _ = conn.execute("ALTER TABLE _fs_runs ADD COLUMN wake_at_ms INTEGER", []);
        let _ = conn.execute(
            "ALTER TABLE _fs_blobs ADD COLUMN created_at INTEGER NOT NULL DEFAULT 0",
            [],
        );
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    fn status_to_str(s: RunStatus) -> &'static str {
        match s {
            RunStatus::Running => "running",
            RunStatus::Suspended => "suspended",
            RunStatus::Completed => "completed",
            RunStatus::Failed => "failed",
            RunStatus::Cancelled => "cancelled",
        }
    }

    fn str_to_status(s: &str) -> RunStatus {
        match s {
            "suspended" => RunStatus::Suspended,
            "completed" => RunStatus::Completed,
            "failed" => RunStatus::Failed,
            "cancelled" => RunStatus::Cancelled,
            _ => RunStatus::Running,
        }
    }
}

#[async_trait::async_trait]
impl TapeStore for SqliteStore {
    async fn get_head(&self, run_id: &str) -> Result<Option<(RunHead, String)>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| ForkstepError::Storage("sqlite lock poisoned".into()))?;
        let row = conn
            .query_row(
                "SELECT run_id, parent_run_id, fork_seq, status, latest_seq, lease_owner, lease_expires, wake_at_ms, overrides_json, etag_version, created_at, updated_at
                 FROM _fs_runs WHERE run_id = ?1",
                params![run_id],
                |r| {
                    let run_id: String = r.get(0)?;
                    let parent_run_id: Option<String> = r.get(1)?;
                    let fork_seq: Option<i64> = r.get(2)?;
                    let status_s: String = r.get(3)?;
                    let latest_seq: i64 = r.get(4)?;
                    let lease_owner: Option<String> = r.get(5)?;
                    let lease_expires: Option<i64> = r.get(6)?;
                    let wake_at_ms: Option<i64> = r.get(7)?;
                    let overrides_json: Option<String> = r.get(8)?;
                    let etag_version: i64 = r.get(9)?;
                    let created_at: i64 = r.get(10)?;
                    let updated_at: i64 = r.get(11)?;
                    Ok((
                        run_id,
                        parent_run_id,
                        fork_seq,
                        status_s,
                        latest_seq,
                        lease_owner,
                        lease_expires,
                        wake_at_ms,
                        overrides_json,
                        etag_version,
                        created_at,
                        updated_at,
                    ))
                },
            )
            .optional()
            .map_err(|e| ForkstepError::Storage(format!("sqlite get_head error: {e}")))?;

        let Some((
            run_id,
            parent_run_id,
            fork_seq,
            status_s,
            latest_seq,
            lease_owner,
            lease_expires,
            wake_at_ms,
            overrides_json,
            etag_version,
            created_at,
            updated_at,
        )) = row
        else {
            return Ok(None);
        };

        let parent = match (parent_run_id, fork_seq) {
            (Some(pid), Some(fseq)) => Some(ForkParent {
                run_id: pid,
                fork_seq: fseq as u64,
            }),
            _ => None,
        };
        let lease = match (lease_owner, lease_expires) {
            (Some(owner_id), Some(expires_at_ms)) => Some(RunLease {
                owner_id,
                expires_at_ms,
            }),
            _ => None,
        };
        let overrides: BTreeMap<String, EventPayload> = match overrides_json {
            Some(j) if !j.is_empty() => serde_json::from_str(&j)
                .map_err(|e| ForkstepError::CorruptTape(format!("invalid overrides_json: {e}")))?,
            _ => BTreeMap::new(),
        };

        Ok(Some((
            RunHead {
                spec_version: forkstep_core::SPEC_VERSION,
                run_id,
                status: Self::str_to_status(&status_s),
                parent,
                overrides,
                latest_seq: latest_seq as u64,
                lease,
                wake_at_ms,
                created_at_ms: created_at,
                updated_at_ms: updated_at,
            },
            etag_version.to_string(),
        )))
    }

    async fn put_head_cas(&self, head: &RunHead, expected_etag: Option<&str>) -> Result<String> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| ForkstepError::Storage("sqlite lock poisoned".into()))?;
        let tx = conn
            .transaction()
            .map_err(|e| ForkstepError::Storage(format!("sqlite tx error: {e}")))?;

        let parent_id = head.parent.as_ref().map(|p| p.run_id.as_str());
        let fork_seq = head.parent.as_ref().map(|p| p.fork_seq as i64);
        let lease_owner = head.lease.as_ref().map(|l| l.owner_id.as_str());
        let lease_expires = head.lease.as_ref().map(|l| l.expires_at_ms);
        let overrides_json = if head.overrides.is_empty() {
            None
        } else {
            Some(
                serde_json::to_string(&head.overrides)
                    .map_err(|e| ForkstepError::InvalidArgument(e.to_string()))?,
            )
        };
        let status_s = Self::status_to_str(head.status);

        let new_etag = match expected_etag {
            None => {
                let inserted = tx
                    .execute(
                        "INSERT OR IGNORE INTO _fs_runs
                         (run_id, parent_run_id, fork_seq, status, latest_seq, lease_owner, lease_expires, wake_at_ms, overrides_json, etag_version, created_at, updated_at)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 1, ?10, ?11)",
                        params![
                            head.run_id,
                            parent_id,
                            fork_seq,
                            status_s,
                            head.latest_seq as i64,
                            lease_owner,
                            lease_expires,
                            head.wake_at_ms,
                            overrides_json,
                            head.created_at_ms,
                            head.updated_at_ms,
                        ],
                    )
                    .map_err(|e| ForkstepError::Storage(format!("sqlite insert head error: {e}")))?;
                if inserted == 0 {
                    let owner: Option<String> = tx
                        .query_row(
                            "SELECT lease_owner FROM _fs_runs WHERE run_id = ?1",
                            params![head.run_id],
                            |r| r.get(0),
                        )
                        .optional()
                        .unwrap_or(None)
                        .flatten();
                    return Err(ForkstepError::LeaseHeld {
                        run_id: head.run_id.clone(),
                        owner: owner.unwrap_or_else(|| "existing-run".into()),
                    });
                }
                1i64
            }
            Some(exp_str) => {
                let exp_ver: i64 = exp_str.parse().map_err(|_| ForkstepError::LeaseHeld {
                    run_id: head.run_id.clone(),
                    owner: "cas-conflict".into(),
                })?;
                let next_ver = exp_ver + 1;
                let updated = tx
                    .execute(
                        "UPDATE _fs_runs
                         SET parent_run_id = ?2, fork_seq = ?3, status = ?4, latest_seq = ?5,
                             lease_owner = ?6, lease_expires = ?7, wake_at_ms = ?8, overrides_json = ?9,
                             etag_version = ?10, updated_at = ?11
                         WHERE run_id = ?1 AND etag_version = ?12",
                        params![
                            head.run_id,
                            parent_id,
                            fork_seq,
                            status_s,
                            head.latest_seq as i64,
                            lease_owner,
                            lease_expires,
                            head.wake_at_ms,
                            overrides_json,
                            next_ver,
                            head.updated_at_ms,
                            exp_ver,
                        ],
                    )
                    .map_err(|e| ForkstepError::Storage(format!("sqlite update head error: {e}")))?;
                if updated == 0 {
                    let owner: Option<String> = tx
                        .query_row(
                            "SELECT lease_owner FROM _fs_runs WHERE run_id = ?1",
                            params![head.run_id],
                            |r| r.get(0),
                        )
                        .optional()
                        .unwrap_or(None)
                        .flatten();
                    return Err(ForkstepError::LeaseHeld {
                        run_id: head.run_id.clone(),
                        owner: owner.unwrap_or_else(|| "cas-conflict".into()),
                    });
                }
                next_ver
            }
        };

        tx.commit()
            .map_err(|e| ForkstepError::Storage(format!("sqlite commit error: {e}")))?;
        Ok(new_etag.to_string())
    }

    async fn append_event(&self, run_id: &str, seq: u64, raw_evt_bytes: Vec<u8>) -> Result<()> {
        let ev = decode_event(&raw_evt_bytes)?;
        let (payload_ref, payload_raw): (Option<String>, Option<Vec<u8>>) = match &ev.payload {
            Some(EventPayload::BlobRef { hash, .. }) => (Some(hash.clone()), None),
            Some(EventPayload::InlineCbor { bytes }) => (None, Some(bytes.clone())),
            None => (None, None),
        };
        let meta_json = serde_json::json!({
            "attempt": ev.attempt,
            "started_at_ms": ev.started_at_ms,
            "finished_at_ms": ev.finished_at_ms,
            "metrics": ev.metrics,
        })
        .to_string();

        let conn = self
            .conn
            .lock()
            .map_err(|_| ForkstepError::Storage("sqlite lock poisoned".into()))?;
        let inserted = conn
            .execute(
                "INSERT OR IGNORE INTO _fs_events
                 (run_id, seq, step_key, kind, payload_ref, payload_raw, evt_raw, meta_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    run_id,
                    seq as i64,
                    ev.step_key,
                    ev.kind.as_str(),
                    payload_ref,
                    payload_raw,
                    raw_evt_bytes,
                    meta_json,
                    ev.finished_at_ms,
                ],
            )
            .map_err(|e| ForkstepError::Storage(format!("sqlite append_event error: {e}")))?;

        if inserted == 0 {
            let existing: Vec<u8> = conn
                .query_row(
                    "SELECT evt_raw FROM _fs_events WHERE run_id = ?1 AND seq = ?2",
                    params![run_id, seq as i64],
                    |r| r.get(0),
                )
                .map_err(|e| ForkstepError::Storage(format!("sqlite check event error: {e}")))?;
            if existing != raw_evt_bytes {
                return Err(ForkstepError::CorruptTape(format!(
                    "immutable event conflict for run `{run_id}` seq {seq}"
                )));
            }
        }
        Ok(())
    }

    async fn load_events(&self, run_id: &str, max_seq: Option<u64>) -> Result<Vec<Vec<u8>>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| ForkstepError::Storage("sqlite lock poisoned".into()))?;
        let mut out = Vec::new();
        if let Some(m) = max_seq {
            let mut stmt = conn
                .prepare(
                    "SELECT evt_raw FROM _fs_events WHERE run_id = ?1 AND seq <= ?2 ORDER BY seq ASC",
                )
                .map_err(|e| ForkstepError::Storage(format!("sqlite prepare error: {e}")))?;
            let rows = stmt
                .query_map(params![run_id, m as i64], |r| r.get::<_, Vec<u8>>(0))
                .map_err(|e| ForkstepError::Storage(format!("sqlite query error: {e}")))?;
            for row in rows {
                out.push(row.map_err(|e| ForkstepError::Storage(e.to_string()))?);
            }
        } else {
            let mut stmt = conn
                .prepare("SELECT evt_raw FROM _fs_events WHERE run_id = ?1 ORDER BY seq ASC")
                .map_err(|e| ForkstepError::Storage(format!("sqlite prepare error: {e}")))?;
            let rows = stmt
                .query_map(params![run_id], |r| r.get::<_, Vec<u8>>(0))
                .map_err(|e| ForkstepError::Storage(format!("sqlite query error: {e}")))?;
            for row in rows {
                out.push(row.map_err(|e| ForkstepError::Storage(e.to_string()))?);
            }
        }
        Ok(out)
    }

    async fn put_blob(&self, hash: &str, raw_len: u64, data_zstd: Vec<u8>) -> Result<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| ForkstepError::Storage("sqlite lock poisoned".into()))?;
        let created_at = crate::wall_clock_ms();
        conn.execute(
            "INSERT OR IGNORE INTO _fs_blobs (hash, raw_len, data_zstd, created_at) VALUES (?1, ?2, ?3, ?4)",
            params![hash, raw_len as i64, data_zstd, created_at],
        )
        .map_err(|e| ForkstepError::Storage(format!("sqlite put_blob error: {e}")))?;
        Ok(())
    }

    async fn get_blob(&self, hash: &str) -> Result<Option<Vec<u8>>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| ForkstepError::Storage("sqlite lock poisoned".into()))?;
        conn.query_row(
            "SELECT data_zstd FROM _fs_blobs WHERE hash = ?1",
            params![hash],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| ForkstepError::Storage(format!("sqlite get_blob error: {e}")))
    }

    async fn list_runs(&self) -> Result<Vec<String>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| ForkstepError::Storage("sqlite lock poisoned".into()))?;
        let mut stmt = conn
            .prepare("SELECT run_id FROM _fs_runs ORDER BY run_id ASC")
            .map_err(|e| ForkstepError::Storage(format!("sqlite list_runs error: {e}")))?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| ForkstepError::Storage(format!("sqlite list_runs query error: {e}")))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| ForkstepError::Storage(e.to_string()))?);
        }
        Ok(out)
    }

    async fn put_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| ForkstepError::Storage("sqlite lock poisoned".into()))?;
        conn.execute(
            "INSERT OR IGNORE INTO _fs_wake_index (wake_at_ms, run_id) VALUES (?1, ?2)",
            params![wake_at_ms, run_id],
        )
        .map_err(|e| ForkstepError::Storage(format!("sqlite put_wake_entry error: {e}")))?;
        Ok(())
    }

    async fn delete_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| ForkstepError::Storage("sqlite lock poisoned".into()))?;
        conn.execute(
            "DELETE FROM _fs_wake_index WHERE wake_at_ms = ?1 AND run_id = ?2",
            params![wake_at_ms, run_id],
        )
        .map_err(|e| ForkstepError::Storage(format!("sqlite delete_wake_entry error: {e}")))?;
        Ok(())
    }

    async fn list_due_runs(&self, now_ms: i64, limit: usize) -> Result<Vec<String>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| ForkstepError::Storage("sqlite lock poisoned".into()))?;
        let mut stmt = conn
            .prepare(
                "SELECT DISTINCT run_id FROM _fs_wake_index
                 WHERE wake_at_ms <= ?1
                 ORDER BY wake_at_ms ASC
                 LIMIT ?2",
            )
            .map_err(|e| ForkstepError::Storage(format!("sqlite list_due_runs error: {e}")))?;
        let rows = stmt
            .query_map(params![now_ms, limit as i64], |r| r.get::<_, String>(0))
            .map_err(|e| ForkstepError::Storage(format!("sqlite list_due_runs query error: {e}")))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| ForkstepError::Storage(e.to_string()))?);
        }
        Ok(out)
    }

    async fn delete_run(&self, run_id: &str) -> Result<()> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| ForkstepError::Storage("sqlite lock poisoned".into()))?;
        let tx = conn
            .transaction()
            .map_err(|e| ForkstepError::Storage(format!("sqlite delete_run tx error: {e}")))?;
        tx.execute("DELETE FROM _fs_wake_index WHERE run_id = ?1", params![run_id])
            .map_err(|e| ForkstepError::Storage(e.to_string()))?;
        tx.execute("DELETE FROM _fs_events WHERE run_id = ?1", params![run_id])
            .map_err(|e| ForkstepError::Storage(e.to_string()))?;
        tx.execute("DELETE FROM _fs_runs WHERE run_id = ?1", params![run_id])
            .map_err(|e| ForkstepError::Storage(e.to_string()))?;
        tx.commit()
            .map_err(|e| ForkstepError::Storage(format!("sqlite delete_run commit error: {e}")))?;
        Ok(())
    }

    async fn list_blobs(&self) -> Result<Vec<String>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| ForkstepError::Storage("sqlite lock poisoned".into()))?;
        let mut stmt = conn
            .prepare("SELECT hash FROM _fs_blobs ORDER BY hash ASC")
            .map_err(|e| ForkstepError::Storage(format!("sqlite list_blobs error: {e}")))?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| ForkstepError::Storage(e.to_string()))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| ForkstepError::Storage(e.to_string()))?);
        }
        Ok(out)
    }

    async fn list_blobs_with_timestamps(&self) -> Result<Vec<(String, Option<i64>)>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| ForkstepError::Storage("sqlite lock poisoned".into()))?;
        let mut stmt = conn
            .prepare("SELECT hash, created_at FROM _fs_blobs ORDER BY hash ASC")
            .map_err(|e| ForkstepError::Storage(format!("sqlite list_blobs error: {e}")))?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))
            .map_err(|e| ForkstepError::Storage(e.to_string()))?;
        let mut out = Vec::new();
        for row in rows {
            let (h, ts) = row.map_err(|e| ForkstepError::Storage(e.to_string()))?;
            out.push((h, Some(ts)));
        }
        Ok(out)
    }

    async fn delete_blob(&self, hash: &str) -> Result<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| ForkstepError::Storage("sqlite lock poisoned".into()))?;
        conn.execute("DELETE FROM _fs_blobs WHERE hash = ?1", params![hash])
            .map_err(|e| ForkstepError::Storage(format!("sqlite delete_blob error: {e}")))?;
        Ok(())
    }
}
