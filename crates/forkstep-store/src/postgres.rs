use std::collections::BTreeMap;
use std::sync::Arc;

use forkstep_core::{
    decode_event, EventPayload, ForkParent, ForkstepError, Result, RunHead, RunLease, RunStatus,
};
use tokio::sync::Mutex;
use tokio_postgres::{Client, NoTls};

use crate::TapeStore;

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS _fs_runs (
  run_id         TEXT PRIMARY KEY,
  parent_run_id  TEXT,
  fork_seq       BIGINT,
  status         TEXT NOT NULL,
  latest_seq     BIGINT NOT NULL DEFAULT 0,
  lease_owner    TEXT,
  lease_expires  BIGINT,
  wake_at_ms     BIGINT,
  overrides_json TEXT,
  etag_version   BIGINT NOT NULL DEFAULT 1,
  created_at     BIGINT NOT NULL,
  updated_at     BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS _fs_events (
  run_id       TEXT NOT NULL,
  seq          BIGINT NOT NULL,
  step_key     TEXT NOT NULL,
  kind         TEXT NOT NULL,
  payload_ref  TEXT,
  payload_raw  BYTEA,
  evt_raw      BYTEA NOT NULL,
  meta_json    TEXT,
  created_at   BIGINT NOT NULL,
  PRIMARY KEY (run_id, seq)
);

CREATE TABLE IF NOT EXISTS _fs_blobs (
  hash       TEXT PRIMARY KEY,
  raw_len    BIGINT NOT NULL,
  data_zstd  BYTEA NOT NULL,
  created_at BIGINT NOT NULL DEFAULT 0
);
ALTER TABLE _fs_blobs ADD COLUMN IF NOT EXISTS created_at BIGINT NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS _fs_wake_index (
  wake_at_ms  BIGINT NOT NULL,
  run_id      TEXT NOT NULL,
  PRIMARY KEY (wake_at_ms, run_id)
);
"#;

/// PostgreSQL-backed `TapeStore` with transactional `etag_version` CAS leasing,
/// indexed wake scheduling, lifecycle deletion, and blob garbage collection.
#[derive(Clone)]
pub struct PostgresStore {
    client: Arc<Mutex<Client>>,
}

impl PostgresStore {
    /// Connect to Postgres (`postgres://user:pass@host:5432/db`) and ensure schema exists.
    pub async fn connect(uri: &str) -> Result<Self> {
        let (client, connection) = tokio_postgres::connect(uri, NoTls)
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres connect error: {e}")))?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(SCHEMA_SQL)
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres schema error: {e}")))?;
        Ok(Self {
            client: Arc::new(Mutex::new(client)),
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
impl TapeStore for PostgresStore {
    async fn get_head(&self, run_id: &str) -> Result<Option<(RunHead, String)>> {
        let client = self.client.lock().await;
        let row = client
            .query_opt(
                "SELECT run_id, parent_run_id, fork_seq, status, latest_seq, lease_owner, lease_expires, wake_at_ms, overrides_json, etag_version, created_at, updated_at
                 FROM _fs_runs WHERE run_id = $1",
                &[&run_id],
            )
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres get_head error: {e}")))?;

        let Some(r) = row else {
            return Ok(None);
        };

        let parent = match (
            r.get::<_, Option<String>>(1),
            r.get::<_, Option<i64>>(2),
        ) {
            (Some(pid), Some(fseq)) => Some(ForkParent {
                run_id: pid,
                fork_seq: fseq as u64,
            }),
            _ => None,
        };
        let lease = match (
            r.get::<_, Option<String>>(5),
            r.get::<_, Option<i64>>(6),
        ) {
            (Some(owner_id), Some(expires_at_ms)) => Some(RunLease {
                owner_id,
                expires_at_ms,
            }),
            _ => None,
        };
        let overrides: BTreeMap<String, EventPayload> = match r.get::<_, Option<String>>(8) {
            Some(j) if !j.is_empty() => serde_json::from_str(&j)
                .map_err(|e| ForkstepError::CorruptTape(format!("invalid overrides_json: {e}")))?,
            _ => BTreeMap::new(),
        };
        let etag: i64 = r.get(9);

        Ok(Some((
            RunHead {
                spec_version: forkstep_core::SPEC_VERSION,
                run_id: r.get(0),
                status: Self::str_to_status(&r.get::<_, String>(3)),
                parent,
                overrides,
                latest_seq: r.get::<_, i64>(4) as u64,
                lease,
                wake_at_ms: r.get(7),
                created_at_ms: r.get(10),
                updated_at_ms: r.get(11),
            },
            etag.to_string(),
        )))
    }

    async fn put_head_cas(&self, head: &RunHead, expected_etag: Option<&str>) -> Result<String> {
        let mut client = self.client.lock().await;
        let tx = client
            .transaction()
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres tx error: {e}")))?;

        let parent_id = head.parent.as_ref().map(|p| p.run_id.clone());
        let fork_seq = head.parent.as_ref().map(|p| p.fork_seq as i64);
        let lease_owner = head.lease.as_ref().map(|l| l.owner_id.clone());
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
        let latest_seq = head.latest_seq as i64;

        let new_etag = match expected_etag {
            None => {
                let inserted = tx
                    .execute(
                        "INSERT INTO _fs_runs
                         (run_id, parent_run_id, fork_seq, status, latest_seq, lease_owner, lease_expires, wake_at_ms, overrides_json, etag_version, created_at, updated_at)
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 1, $10, $11)
                         ON CONFLICT (run_id) DO NOTHING",
                        &[
                            &head.run_id,
                            &parent_id,
                            &fork_seq,
                            &status_s,
                            &latest_seq,
                            &lease_owner,
                            &lease_expires,
                            &head.wake_at_ms,
                            &overrides_json,
                            &head.created_at_ms,
                            &head.updated_at_ms,
                        ],
                    )
                    .await
                    .map_err(|e| ForkstepError::Storage(format!("postgres insert head error: {e}")))?;
                if inserted == 0 {
                    let owner = tx
                        .query_opt(
                            "SELECT lease_owner FROM _fs_runs WHERE run_id = $1",
                            &[&head.run_id],
                        )
                        .await
                        .ok()
                        .flatten()
                        .and_then(|r| r.get::<_, Option<String>>(0))
                        .unwrap_or_else(|| "existing-run".into());
                    return Err(ForkstepError::LeaseHeld {
                        run_id: head.run_id.clone(),
                        owner,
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
                         SET parent_run_id = $2, fork_seq = $3, status = $4, latest_seq = $5,
                             lease_owner = $6, lease_expires = $7, wake_at_ms = $8, overrides_json = $9,
                             etag_version = $10, updated_at = $11
                         WHERE run_id = $1 AND etag_version = $12",
                        &[
                            &head.run_id,
                            &parent_id,
                            &fork_seq,
                            &status_s,
                            &latest_seq,
                            &lease_owner,
                            &lease_expires,
                            &head.wake_at_ms,
                            &overrides_json,
                            &next_ver,
                            &head.updated_at_ms,
                            &exp_ver,
                        ],
                    )
                    .await
                    .map_err(|e| ForkstepError::Storage(format!("postgres update head error: {e}")))?;
                if updated == 0 {
                    let owner = tx
                        .query_opt(
                            "SELECT lease_owner FROM _fs_runs WHERE run_id = $1",
                            &[&head.run_id],
                        )
                        .await
                        .ok()
                        .flatten()
                        .and_then(|r| r.get::<_, Option<String>>(0))
                        .unwrap_or_else(|| "cas-conflict".into());
                    return Err(ForkstepError::LeaseHeld {
                        run_id: head.run_id.clone(),
                        owner,
                    });
                }
                next_ver
            }
        };

        tx.commit()
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres commit error: {e}")))?;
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
        let seq_i = seq as i64;
        let kind_s = ev.kind.as_str();

        let client = self.client.lock().await;
        let inserted = client
            .execute(
                "INSERT INTO _fs_events
                 (run_id, seq, step_key, kind, payload_ref, payload_raw, evt_raw, meta_json, created_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                 ON CONFLICT (run_id, seq) DO NOTHING",
                &[
                    &run_id,
                    &seq_i,
                    &ev.step_key,
                    &kind_s,
                    &payload_ref,
                    &payload_raw,
                    &raw_evt_bytes,
                    &meta_json,
                    &ev.finished_at_ms,
                ],
            )
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres append_event error: {e}")))?;

        if inserted == 0 {
            let existing: Vec<u8> = client
                .query_one(
                    "SELECT evt_raw FROM _fs_events WHERE run_id = $1 AND seq = $2",
                    &[&run_id, &seq_i],
                )
                .await
                .map_err(|e| ForkstepError::Storage(format!("postgres check event error: {e}")))?
                .get(0);
            if existing != raw_evt_bytes {
                return Err(ForkstepError::CorruptTape(format!(
                    "immutable event conflict for run `{run_id}` seq {seq}"
                )));
            }
        }
        Ok(())
    }

    async fn load_events(&self, run_id: &str, max_seq: Option<u64>) -> Result<Vec<Vec<u8>>> {
        let client = self.client.lock().await;
        let rows = if let Some(m) = max_seq {
            let m_i = m as i64;
            client
                .query(
                    "SELECT evt_raw FROM _fs_events WHERE run_id = $1 AND seq <= $2 ORDER BY seq ASC",
                    &[&run_id, &m_i],
                )
                .await
        } else {
            client
                .query(
                    "SELECT evt_raw FROM _fs_events WHERE run_id = $1 ORDER BY seq ASC",
                    &[&run_id],
                )
                .await
        }
        .map_err(|e| ForkstepError::Storage(format!("postgres load_events error: {e}")))?;
        Ok(rows.into_iter().map(|r| r.get(0)).collect())
    }

    async fn put_blob(&self, hash: &str, raw_len: u64, data_zstd: Vec<u8>) -> Result<()> {
        let client = self.client.lock().await;
        let rl = raw_len as i64;
        let created_at = crate::wall_clock_ms();
        client
            .execute(
                "INSERT INTO _fs_blobs (hash, raw_len, data_zstd, created_at) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (hash) DO NOTHING",
                &[&hash, &rl, &data_zstd, &created_at],
            )
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres put_blob error: {e}")))?;
        Ok(())
    }

    async fn get_blob(&self, hash: &str) -> Result<Option<Vec<u8>>> {
        let client = self.client.lock().await;
        let row = client
            .query_opt("SELECT data_zstd FROM _fs_blobs WHERE hash = $1", &[&hash])
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres get_blob error: {e}")))?;
        Ok(row.map(|r| r.get(0)))
    }

    async fn list_runs(&self) -> Result<Vec<String>> {
        let client = self.client.lock().await;
        let rows = client
            .query("SELECT run_id FROM _fs_runs ORDER BY run_id ASC", &[])
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres list_runs error: {e}")))?;
        Ok(rows.into_iter().map(|r| r.get(0)).collect())
    }

    async fn put_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        let client = self.client.lock().await;
        client
            .execute(
                "INSERT INTO _fs_wake_index (wake_at_ms, run_id) VALUES ($1, $2)
                 ON CONFLICT (wake_at_ms, run_id) DO NOTHING",
                &[&wake_at_ms, &run_id],
            )
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres put_wake_entry error: {e}")))?;
        Ok(())
    }

    async fn delete_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        let client = self.client.lock().await;
        client
            .execute(
                "DELETE FROM _fs_wake_index WHERE wake_at_ms = $1 AND run_id = $2",
                &[&wake_at_ms, &run_id],
            )
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres delete_wake_entry error: {e}")))?;
        Ok(())
    }

    async fn list_due_runs(&self, now_ms: i64, limit: usize) -> Result<Vec<String>> {
        let client = self.client.lock().await;
        let lim = limit as i64;
        let rows = client
            .query(
                "SELECT DISTINCT run_id FROM _fs_wake_index
                 WHERE wake_at_ms <= $1
                 ORDER BY wake_at_ms ASC
                 LIMIT $2",
                &[&now_ms, &lim],
            )
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres list_due_runs error: {e}")))?;
        Ok(rows.into_iter().map(|r| r.get(0)).collect())
    }

    async fn delete_run(&self, run_id: &str) -> Result<()> {
        let mut client = self.client.lock().await;
        let tx = client
            .transaction()
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres delete_run tx error: {e}")))?;
        tx.execute("DELETE FROM _fs_wake_index WHERE run_id = $1", &[&run_id])
            .await
            .map_err(|e| ForkstepError::Storage(e.to_string()))?;
        tx.execute("DELETE FROM _fs_events WHERE run_id = $1", &[&run_id])
            .await
            .map_err(|e| ForkstepError::Storage(e.to_string()))?;
        tx.execute("DELETE FROM _fs_runs WHERE run_id = $1", &[&run_id])
            .await
            .map_err(|e| ForkstepError::Storage(e.to_string()))?;
        tx.commit()
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres delete_run commit error: {e}")))?;
        Ok(())
    }

    async fn list_blobs(&self) -> Result<Vec<String>> {
        let client = self.client.lock().await;
        let rows = client
            .query("SELECT hash FROM _fs_blobs ORDER BY hash ASC", &[])
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres list_blobs error: {e}")))?;
        Ok(rows.into_iter().map(|r| r.get(0)).collect())
    }

    async fn list_blobs_with_timestamps(&self) -> Result<Vec<(String, Option<i64>)>> {
        let client = self.client.lock().await;
        let rows = client
            .query("SELECT hash, created_at FROM _fs_blobs ORDER BY hash ASC", &[])
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres list_blobs error: {e}")))?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get::<_, String>(0), Some(r.get::<_, i64>(1))))
            .collect())
    }

    async fn delete_blob(&self, hash: &str) -> Result<()> {
        let client = self.client.lock().await;
        client
            .execute("DELETE FROM _fs_blobs WHERE hash = $1", &[&hash])
            .await
            .map_err(|e| ForkstepError::Storage(format!("postgres delete_blob error: {e}")))?;
        Ok(())
    }
}
