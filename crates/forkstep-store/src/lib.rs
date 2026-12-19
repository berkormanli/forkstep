pub mod memory;
#[cfg(feature = "postgres")]
pub mod postgres;
#[cfg(feature = "s3")]
pub mod s3;
#[cfg(feature = "sqlite")]
pub mod sqlite;

use forkstep_core::{Result, RunHead};

pub use memory::MemoryStore;
#[cfg(feature = "postgres")]
pub use postgres::PostgresStore;
#[cfg(feature = "s3")]
pub use s3::S3Store;
#[cfg(feature = "sqlite")]
pub use sqlite::SqliteStore;

pub(crate) fn wall_clock_ms() -> i64 {
    #[cfg(not(target_arch = "wasm32"))]
    {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64
    }
    #[cfg(target_arch = "wasm32")]
    {
        0
    }
}

/// Abstract durable tape storage backend supporting Memory, SQLite, S3/R2, and Workers R2.
#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
pub trait TapeStore: Send + Sync {
    /// Load `head.json` and its current ETag/version token, if the run exists.
    async fn get_head(&self, run_id: &str) -> Result<Option<(RunHead, String)>>;

    /// Atomically create (`expected_etag == None`) or replace (`expected_etag == Some(etag)`)
    /// a run's `head.json`, returning the new ETag.
    /// Returns `ForkstepError::LeaseHeld` on CAS precondition failure.
    async fn put_head_cas(&self, head: &RunHead, expected_etag: Option<&str>) -> Result<String>;

    /// Append an immutable encoded `.evt` frame at `seq`.
    /// Re-writing identical bytes for an existing `seq` is idempotent.
    async fn append_event(&self, run_id: &str, seq: u64, raw_evt_bytes: Vec<u8>) -> Result<()>;

    /// Load encoded `.evt` frames ordered by `seq` ascending, up to `max_seq` inclusive.
    async fn load_events(&self, run_id: &str, max_seq: Option<u64>) -> Result<Vec<Vec<u8>>>;

    /// Store a zstd-compressed content-addressed payload blob keyed by BLAKE3 hex hash.
    async fn put_blob(&self, hash: &str, raw_len: u64, data_zstd: Vec<u8>) -> Result<()>;

    /// Fetch a zstd-compressed payload blob by BLAKE3 hex hash.
    async fn get_blob(&self, hash: &str) -> Result<Option<Vec<u8>>>;

    /// List known run IDs in the store.
    async fn list_runs(&self) -> Result<Vec<String>>;

    /// Register a suspended/signaled run in the wake index at `wake_at_ms`.
    async fn put_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()>;

    /// Remove a wake index entry for `(wake_at_ms, run_id)`. Idempotent.
    async fn delete_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()>;

    /// List up to `limit` run IDs whose wake deadline is `<= now_ms`, ordered oldest-first.
    async fn list_due_runs(&self, now_ms: i64, limit: usize) -> Result<Vec<String>>;

    /// Permanently delete a run's head, events, and any wake entries.
    async fn delete_run(&self, run_id: &str) -> Result<()>;

    /// List all content-addressed blob hashes currently stored.
    async fn list_blobs(&self) -> Result<Vec<String>>;

    /// List all content-addressed blob hashes alongside their creation timestamp (epoch ms), when known.
    async fn list_blobs_with_timestamps(&self) -> Result<Vec<(String, Option<i64>)>> {
        Ok(self
            .list_blobs()
            .await?
            .into_iter()
            .map(|h| (h, None))
            .collect())
    }

    /// Permanently delete a content-addressed blob by BLAKE3 hash.
    async fn delete_blob(&self, hash: &str) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use forkstep_core::{encode_blob, encode_event, EventKind, EventMetrics, EventPayload, RunStatus, StepEvent};
    use std::collections::BTreeMap;

    fn mk_event(seq: u64) -> Vec<u8> {
        let ev = StepEvent {
            seq,
            step_key: format!("step-{seq}#0"),
            kind: EventKind::StepCompleted,
            attempt: 1,
            started_at_ms: 1000 + seq as i64,
            finished_at_ms: 1010 + seq as i64,
            input_hash: None,
            payload: Some(EventPayload::InlineCbor {
                bytes: vec![1, 2, 3],
            }),
            error: None,
            wake_at_ms: None,
            signal_name: None,
            metrics: EventMetrics {
                duration_ms: 10,
                custom: BTreeMap::new(),
            },
        };
        encode_event(&ev, true).unwrap()
    }

    async fn run_store_conformance<S: TapeStore>(store: &S) {
        assert!(store.get_head("run-1").await.unwrap().is_none());

        let mut head = RunHead::new("run-1", 1000);
        let etag1 = store.put_head_cas(&head, None).await.unwrap();

        // Creating again with None fails with ERR_LEASE_HELD
        let dup = store.put_head_cas(&head, None).await.unwrap_err();
        assert_eq!(dup.code(), "ERR_LEASE_HELD");

        // Stale ETag fails with ERR_LEASE_HELD
        let stale = store.put_head_cas(&head, Some("stale-etag")).await.unwrap_err();
        assert_eq!(stale.code(), "ERR_LEASE_HELD");

        head.status = RunStatus::Completed;
        head.latest_seq = 2;
        let etag2 = store.put_head_cas(&head, Some(&etag1)).await.unwrap();
        assert_ne!(etag1, etag2);

        let (loaded, loaded_etag) = store.get_head("run-1").await.unwrap().unwrap();
        assert_eq!(loaded.status, RunStatus::Completed);
        assert_eq!(loaded_etag, etag2);

        // Events ordering, idempotency & max_seq filter
        let e1 = mk_event(1);
        let e2 = mk_event(2);
        let e3 = mk_event(3);
        store.append_event("run-1", 2, e2.clone()).await.unwrap();
        store.append_event("run-1", 1, e1.clone()).await.unwrap();
        store.append_event("run-1", 3, e3.clone()).await.unwrap();
        // Idempotent re-append
        store.append_event("run-1", 1, e1.clone()).await.unwrap();

        // Conflicting bytes at existing seq fail with ERR_CORRUPT_TAPE
        let conflict = mk_event(99);
        let conflict_err = store.append_event("run-1", 1, conflict).await.unwrap_err();
        assert_eq!(conflict_err.code(), "ERR_CORRUPT_TAPE");

        // CAS update on non-existent run fails cleanly
        let ghost = RunHead::new("ghost-run", 1000);
        let ghost_err = store.put_head_cas(&ghost, Some("1")).await.unwrap_err();
        assert!(matches!(ghost_err.code(), "ERR_NOT_FOUND" | "ERR_LEASE_HELD"));

        let all = store.load_events("run-1", None).await.unwrap();
        assert_eq!(all, vec![e1.clone(), e2.clone(), e3]);
        let prefix = store.load_events("run-1", Some(2)).await.unwrap();
        assert_eq!(prefix, vec![e1, e2]);

        // Blobs
        let raw = vec![7u8; 20_000];
        let (hash, comp) = encode_blob(&raw).unwrap();
        assert!(store.get_blob(&hash).await.unwrap().is_none());
        store.put_blob(&hash, raw.len() as u64, comp.clone()).await.unwrap();
        assert_eq!(store.get_blob(&hash).await.unwrap().unwrap(), comp);

        assert_eq!(store.list_runs().await.unwrap(), vec!["run-1".to_string()]);

        // Wake index
        store.put_wake_entry(2000, "run-1").await.unwrap();
        store.put_wake_entry(5000, "run-future").await.unwrap();
        assert_eq!(store.list_due_runs(1999, 10).await.unwrap(), Vec::<String>::new());
        assert_eq!(store.list_due_runs(2500, 10).await.unwrap(), vec!["run-1".to_string()]);
        store.delete_wake_entry(2000, "run-1").await.unwrap();
        assert_eq!(store.list_due_runs(2500, 10).await.unwrap(), Vec::<String>::new());

        // Blob listing & deletion
        assert_eq!(store.list_blobs().await.unwrap(), vec![hash.clone()]);
        store.delete_blob(&hash).await.unwrap();
        assert!(store.get_blob(&hash).await.unwrap().is_none());
        assert!(store.list_blobs().await.unwrap().is_empty());

        // Run deletion cleans head, events, and wake entries
        store.put_wake_entry(100, "run-1").await.unwrap();
        store.delete_run("run-1").await.unwrap();
        assert!(store.get_head("run-1").await.unwrap().is_none());
        assert!(store.load_events("run-1", None).await.unwrap().is_empty());
        assert!(store.list_due_runs(100, 10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn memory_store_conformance() {
        let store = MemoryStore::new();
        run_store_conformance(&store).await;
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn sqlite_store_conformance() {
        let store = SqliteStore::in_memory().unwrap();
        run_store_conformance(&store).await;
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn sqlite_file_persistence_and_spec_schema_tables() {
        let db_path = std::env::temp_dir().join(format!(
            "forkstep-store-persist-{}.db",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&db_path);

        let raw_blob = vec![0xABu8; 24_000];
        let (blob_hash, blob_zstd) = encode_blob(&raw_blob).unwrap();
        let ev = mk_event(1);

        {
            let store = SqliteStore::open(&db_path).unwrap();
            let mut head = RunHead::new("persist-1", 42_000);
            head.overrides.insert(
                "s1#0".into(),
                EventPayload::InlineCbor {
                    bytes: vec![9, 8, 7],
                },
            );
            head.latest_seq = 1;
            store.put_head_cas(&head, None).await.unwrap();
            store.append_event("persist-1", 1, ev.clone()).await.unwrap();
            store
                .put_blob(&blob_hash, raw_blob.len() as u64, blob_zstd.clone())
                .await
                .unwrap();
        }

        // Reopen fresh connection and confirm exact recovery
        {
            let reopened = SqliteStore::open(&db_path).unwrap();
            let (head, _etag) = reopened.get_head("persist-1").await.unwrap().unwrap();
            assert_eq!(head.run_id, "persist-1");
            assert_eq!(head.latest_seq, 1);
            assert!(head.overrides.contains_key("s1#0"));
            assert_eq!(reopened.load_events("persist-1", None).await.unwrap(), vec![ev]);
            assert_eq!(reopened.get_blob(&blob_hash).await.unwrap().unwrap(), blob_zstd);
        }

        // Verify wire-format SQLite table names exist verbatim
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        let mut stmt = conn
            .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE '_fs_%' ORDER BY name")
            .unwrap();
        let tables: Vec<String> = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(tables, vec!["_fs_blobs", "_fs_events", "_fs_runs", "_fs_wake_index"]);

        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{}", db_path.display(), suffix));
        }
    }

    #[cfg(feature = "s3")]
    #[tokio::test]
    async fn s3_store_conformance() {
        let inner = std::sync::Arc::new(object_store::memory::InMemory::new());
        let store = S3Store::new(inner, "agent-runs");
        run_store_conformance(&store).await;
    }

    #[cfg(feature = "s3")]
    #[tokio::test]
    async fn s3_store_key_layout_and_uri_validation() {
        use futures::TryStreamExt;
        use object_store::ObjectStore;

        let inner = std::sync::Arc::new(object_store::memory::InMemory::new());
        let store = S3Store::new(inner.clone(), "agent-runs");
        store.ensure_format_metadata().await.unwrap();
        // Idempotent second call
        store.ensure_format_metadata().await.unwrap();

        let head = RunHead::new("r1", 100);
        store.put_head_cas(&head, None).await.unwrap();
        store.append_event("r1", 1, mk_event(1)).await.unwrap();
        let (h, comp) = encode_blob(&[3u8; 1024]).unwrap();
        store.put_blob(&h, 1024, comp).await.unwrap();

        let mut keys: Vec<String> = inner
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.location.to_string())
            .collect();
        keys.sort();

        assert!(keys.contains(&"agent-runs/format.json".to_string()));
        assert!(keys.contains(&"agent-runs/runs/r1/head.json".to_string()));
        assert!(keys.contains(&"agent-runs/runs/r1/tape/00000001.evt".to_string()));
        assert!(keys.contains(&format!("agent-runs/blobs/{}/{h}.blob", &h[..2])));

        // Invalid URI checks
        assert_eq!(
            S3Store::from_uri("http://not-s3/bucket").err().unwrap().code(),
            "ERR_INVALID_ARGUMENT"
        );
        assert_eq!(
            S3Store::from_uri("s3:///no-bucket").err().unwrap().code(),
            "ERR_INVALID_ARGUMENT"
        );
    }
}
