//! Unified top-level Rust facade for **Forkstep**.
//!
//! Matches the cross-language contract in `docs/api-reference.md`:
//! ```no_run
//! # async fn demo() -> forkstep::Result<()> {
//! let runner = forkstep::create_runner(forkstep::RunnerConfig::sqlite("./runs.db")).await?;
//! let out: String = runner.run("job-1", |ctx| async move {
//!     let data: String = ctx.step("fetch", || async { Ok("ok".into()) }).await?;
//!     ctx.step("transform", || {
//!         let d = data.clone();
//!         async move { Ok(d.to_uppercase()) }
//!     }).await
//! }).await?;
//! # Ok(()) }
//! ```

pub use forkstep_core::*;
pub use forkstep_engine::{
    AncestryLink, Clock, ForkHandle, ForkOptions, GcReport, MockClock, PollReport, PruneReport,
    ReplayMode, RetentionPolicy, RetryPolicy, RunTrace, Runner, StepOptions, StepSelector,
    SystemClock, TraceStep, WakePoller, WorkflowContext, DEFAULT_BLOB_GC_MIN_AGE_MS,
};
#[cfg(feature = "postgres")]
pub use forkstep_store::PostgresStore;
pub use forkstep_store::{MemoryStore, S3Store, SqliteStore, TapeStore};

/// Storage backend configuration for `create_runner`.
#[derive(Debug, Clone)]
pub enum StoreConfig {
    Memory,
    Sqlite(String),
    S3(String),
    #[cfg(feature = "postgres")]
    Postgres(String),
}

/// Ergonomic builder configuration matching `docs/api-reference.md`.
#[derive(Debug, Clone)]
pub struct RunnerConfig {
    pub store: StoreConfig,
    pub engine: forkstep_engine::RunnerConfig,
}

impl RunnerConfig {
    pub fn memory() -> Self {
        Self {
            store: StoreConfig::Memory,
            engine: forkstep_engine::RunnerConfig::default(),
        }
    }

    pub fn sqlite(path: impl Into<String>) -> Self {
        Self {
            store: StoreConfig::Sqlite(path.into()),
            engine: forkstep_engine::RunnerConfig::default(),
        }
    }

    pub fn s3(uri: impl Into<String>) -> Self {
        Self {
            store: StoreConfig::S3(uri.into()),
            engine: forkstep_engine::RunnerConfig::default(),
        }
    }

    #[cfg(feature = "postgres")]
    pub fn postgres(uri: impl Into<String>) -> Self {
        Self {
            store: StoreConfig::Postgres(uri.into()),
            engine: forkstep_engine::RunnerConfig::default(),
        }
    }

    pub fn with_encryption(mut self, keyring: KeyRing) -> Self {
        self.engine.encryption = Some(keyring);
        self
    }

    pub fn with_redaction(mut self, policy: RedactionPolicy) -> Self {
        self.engine.redaction = Some(policy);
        self
    }

    pub fn with_inline_threshold(mut self, bytes: usize) -> Self {
        self.engine.inline_threshold_bytes = bytes;
        self
    }

    pub fn with_lease_ttl_ms(mut self, ms: i64) -> Self {
        self.engine.lease_ttl_ms = ms;
        self
    }

    pub fn with_replay_mode(mut self, mode: ReplayMode) -> Self {
        self.engine.replay_mode = mode;
        self
    }

    pub fn with_default_retry(mut self, policy: RetryPolicy) -> Self {
        self.engine.default_retry = policy;
        self
    }
}

/// Type-erased `TapeStore` backing the unified Rust `Runner`.
#[derive(Clone)]
pub enum AnyStore {
    Memory(MemoryStore),
    Sqlite(SqliteStore),
    S3(S3Store),
    #[cfg(feature = "postgres")]
    Postgres(PostgresStore),
}

#[async_trait::async_trait]
impl TapeStore for AnyStore {
    async fn get_head(&self, run_id: &str) -> Result<Option<(RunHead, String)>> {
        match self {
            AnyStore::Memory(s) => s.get_head(run_id).await,
            AnyStore::Sqlite(s) => s.get_head(run_id).await,
            AnyStore::S3(s) => s.get_head(run_id).await,
            #[cfg(feature = "postgres")]
            AnyStore::Postgres(s) => s.get_head(run_id).await,
        }
    }

    async fn put_head_cas(&self, head: &RunHead, expected_etag: Option<&str>) -> Result<String> {
        match self {
            AnyStore::Memory(s) => s.put_head_cas(head, expected_etag).await,
            AnyStore::Sqlite(s) => s.put_head_cas(head, expected_etag).await,
            AnyStore::S3(s) => s.put_head_cas(head, expected_etag).await,
            #[cfg(feature = "postgres")]
            AnyStore::Postgres(s) => s.put_head_cas(head, expected_etag).await,
        }
    }

    async fn append_event(&self, run_id: &str, seq: u64, raw_evt_bytes: Vec<u8>) -> Result<()> {
        match self {
            AnyStore::Memory(s) => s.append_event(run_id, seq, raw_evt_bytes).await,
            AnyStore::Sqlite(s) => s.append_event(run_id, seq, raw_evt_bytes).await,
            AnyStore::S3(s) => s.append_event(run_id, seq, raw_evt_bytes).await,
            #[cfg(feature = "postgres")]
            AnyStore::Postgres(s) => s.append_event(run_id, seq, raw_evt_bytes).await,
        }
    }

    async fn load_events(&self, run_id: &str, max_seq: Option<u64>) -> Result<Vec<Vec<u8>>> {
        match self {
            AnyStore::Memory(s) => s.load_events(run_id, max_seq).await,
            AnyStore::Sqlite(s) => s.load_events(run_id, max_seq).await,
            AnyStore::S3(s) => s.load_events(run_id, max_seq).await,
            #[cfg(feature = "postgres")]
            AnyStore::Postgres(s) => s.load_events(run_id, max_seq).await,
        }
    }

    async fn put_blob(&self, hash: &str, raw_len: u64, data_zstd: Vec<u8>) -> Result<()> {
        match self {
            AnyStore::Memory(s) => s.put_blob(hash, raw_len, data_zstd).await,
            AnyStore::Sqlite(s) => s.put_blob(hash, raw_len, data_zstd).await,
            AnyStore::S3(s) => s.put_blob(hash, raw_len, data_zstd).await,
            #[cfg(feature = "postgres")]
            AnyStore::Postgres(s) => s.put_blob(hash, raw_len, data_zstd).await,
        }
    }

    async fn get_blob(&self, hash: &str) -> Result<Option<Vec<u8>>> {
        match self {
            AnyStore::Memory(s) => s.get_blob(hash).await,
            AnyStore::Sqlite(s) => s.get_blob(hash).await,
            AnyStore::S3(s) => s.get_blob(hash).await,
            #[cfg(feature = "postgres")]
            AnyStore::Postgres(s) => s.get_blob(hash).await,
        }
    }

    async fn list_runs(&self) -> Result<Vec<String>> {
        match self {
            AnyStore::Memory(s) => s.list_runs().await,
            AnyStore::Sqlite(s) => s.list_runs().await,
            AnyStore::S3(s) => s.list_runs().await,
            #[cfg(feature = "postgres")]
            AnyStore::Postgres(s) => s.list_runs().await,
        }
    }

    async fn put_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        match self {
            AnyStore::Memory(s) => s.put_wake_entry(wake_at_ms, run_id).await,
            AnyStore::Sqlite(s) => s.put_wake_entry(wake_at_ms, run_id).await,
            AnyStore::S3(s) => s.put_wake_entry(wake_at_ms, run_id).await,
            #[cfg(feature = "postgres")]
            AnyStore::Postgres(s) => s.put_wake_entry(wake_at_ms, run_id).await,
        }
    }

    async fn delete_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        match self {
            AnyStore::Memory(s) => s.delete_wake_entry(wake_at_ms, run_id).await,
            AnyStore::Sqlite(s) => s.delete_wake_entry(wake_at_ms, run_id).await,
            AnyStore::S3(s) => s.delete_wake_entry(wake_at_ms, run_id).await,
            #[cfg(feature = "postgres")]
            AnyStore::Postgres(s) => s.delete_wake_entry(wake_at_ms, run_id).await,
        }
    }

    async fn list_due_runs(&self, now_ms: i64, limit: usize) -> Result<Vec<String>> {
        match self {
            AnyStore::Memory(s) => s.list_due_runs(now_ms, limit).await,
            AnyStore::Sqlite(s) => s.list_due_runs(now_ms, limit).await,
            AnyStore::S3(s) => s.list_due_runs(now_ms, limit).await,
            #[cfg(feature = "postgres")]
            AnyStore::Postgres(s) => s.list_due_runs(now_ms, limit).await,
        }
    }

    async fn delete_run(&self, run_id: &str) -> Result<()> {
        match self {
            AnyStore::Memory(s) => s.delete_run(run_id).await,
            AnyStore::Sqlite(s) => s.delete_run(run_id).await,
            AnyStore::S3(s) => s.delete_run(run_id).await,
            #[cfg(feature = "postgres")]
            AnyStore::Postgres(s) => s.delete_run(run_id).await,
        }
    }

    async fn list_blobs(&self) -> Result<Vec<String>> {
        match self {
            AnyStore::Memory(s) => s.list_blobs().await,
            AnyStore::Sqlite(s) => s.list_blobs().await,
            AnyStore::S3(s) => s.list_blobs().await,
            #[cfg(feature = "postgres")]
            AnyStore::Postgres(s) => s.list_blobs().await,
        }
    }

    async fn list_blobs_with_timestamps(&self) -> Result<Vec<(String, Option<i64>)>> {
        match self {
            AnyStore::Memory(s) => s.list_blobs_with_timestamps().await,
            AnyStore::Sqlite(s) => s.list_blobs_with_timestamps().await,
            AnyStore::S3(s) => s.list_blobs_with_timestamps().await,
            #[cfg(feature = "postgres")]
            AnyStore::Postgres(s) => s.list_blobs_with_timestamps().await,
        }
    }

    async fn delete_blob(&self, hash: &str) -> Result<()> {
        match self {
            AnyStore::Memory(s) => s.delete_blob(hash).await,
            AnyStore::Sqlite(s) => s.delete_blob(hash).await,
            AnyStore::S3(s) => s.delete_blob(hash).await,
            #[cfg(feature = "postgres")]
            AnyStore::Postgres(s) => s.delete_blob(hash).await,
        }
    }
}

/// Construct a unified Forkstep runner from a `RunnerConfig`.
pub async fn create_runner(config: RunnerConfig) -> Result<Runner<AnyStore>> {
    let store = match config.store {
        StoreConfig::Memory => AnyStore::Memory(MemoryStore::new()),
        StoreConfig::Sqlite(path) => {
            if path == ":memory:" {
                AnyStore::Sqlite(SqliteStore::in_memory()?)
            } else {
                AnyStore::Sqlite(SqliteStore::open(path)?)
            }
        }
        StoreConfig::S3(uri) => AnyStore::S3(S3Store::from_uri(&uri)?),
        #[cfg(feature = "postgres")]
        StoreConfig::Postgres(uri) => AnyStore::Postgres(PostgresStore::connect(&uri).await?),
    };
    Ok(Runner::new(store, config.engine))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn api_reference_rust_quickstart_works() {
        let runner = create_runner(RunnerConfig::sqlite(":memory:"))
            .await
            .unwrap();

        let out: String = runner
            .run("job-1", |ctx| async move {
                let data: String = ctx.step("fetch", || async { Ok("payload".into()) }).await?;
                ctx.step("transform", || {
                    let d = data.clone();
                    async move { Ok(d.to_uppercase()) }
                })
                .await
            })
            .await
            .unwrap();
        assert_eq!(out, "PAYLOAD");

        runner
            .fork("job-1", ForkOptions::from_name("transform", "job-1-v2"))
            .await
            .unwrap();

        let alt: String = runner
            .run("job-1-v2", |ctx| async move {
                let data: String = ctx
                    .step("fetch", || async {
                        Err::<String, _>(ForkstepError::Storage("must replay".into()))
                    })
                    .await?;
                ctx.step("transform", || {
                    let d = data.clone();
                    async move { Ok(format!("v2:{d}")) }
                })
                .await
            })
            .await
            .unwrap();
        assert_eq!(alt, "v2:payload");

        let trace = runner.inspect("job-1-v2").await.unwrap();
        assert_eq!(trace.ancestry.len(), 2);
        assert_eq!(trace.status, RunStatus::Completed);
    }

    #[tokio::test]
    async fn builder_options_memory_sqlite_reopen_and_invalid_s3() {
        // Memory runner + builder options
        let mem = create_runner(
            RunnerConfig::memory()
                .with_inline_threshold(64)
                .with_lease_ttl_ms(15_000)
                .with_replay_mode(ReplayMode::Lenient)
                .with_default_retry(RetryPolicy {
                    max_attempts: 2,
                    initial_ms: 1,
                    backoff: 1.0,
                    jitter: false,
                }),
        )
        .await
        .unwrap();
        let big = "x".repeat(256);
        let big_c = big.clone();
        let res: String = mem
            .run("mem-1", |ctx| async move {
                let b = big_c.clone();
                ctx.step("big", move || {
                    let b2 = b.clone();
                    async move { Ok(b2) }
                })
                .await
            })
            .await
            .unwrap();
        assert_eq!(res, big);
        let trace = mem.inspect("mem-1").await.unwrap();
        assert!(trace
            .steps
            .iter()
            .any(|s| s.payload_kind.as_deref() == Some("blob_ref")));

        // Invalid S3 URI fails loudly
        assert_eq!(
            create_runner(RunnerConfig::s3("http://bad-scheme/b"))
                .await
                .err()
                .unwrap()
                .code(),
            "ERR_INVALID_ARGUMENT"
        );

        // File-backed SQLite reopen persists run history
        let db_path = std::env::temp_dir().join(format!(
            "forkstep-facade-{}.db",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&db_path);
        let p = db_path.to_string_lossy().to_string();

        let r1 = create_runner(RunnerConfig::sqlite(&p)).await.unwrap();
        let _: String = r1
            .run("persisted", |ctx| async move {
                ctx.step("s1", || async { Ok("saved".into()) }).await
            })
            .await
            .unwrap();
        drop(r1);

        let r2 = create_runner(RunnerConfig::sqlite(&p)).await.unwrap();
        let replayed: String = r2
            .run("persisted", |ctx| async move {
                ctx.step("s1", || async {
                    Err::<String, _>(ForkstepError::Storage("must replay".into()))
                })
                .await
            })
            .await
            .unwrap();
        assert_eq!(replayed, "saved");
        assert_eq!(r2.list_runs().await.unwrap(), vec!["persisted"]);

        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{p}{suffix}"));
        }
    }
}
