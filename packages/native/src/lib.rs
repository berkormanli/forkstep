use std::collections::BTreeMap;
use std::sync::Arc;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use forkstep_core::{to_canonical_cbor, ForkstepError, Result};
use forkstep_engine::{
    FailDecision, ForkOptions, ReplayMode, RetryPolicy, RunSession, Runner, RunnerConfig,
    StepDecision, StepSelector,
};
use forkstep_store::{MemoryStore, PostgresStore, S3Store, SqliteStore, TapeStore};
use napi_derive::napi;
use serde::Deserialize;
use tokio::sync::Mutex;

enum StoreBackend {
    Memory(MemoryStore),
    Sqlite(SqliteStore),
    S3(S3Store),
    Postgres(PostgresStore),
}

#[async_trait::async_trait]
impl TapeStore for StoreBackend {
    async fn get_head(&self, run_id: &str) -> Result<Option<(forkstep_core::RunHead, String)>> {
        match self {
            StoreBackend::Memory(s) => s.get_head(run_id).await,
            StoreBackend::Sqlite(s) => s.get_head(run_id).await,
            StoreBackend::S3(s) => s.get_head(run_id).await,
            StoreBackend::Postgres(s) => s.get_head(run_id).await,
        }
    }
    async fn put_head_cas(
        &self,
        head: &forkstep_core::RunHead,
        expected_etag: Option<&str>,
    ) -> Result<String> {
        match self {
            StoreBackend::Memory(s) => s.put_head_cas(head, expected_etag).await,
            StoreBackend::Sqlite(s) => s.put_head_cas(head, expected_etag).await,
            StoreBackend::S3(s) => s.put_head_cas(head, expected_etag).await,
            StoreBackend::Postgres(s) => s.put_head_cas(head, expected_etag).await,
        }
    }
    async fn append_event(&self, run_id: &str, seq: u64, raw_evt_bytes: Vec<u8>) -> Result<()> {
        match self {
            StoreBackend::Memory(s) => s.append_event(run_id, seq, raw_evt_bytes).await,
            StoreBackend::Sqlite(s) => s.append_event(run_id, seq, raw_evt_bytes).await,
            StoreBackend::S3(s) => s.append_event(run_id, seq, raw_evt_bytes).await,
            StoreBackend::Postgres(s) => s.append_event(run_id, seq, raw_evt_bytes).await,
        }
    }
    async fn load_events(&self, run_id: &str, max_seq: Option<u64>) -> Result<Vec<Vec<u8>>> {
        match self {
            StoreBackend::Memory(s) => s.load_events(run_id, max_seq).await,
            StoreBackend::Sqlite(s) => s.load_events(run_id, max_seq).await,
            StoreBackend::S3(s) => s.load_events(run_id, max_seq).await,
            StoreBackend::Postgres(s) => s.load_events(run_id, max_seq).await,
        }
    }
    async fn put_blob(&self, hash: &str, raw_len: u64, data_zstd: Vec<u8>) -> Result<()> {
        match self {
            StoreBackend::Memory(s) => s.put_blob(hash, raw_len, data_zstd).await,
            StoreBackend::Sqlite(s) => s.put_blob(hash, raw_len, data_zstd).await,
            StoreBackend::S3(s) => s.put_blob(hash, raw_len, data_zstd).await,
            StoreBackend::Postgres(s) => s.put_blob(hash, raw_len, data_zstd).await,
        }
    }
    async fn get_blob(&self, hash: &str) -> Result<Option<Vec<u8>>> {
        match self {
            StoreBackend::Memory(s) => s.get_blob(hash).await,
            StoreBackend::Sqlite(s) => s.get_blob(hash).await,
            StoreBackend::S3(s) => s.get_blob(hash).await,
            StoreBackend::Postgres(s) => s.get_blob(hash).await,
        }
    }
    async fn list_runs(&self) -> Result<Vec<String>> {
        match self {
            StoreBackend::Memory(s) => s.list_runs().await,
            StoreBackend::Sqlite(s) => s.list_runs().await,
            StoreBackend::S3(s) => s.list_runs().await,
            StoreBackend::Postgres(s) => s.list_runs().await,
        }
    }
    async fn put_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        match self {
            StoreBackend::Memory(s) => s.put_wake_entry(wake_at_ms, run_id).await,
            StoreBackend::Sqlite(s) => s.put_wake_entry(wake_at_ms, run_id).await,
            StoreBackend::S3(s) => s.put_wake_entry(wake_at_ms, run_id).await,
            StoreBackend::Postgres(s) => s.put_wake_entry(wake_at_ms, run_id).await,
        }
    }
    async fn delete_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        match self {
            StoreBackend::Memory(s) => s.delete_wake_entry(wake_at_ms, run_id).await,
            StoreBackend::Sqlite(s) => s.delete_wake_entry(wake_at_ms, run_id).await,
            StoreBackend::S3(s) => s.delete_wake_entry(wake_at_ms, run_id).await,
            StoreBackend::Postgres(s) => s.delete_wake_entry(wake_at_ms, run_id).await,
        }
    }
    async fn list_due_runs(&self, now_ms: i64, limit: usize) -> Result<Vec<String>> {
        match self {
            StoreBackend::Memory(s) => s.list_due_runs(now_ms, limit).await,
            StoreBackend::Sqlite(s) => s.list_due_runs(now_ms, limit).await,
            StoreBackend::S3(s) => s.list_due_runs(now_ms, limit).await,
            StoreBackend::Postgres(s) => s.list_due_runs(now_ms, limit).await,
        }
    }
    async fn delete_run(&self, run_id: &str) -> Result<()> {
        match self {
            StoreBackend::Memory(s) => s.delete_run(run_id).await,
            StoreBackend::Sqlite(s) => s.delete_run(run_id).await,
            StoreBackend::S3(s) => s.delete_run(run_id).await,
            StoreBackend::Postgres(s) => s.delete_run(run_id).await,
        }
    }
    async fn list_blobs(&self) -> Result<Vec<String>> {
        match self {
            StoreBackend::Memory(s) => s.list_blobs().await,
            StoreBackend::Sqlite(s) => s.list_blobs().await,
            StoreBackend::S3(s) => s.list_blobs().await,
            StoreBackend::Postgres(s) => s.list_blobs().await,
        }
    }
    async fn list_blobs_with_timestamps(&self) -> Result<Vec<(String, Option<i64>)>> {
        match self {
            StoreBackend::Memory(s) => s.list_blobs_with_timestamps().await,
            StoreBackend::Sqlite(s) => s.list_blobs_with_timestamps().await,
            StoreBackend::S3(s) => s.list_blobs_with_timestamps().await,
            StoreBackend::Postgres(s) => s.list_blobs_with_timestamps().await,
        }
    }
    async fn delete_blob(&self, hash: &str) -> Result<()> {
        match self {
            StoreBackend::Memory(s) => s.delete_blob(hash).await,
            StoreBackend::Sqlite(s) => s.delete_blob(hash).await,
            StoreBackend::S3(s) => s.delete_blob(hash).await,
            StoreBackend::Postgres(s) => s.delete_blob(hash).await,
        }
    }
}

#[derive(Deserialize, Default)]
struct PartialConfig {
    inline_threshold_bytes: Option<usize>,
    lease_ttl_ms: Option<i64>,
    default_retry: Option<RetryPolicy>,
    replay_mode: Option<ReplayMode>,
    compress_events: Option<bool>,
    worker_id: Option<String>,
    encryption_key_hex: Option<String>,
    encryption_key_id: Option<String>,
    redact_fields: Option<Vec<String>>,
}

#[derive(Deserialize)]
struct ForkOptsJson {
    from_step: serde_json::Value,
    new_run_id: String,
    #[serde(default)]
    overrides_b64: BTreeMap<String, String>,
    #[serde(default)]
    overrides: BTreeMap<String, serde_json::Value>,
}

fn to_napi_err(err: ForkstepError) -> napi::Error {
    napi::Error::from_reason(format!("{}::{}", err.code(), err))
}

#[napi]
pub struct NativeRunner {
    runner: Runner<StoreBackend>,
}

#[napi]
pub struct NativeSession {
    session: Arc<Mutex<RunSession<StoreBackend>>>,
}

fn parse_config(config_json: Option<String>) -> napi::Result<RunnerConfig> {
    let mut cfg = RunnerConfig::default();
    if let Some(raw) = config_json {
        if !raw.trim().is_empty() {
            let p: PartialConfig = serde_json::from_str(&raw)
                .map_err(|e| napi::Error::from_reason(format!("ERR_INVALID_ARGUMENT::{e}")))?;
            if let Some(v) = p.inline_threshold_bytes { cfg.inline_threshold_bytes = v; }
            if let Some(v) = p.lease_ttl_ms { cfg.lease_ttl_ms = v; }
            if let Some(v) = p.default_retry { cfg.default_retry = v; }
            if let Some(v) = p.replay_mode { cfg.replay_mode = v; }
            if let Some(v) = p.compress_events { cfg.compress_events = v; }
            if let Some(v) = p.worker_id { cfg.worker_id = v; }
            if let Some(hex) = p.encryption_key_hex {
                let kid = p.encryption_key_id.unwrap_or_else(|| "default".into());
                cfg.encryption = Some(forkstep_core::KeyRing::from_hex(kid, &hex).map_err(to_napi_err)?);
            }
            if let Some(fields) = p.redact_fields {
                cfg.redaction = Some(forkstep_core::RedactionPolicy::from_fields(fields));
            }
        }
    }
    Ok(cfg)
}

#[napi]
impl NativeRunner {
    #[napi(constructor)]
    pub fn new(store_uri: String, config_json: Option<String>) -> napi::Result<Self> {
        if store_uri.starts_with("postgres://") || store_uri.starts_with("postgresql://") {
            return Err(napi::Error::from_reason(
                "ERR_INVALID_ARGUMENT::Postgres connections are async; use `await NativeRunner.connect(uri, configJson)` or `await createRunner({ store: uri })`",
            ));
        }
        let cfg = parse_config(config_json)?;
        let backend = if store_uri == "memory://" || store_uri == ":memory:" {
            StoreBackend::Memory(MemoryStore::new())
        } else if store_uri.starts_with("s3://") {
            StoreBackend::S3(S3Store::from_uri(&store_uri).map_err(to_napi_err)?)
        } else {
            StoreBackend::Sqlite(SqliteStore::open(&store_uri).map_err(to_napi_err)?)
        };
        Ok(Self {
            runner: Runner::new(backend, cfg),
        })
    }

    #[napi(factory)]
    pub async fn connect(store_uri: String, config_json: Option<String>) -> napi::Result<Self> {
        let cfg = parse_config(config_json)?;
        let backend = if store_uri == "memory://" || store_uri == ":memory:" {
            StoreBackend::Memory(MemoryStore::new())
        } else if store_uri.starts_with("s3://") {
            StoreBackend::S3(S3Store::from_uri(&store_uri).map_err(to_napi_err)?)
        } else if store_uri.starts_with("postgres://") || store_uri.starts_with("postgresql://") {
            StoreBackend::Postgres(PostgresStore::connect(&store_uri).await.map_err(to_napi_err)?)
        } else {
            StoreBackend::Sqlite(SqliteStore::open(&store_uri).map_err(to_napi_err)?)
        };
        Ok(Self {
            runner: Runner::new(backend, cfg),
        })
    }

    #[napi]
    pub async fn start_session(&self, run_id: String) -> napi::Result<NativeSession> {
        let session = self.runner.start_session(&run_id).await.map_err(to_napi_err)?;
        Ok(NativeSession {
            session: Arc::new(Mutex::new(session)),
        })
    }

    #[napi]
    pub async fn fork(&self, source_run_id: String, opts_json: String) -> napi::Result<String> {
        let parsed: ForkOptsJson = serde_json::from_str(&opts_json)
            .map_err(|e| napi::Error::from_reason(format!("ERR_INVALID_ARGUMENT::{e}")))?;
        let selector = if let Some(n) = parsed.from_step.as_u64() {
            StepSelector::Seq(n)
        } else if let Some(s) = parsed.from_step.as_str() {
            StepSelector::Name(s.to_string())
        } else {
            return Err(napi::Error::from_reason(
                "ERR_INVALID_ARGUMENT::from_step must be string or number",
            ));
        };
        let mut overrides = BTreeMap::new();
        for (k, v) in parsed.overrides_b64 {
            let bytes = B64
                .decode(v)
                .map_err(|e| napi::Error::from_reason(format!("ERR_INVALID_ARGUMENT::{e}")))?;
            overrides.insert(k, bytes);
        }
        for (k, v) in parsed.overrides {
            let bytes = to_canonical_cbor(&v).map_err(to_napi_err)?;
            overrides.insert(k, bytes);
        }
        let handle = self
            .runner
            .fork(
                &source_run_id,
                ForkOptions {
                    from_step: selector,
                    new_run_id: parsed.new_run_id,
                    overrides,
                },
            )
            .await
            .map_err(to_napi_err)?;
        serde_json::to_string(&handle)
            .map_err(|e| napi::Error::from_reason(format!("ERR_STORAGE::{e}")))
    }

    #[napi]
    pub async fn signal(
        &self,
        run_id: String,
        signal_name: String,
        payload_b64: String,
    ) -> napi::Result<()> {
        let bytes = B64
            .decode(payload_b64)
            .map_err(|e| napi::Error::from_reason(format!("ERR_INVALID_ARGUMENT::{e}")))?;
        self.runner
            .signal_raw_cbor(&run_id, &signal_name, bytes)
            .await
            .map_err(to_napi_err)
    }

    #[napi]
    pub async fn inspect(&self, run_id: String) -> napi::Result<String> {
        let trace = self.runner.inspect(&run_id).await.map_err(to_napi_err)?;
        serde_json::to_string(&trace)
            .map_err(|e| napi::Error::from_reason(format!("ERR_STORAGE::{e}")))
    }

    #[napi]
    pub async fn list_runs(&self) -> napi::Result<Vec<String>> {
        self.runner.list_runs().await.map_err(to_napi_err)
    }

    #[napi]
    pub async fn list_due_runs(&self, limit: Option<u32>) -> napi::Result<Vec<String>> {
        self.runner
            .list_due_runs(limit.unwrap_or(100) as usize)
            .await
            .map_err(to_napi_err)
    }

    #[napi]
    pub async fn cancel(&self, run_id: String, reason: Option<String>) -> napi::Result<()> {
        self.runner
            .cancel(&run_id, reason.as_deref())
            .await
            .map_err(to_napi_err)
    }

    #[napi]
    pub async fn delete_run(&self, run_id: String, force: Option<bool>) -> napi::Result<()> {
        self.runner
            .delete(&run_id, force.unwrap_or(false))
            .await
            .map_err(to_napi_err)
    }

    #[napi]
    pub async fn gc_blobs(&self, min_age_ms: Option<f64>) -> napi::Result<String> {
        let report = match min_age_ms {
            Some(ms) => self.runner.gc_blobs_with_grace(ms as i64).await,
            None => self.runner.gc_blobs().await,
        }
        .map_err(to_napi_err)?;
        serde_json::to_string(&report)
            .map_err(|e| napi::Error::from_reason(format!("ERR_STORAGE::{e}")))
    }
}

#[napi]
impl NativeSession {
    #[napi]
    pub async fn begin_step(&self, name: String) -> napi::Result<String> {
        let mut s = self.session.lock().await;
        match s.begin_step(&name).await.map_err(to_napi_err)? {
            StepDecision::Replay {
                step_key,
                payload_cbor,
            } => Ok(serde_json::json!({
                "action": "replay",
                "step_key": step_key,
                "payload_b64": B64.encode(payload_cbor),
            })
            .to_string()),
            StepDecision::Execute { step_key, seq } => Ok(serde_json::json!({
                "action": "execute",
                "step_key": step_key,
                "seq": seq,
                "started_at_ms": s.clock().now_ms(),
            })
            .to_string()),
        }
    }

    #[napi]
    pub async fn complete_step(
        &self,
        step_key: String,
        seq: f64,
        payload_b64: String,
        started_at_ms: f64,
        attempt: u32,
    ) -> napi::Result<String> {
        let raw = B64
            .decode(payload_b64)
            .map_err(|e| napi::Error::from_reason(format!("ERR_INVALID_ARGUMENT::{e}")))?;
        let mut s = self.session.lock().await;
        let effective = s
            .complete_step(&step_key, seq as u64, raw, started_at_ms as i64, attempt, None)
            .await
            .map_err(to_napi_err)?;
        Ok(B64.encode(effective))
    }

    #[napi]
    pub async fn fail_step(
        &self,
        step_key: String,
        error_code: String,
        message: String,
        retryable: bool,
        attempt: u32,
        started_at_ms: f64,
    ) -> napi::Result<String> {
        let mut s = self.session.lock().await;
        match s
            .fail_step(
                &step_key,
                &error_code,
                &message,
                retryable,
                attempt,
                started_at_ms as i64,
                None,
            )
            .await
            .map_err(to_napi_err)?
        {
            FailDecision::Retry { delay_ms } => Ok(serde_json::json!({
                "exhausted": false,
                "retry_delay_ms": delay_ms,
            })
            .to_string()),
            FailDecision::Exhausted { error } => Ok(serde_json::json!({
                "exhausted": true,
                "error_code": error.code(),
                "error_message": error.to_string(),
            })
            .to_string()),
        }
    }

    #[napi]
    pub async fn now(&self) -> napi::Result<f64> {
        let mut s = self.session.lock().await;
        Ok(s.now().await.map_err(to_napi_err)? as f64)
    }

    #[napi]
    pub async fn uuid(&self) -> napi::Result<String> {
        let mut s = self.session.lock().await;
        s.uuid().await.map_err(to_napi_err)
    }

    #[napi]
    pub async fn record_metric(&self, key: String, value: f64) -> napi::Result<()> {
        let mut s = self.session.lock().await;
        s.record_metric(key, value);
        Ok(())
    }

    #[napi]
    pub async fn sleep(&self, name: String, duration_ms: f64) -> napi::Result<()> {
        let mut s = self.session.lock().await;
        s.sleep(&name, duration_ms as u64).await.map_err(to_napi_err)
    }

    #[napi]
    pub async fn wait_for_signal(
        &self,
        name: String,
        timeout_ms: Option<f64>,
    ) -> napi::Result<String> {
        let mut s = self.session.lock().await;
        let bytes = s
            .wait_for_signal(&name, timeout_ms.map(|v| v as u64))
            .await
            .map_err(to_napi_err)?;
        Ok(B64.encode(bytes))
    }

    #[napi]
    pub async fn finish_ok(&self) -> napi::Result<()> {
        let mut s = self.session.lock().await;
        s.finish_ok().await.map_err(to_napi_err)
    }

    #[napi]
    pub async fn finish_err(&self, error_code: String, message: String) -> napi::Result<()> {
        let mut s = self.session.lock().await;
        s.finish_err(&error_code, &message)
            .await
            .map_err(to_napi_err)
    }

    #[napi]
    pub async fn version(
        &self,
        change_id: String,
        min_supported: u32,
        max_supported: u32,
    ) -> napi::Result<u32> {
        let mut s = self.session.lock().await;
        s.version(&change_id, min_supported, max_supported)
            .await
            .map_err(to_napi_err)
    }

    #[napi]
    pub async fn begin_parallel_group(&self, group_name: String) -> napi::Result<String> {
        let mut s = self.session.lock().await;
        Ok(s.begin_parallel_group(&group_name))
    }

    #[napi]
    pub async fn begin_parallel_branch(
        &self,
        group_key: String,
        branch_name: String,
    ) -> napi::Result<String> {
        let mut s = self.session.lock().await;
        match s
            .begin_parallel_branch(&group_key, &branch_name)
            .await
            .map_err(to_napi_err)?
        {
            StepDecision::Replay {
                step_key,
                payload_cbor,
            } => Ok(serde_json::json!({
                "action": "replay",
                "step_key": step_key,
                "payload_b64": B64.encode(payload_cbor),
            })
            .to_string()),
            StepDecision::Execute { step_key, seq } => Ok(serde_json::json!({
                "action": "execute",
                "step_key": step_key,
                "seq": seq,
                "started_at_ms": s.clock().now_ms(),
            })
            .to_string()),
        }
    }

    #[napi]
    pub async fn finish_parallel_group(&self, group_key: String) -> napi::Result<()> {
        let mut s = self.session.lock().await;
        s.finish_parallel_group(&group_key);
        Ok(())
    }
}
