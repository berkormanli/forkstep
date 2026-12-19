use std::collections::BTreeMap;
use std::sync::Arc;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use forkstep_core::{to_canonical_cbor, ForkstepError, Result, RunHead};
use forkstep_engine::{
    FailDecision, ForkOptions, ReplayMode, RetryPolicy, RunSession, Runner, RunnerConfig,
    StepDecision, StepSelector,
};
use forkstep_store::{MemoryStore, S3Store, SqliteStore, TapeStore};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use serde::Deserialize;
use tokio::runtime::Runtime;

enum StoreBackend {
    Memory(MemoryStore),
    Sqlite(SqliteStore),
    S3(S3Store),
}

#[async_trait::async_trait]
impl TapeStore for StoreBackend {
    async fn get_head(&self, run_id: &str) -> Result<Option<(RunHead, String)>> {
        match self {
            StoreBackend::Memory(s) => s.get_head(run_id).await,
            StoreBackend::Sqlite(s) => s.get_head(run_id).await,
            StoreBackend::S3(s) => s.get_head(run_id).await,
        }
    }
    async fn put_head_cas(&self, head: &RunHead, expected_etag: Option<&str>) -> Result<String> {
        match self {
            StoreBackend::Memory(s) => s.put_head_cas(head, expected_etag).await,
            StoreBackend::Sqlite(s) => s.put_head_cas(head, expected_etag).await,
            StoreBackend::S3(s) => s.put_head_cas(head, expected_etag).await,
        }
    }
    async fn append_event(&self, run_id: &str, seq: u64, raw_evt_bytes: Vec<u8>) -> Result<()> {
        match self {
            StoreBackend::Memory(s) => s.append_event(run_id, seq, raw_evt_bytes).await,
            StoreBackend::Sqlite(s) => s.append_event(run_id, seq, raw_evt_bytes).await,
            StoreBackend::S3(s) => s.append_event(run_id, seq, raw_evt_bytes).await,
        }
    }
    async fn load_events(&self, run_id: &str, max_seq: Option<u64>) -> Result<Vec<Vec<u8>>> {
        match self {
            StoreBackend::Memory(s) => s.load_events(run_id, max_seq).await,
            StoreBackend::Sqlite(s) => s.load_events(run_id, max_seq).await,
            StoreBackend::S3(s) => s.load_events(run_id, max_seq).await,
        }
    }
    async fn put_blob(&self, hash: &str, raw_len: u64, data_zstd: Vec<u8>) -> Result<()> {
        match self {
            StoreBackend::Memory(s) => s.put_blob(hash, raw_len, data_zstd).await,
            StoreBackend::Sqlite(s) => s.put_blob(hash, raw_len, data_zstd).await,
            StoreBackend::S3(s) => s.put_blob(hash, raw_len, data_zstd).await,
        }
    }
    async fn get_blob(&self, hash: &str) -> Result<Option<Vec<u8>>> {
        match self {
            StoreBackend::Memory(s) => s.get_blob(hash).await,
            StoreBackend::Sqlite(s) => s.get_blob(hash).await,
            StoreBackend::S3(s) => s.get_blob(hash).await,
        }
    }
    async fn list_runs(&self) -> Result<Vec<String>> {
        match self {
            StoreBackend::Memory(s) => s.list_runs().await,
            StoreBackend::Sqlite(s) => s.list_runs().await,
            StoreBackend::S3(s) => s.list_runs().await,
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

fn to_py_json_err(err: ForkstepError) -> String {
    serde_json::json!({
        "ok": false,
        "error_code": err.code(),
        "error_message": err.to_string(),
    })
    .to_string()
}

#[pyclass(unsendable)]
pub struct PySession {
    rt: Arc<Runtime>,
    session: RunSession<StoreBackend>,
}

#[pymethods]
impl PySession {
    fn begin_step(&mut self, name: &str) -> String {
        match self.rt.block_on(self.session.begin_step(name)) {
            Ok(StepDecision::Replay {
                step_key,
                payload_cbor,
            }) => serde_json::json!({
                "ok": true,
                "action": "replay",
                "step_key": step_key,
                "payload_b64": B64.encode(payload_cbor),
            })
            .to_string(),
            Ok(StepDecision::Execute { step_key, seq }) => serde_json::json!({
                "ok": true,
                "action": "execute",
                "step_key": step_key,
                "seq": seq,
                "started_at_ms": self.session.clock().now_ms(),
            })
            .to_string(),
            Err(e) => to_py_json_err(e),
        }
    }

    fn complete_step(
        &mut self,
        step_key: &str,
        seq: u64,
        payload_b64: &str,
        started_at_ms: i64,
        attempt: u32,
    ) -> String {
        let raw = match B64.decode(payload_b64) {
            Ok(b) => b,
            Err(e) => return to_py_json_err(ForkstepError::InvalidArgument(e.to_string())),
        };
        match self
            .rt
            .block_on(self.session.complete_step(step_key, seq, raw, started_at_ms, attempt, None))
        {
            Ok(()) => serde_json::json!({ "ok": true }).to_string(),
            Err(e) => to_py_json_err(e),
        }
    }

    fn fail_step(
        &mut self,
        step_key: &str,
        error_code: &str,
        message: &str,
        retryable: bool,
        attempt: u32,
        started_at_ms: i64,
    ) -> String {
        match self.rt.block_on(self.session.fail_step(
            step_key,
            error_code,
            message,
            retryable,
            attempt,
            started_at_ms,
            None,
        )) {
            Ok(FailDecision::Retry { delay_ms }) => serde_json::json!({
                "ok": true,
                "exhausted": false,
                "retry_delay_ms": delay_ms,
            })
            .to_string(),
            Ok(FailDecision::Exhausted { error }) => serde_json::json!({
                "ok": true,
                "exhausted": true,
                "error_code": error.code(),
                "error_message": error.to_string(),
            })
            .to_string(),
            Err(e) => to_py_json_err(e),
        }
    }

    fn now(&mut self) -> String {
        match self.rt.block_on(self.session.now()) {
            Ok(ts) => serde_json::json!({ "ok": true, "value": ts }).to_string(),
            Err(e) => to_py_json_err(e),
        }
    }

    fn uuid(&mut self) -> String {
        match self.rt.block_on(self.session.uuid()) {
            Ok(id) => serde_json::json!({ "ok": true, "value": id }).to_string(),
            Err(e) => to_py_json_err(e),
        }
    }

    fn record_metric(&mut self, key: &str, value: f64) -> String {
        self.session.record_metric(key, value);
        serde_json::json!({ "ok": true }).to_string()
    }

    fn sleep(&mut self, name: &str, duration_ms: u64) -> String {
        match self.rt.block_on(self.session.sleep(name, duration_ms)) {
            Ok(()) => serde_json::json!({ "ok": true }).to_string(),
            Err(e) => to_py_json_err(e),
        }
    }

    #[pyo3(signature = (name, timeout_ms=None))]
    fn wait_for_signal(&mut self, name: &str, timeout_ms: Option<u64>) -> String {
        match self
            .rt
            .block_on(self.session.wait_for_signal(name, timeout_ms))
        {
            Ok(bytes) => {
                serde_json::json!({ "ok": true, "payload_b64": B64.encode(bytes) }).to_string()
            }
            Err(e) => to_py_json_err(e),
        }
    }

    fn finish(&mut self, status: &str, error_code: &str, message: &str) -> String {
        let res = match status {
            "ok" => self.rt.block_on(self.session.finish_ok()),
            "suspended" => Ok(()),
            _ => self.rt.block_on(self.session.finish_err(error_code, message)),
        };
        match res {
            Ok(()) => serde_json::json!({ "ok": true }).to_string(),
            Err(e) => to_py_json_err(e),
        }
    }
}

#[pyclass(unsendable)]
pub struct PyRunner {
    rt: Arc<Runtime>,
    runner: Runner<StoreBackend>,
}

#[pymethods]
impl PyRunner {
    #[new]
    #[pyo3(signature = (store_uri, config_json=None))]
    fn new(store_uri: &str, config_json: Option<&str>) -> PyResult<Self> {
        let mut cfg = RunnerConfig::default();
        if let Some(raw) = config_json {
            if !raw.trim().is_empty() {
                if let Ok(p) = serde_json::from_str::<PartialConfig>(raw) {
                    if let Some(v) = p.inline_threshold_bytes { cfg.inline_threshold_bytes = v; }
                    if let Some(v) = p.lease_ttl_ms { cfg.lease_ttl_ms = v; }
                    if let Some(v) = p.default_retry { cfg.default_retry = v; }
                    if let Some(v) = p.replay_mode { cfg.replay_mode = v; }
                    if let Some(v) = p.compress_events { cfg.compress_events = v; }
                    if let Some(v) = p.worker_id { cfg.worker_id = v; }
                }
            }
        }
        let backend = if store_uri == "memory://" || store_uri == ":memory:" {
            StoreBackend::Memory(MemoryStore::new())
        } else if store_uri.starts_with("s3://") {
            StoreBackend::S3(
                S3Store::from_uri(store_uri).map_err(|e| PyRuntimeError::new_err(e.to_string()))?,
            )
        } else {
            StoreBackend::Sqlite(
                SqliteStore::open(store_uri).map_err(|e| PyRuntimeError::new_err(e.to_string()))?,
            )
        };
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        Ok(Self {
            rt: Arc::new(rt),
            runner: Runner::new(backend, cfg),
        })
    }

    fn start_session(&self, run_id: &str) -> PyResult<PySession> {
        let session = self
            .rt
            .block_on(self.runner.start_session(run_id))
            .map_err(|e| PyRuntimeError::new_err(to_py_json_err(e)))?;
        Ok(PySession {
            rt: Arc::clone(&self.rt),
            session,
        })
    }

    fn fork(&self, source_run_id: &str, opts_json: &str) -> String {
        let parsed: ForkOptsJson = match serde_json::from_str(opts_json) {
            Ok(v) => v,
            Err(e) => return to_py_json_err(ForkstepError::InvalidArgument(e.to_string())),
        };
        let selector = if let Some(n) = parsed.from_step.as_u64() {
            StepSelector::Seq(n)
        } else if let Some(s) = parsed.from_step.as_str() {
            StepSelector::Name(s.to_string())
        } else {
            return to_py_json_err(ForkstepError::InvalidArgument(
                "from_step must be string or integer".into(),
            ));
        };
        let mut overrides = BTreeMap::new();
        for (k, v) in parsed.overrides_b64 {
            if let Ok(bytes) = B64.decode(v) {
                overrides.insert(k, bytes);
            }
        }
        for (k, v) in parsed.overrides {
            if let Ok(bytes) = to_canonical_cbor(&v) {
                overrides.insert(k, bytes);
            }
        }
        match self.rt.block_on(self.runner.fork(
            source_run_id,
            ForkOptions {
                from_step: selector,
                new_run_id: parsed.new_run_id,
                overrides,
            },
        )) {
            Ok(handle) => serde_json::json!({ "ok": true, "handle": handle }).to_string(),
            Err(e) => to_py_json_err(e),
        }
    }

    fn signal(&self, run_id: &str, signal_name: &str, payload_b64: &str) -> String {
        let raw = match B64.decode(payload_b64) {
            Ok(b) => b,
            Err(e) => return to_py_json_err(ForkstepError::InvalidArgument(e.to_string())),
        };
        match self
            .rt
            .block_on(self.runner.signal_raw_cbor(run_id, signal_name, raw))
        {
            Ok(()) => serde_json::json!({ "ok": true }).to_string(),
            Err(e) => to_py_json_err(e),
        }
    }

    fn inspect(&self, run_id: &str) -> String {
        match self.rt.block_on(self.runner.inspect(run_id)) {
            Ok(trace) => serde_json::json!({ "ok": true, "trace": trace }).to_string(),
            Err(e) => to_py_json_err(e),
        }
    }

    fn list_runs(&self) -> String {
        match self.rt.block_on(self.runner.list_runs()) {
            Ok(runs) => serde_json::json!({ "ok": true, "runs": runs }).to_string(),
            Err(e) => to_py_json_err(e),
        }
    }
}

#[pyfunction]
fn spec_version() -> u32 {
    forkstep_core::SPEC_VERSION
}

#[pymodule]
fn _forkstep(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(spec_version, m)?)?;
    m.add_class::<PyRunner>()?;
    m.add_class::<PySession>()?;
    Ok(())
}
