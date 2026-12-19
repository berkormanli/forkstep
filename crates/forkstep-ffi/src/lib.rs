#![allow(clippy::not_unsafe_ptr_arg_deref)]

use std::collections::BTreeMap;
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_double, c_int};
use std::sync::Arc;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use forkstep_core::{to_canonical_cbor, ForkstepError, Result};
use forkstep_engine::{
    FailDecision, ForkOptions, ReplayMode, RetryPolicy, RunSession, Runner, RunnerConfig,
    StepDecision, StepSelector,
};
use forkstep_store::{MemoryStore, PostgresStore, S3Store, SqliteStore, TapeStore};
use serde::Deserialize;
use tokio::runtime::Runtime;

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

pub struct FsRunner {
    rt: Arc<Runtime>,
    runner: Runner<StoreBackend>,
}

pub struct FsSession {
    rt: Arc<Runtime>,
    session: RunSession<StoreBackend>,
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

fn cstr_to_str<'a>(ptr: *const c_char) -> Result<&'a str> {
    if ptr.is_null() {
        return Err(ForkstepError::InvalidArgument("null pointer argument".into()));
    }
    unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map_err(|e| ForkstepError::InvalidArgument(format!("invalid utf8: {e}")))
}

fn to_c_json(val: serde_json::Value) -> *mut c_char {
    let s = serde_json::to_string(&val).unwrap_or_else(|_| r#"{"ok":false,"error_code":"ERR_STORAGE","error_message":"json encode failed"}"#.into());
    CString::new(s).unwrap().into_raw()
}

fn err_json(err: &ForkstepError) -> *mut c_char {
    to_c_json(serde_json::json!({
        "ok": false,
        "error_code": err.code(),
        "error_message": err.to_string(),
    }))
}

fn open_backend(rt: &Runtime, store_uri: &str) -> Result<StoreBackend> {
    if store_uri == "memory://" || store_uri == ":memory:" {
        Ok(StoreBackend::Memory(MemoryStore::new()))
    } else if store_uri.starts_with("s3://") {
        Ok(StoreBackend::S3(S3Store::from_uri(store_uri)?))
    } else if store_uri.starts_with("postgres://") || store_uri.starts_with("postgresql://") {
        Ok(StoreBackend::Postgres(
            rt.block_on(PostgresStore::connect(store_uri))?,
        ))
    } else {
        Ok(StoreBackend::Sqlite(SqliteStore::open(store_uri)?))
    }
}

#[no_mangle]
pub extern "C" fn fs_runner_new(store_uri: *const c_char, config_json: *const c_char) -> *mut FsRunner {
    let uri = match cstr_to_str(store_uri) {
        Ok(s) => s,
        Err(_) => return std::ptr::null_mut(),
    };
    let mut cfg = RunnerConfig::default();
    if !config_json.is_null() {
        if let Ok(s) = cstr_to_str(config_json) {
            if !s.trim().is_empty() {
                if let Ok(p) = serde_json::from_str::<PartialConfig>(s) {
                    if let Some(v) = p.inline_threshold_bytes { cfg.inline_threshold_bytes = v; }
                    if let Some(v) = p.lease_ttl_ms { cfg.lease_ttl_ms = v; }
                    if let Some(v) = p.default_retry { cfg.default_retry = v; }
                    if let Some(v) = p.replay_mode { cfg.replay_mode = v; }
                    if let Some(v) = p.compress_events { cfg.compress_events = v; }
                    if let Some(v) = p.worker_id { cfg.worker_id = v; }
                    if let Some(hex) = p.encryption_key_hex {
                        let kid = p.encryption_key_id.unwrap_or_else(|| "default".into());
                        if let Ok(kr) = forkstep_core::KeyRing::from_hex(kid, &hex) {
                            cfg.encryption = Some(kr);
                        }
                    }
                    if let Some(fields) = p.redact_fields {
                        cfg.redaction = Some(forkstep_core::RedactionPolicy::from_fields(fields));
                    }
                }
            }
        }
    }
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
    {
        Ok(r) => Arc::new(r),
        Err(_) => return std::ptr::null_mut(),
    };
    let backend = match open_backend(&rt, uri) {
        Ok(b) => b,
        Err(_) => return std::ptr::null_mut(),
    };
    let runner = Runner::new(backend, cfg);
    Box::into_raw(Box::new(FsRunner { rt, runner }))
}

#[no_mangle]
pub extern "C" fn fs_runner_free(runner: *mut FsRunner) {
    if !runner.is_null() {
        unsafe { drop(Box::from_raw(runner)); }
    }
}

#[no_mangle]
pub extern "C" fn fs_string_free(ptr: *mut c_char) {
    if !ptr.is_null() {
        unsafe { drop(CString::from_raw(ptr)); }
    }
}

#[no_mangle]
pub extern "C" fn fs_session_start(
    runner: *mut FsRunner,
    run_id: *const c_char,
    out_error_json: *mut *mut c_char,
) -> *mut FsSession {
    if runner.is_null() {
        if !out_error_json.is_null() {
            unsafe { *out_error_json = err_json(&ForkstepError::InvalidArgument("null runner".into())); }
        }
        return std::ptr::null_mut();
    }
    let r = unsafe { &*runner };
    let rid = match cstr_to_str(run_id) {
        Ok(s) => s,
        Err(e) => {
            if !out_error_json.is_null() {
                unsafe { *out_error_json = err_json(&e); }
            }
            return std::ptr::null_mut();
        }
    };
    match r.rt.block_on(r.runner.start_session(rid)) {
        Ok(session) => Box::into_raw(Box::new(FsSession {
            rt: Arc::clone(&r.rt),
            session,
        })),
        Err(e) => {
            if !out_error_json.is_null() {
                unsafe { *out_error_json = err_json(&e); }
            }
            std::ptr::null_mut()
        }
    }
}

#[no_mangle]
pub extern "C" fn fs_session_begin_step(session: *mut FsSession, name: *const c_char) -> *mut c_char {
    if session.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null session".into()));
    }
    let s = unsafe { &mut *session };
    let step_name = match cstr_to_str(name) {
        Ok(n) => n,
        Err(e) => return err_json(&e),
    };
    match s.rt.block_on(s.session.begin_step(step_name)) {
        Ok(StepDecision::Replay { step_key, payload_cbor }) => to_c_json(serde_json::json!({
            "ok": true,
            "action": "replay",
            "step_key": step_key,
            "payload_b64": B64.encode(payload_cbor),
        })),
        Ok(StepDecision::Execute { step_key, seq }) => to_c_json(serde_json::json!({
            "ok": true,
            "action": "execute",
            "step_key": step_key,
            "seq": seq,
            "started_at_ms": s.session.clock().now_ms(),
        })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_session_complete_step(
    session: *mut FsSession,
    step_key: *const c_char,
    seq: u64,
    payload_b64: *const c_char,
    started_at_ms: i64,
    attempt: u32,
) -> *mut c_char {
    if session.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null session".into()));
    }
    let s = unsafe { &mut *session };
    let sk = match cstr_to_str(step_key) {
        Ok(v) => v,
        Err(e) => return err_json(&e),
    };
    let b64 = match cstr_to_str(payload_b64) {
        Ok(v) => v,
        Err(e) => return err_json(&e),
    };
    let raw = match B64.decode(b64) {
        Ok(bytes) => bytes,
        Err(e) => return err_json(&ForkstepError::InvalidArgument(format!("bad base64: {e}"))),
    };
    match s
        .rt
        .block_on(s.session.complete_step(sk, seq, raw, started_at_ms, attempt, None))
    {
        Ok(effective) => to_c_json(serde_json::json!({
            "ok": true,
            "payload_b64": B64.encode(effective),
        })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_session_fail_step(
    session: *mut FsSession,
    step_key: *const c_char,
    error_code: *const c_char,
    message: *const c_char,
    retryable: c_int,
    attempt: u32,
    started_at_ms: i64,
) -> *mut c_char {
    if session.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null session".into()));
    }
    let s = unsafe { &mut *session };
    let sk = match cstr_to_str(step_key) { Ok(v) => v, Err(e) => return err_json(&e) };
    let ec = match cstr_to_str(error_code) { Ok(v) => v, Err(e) => return err_json(&e) };
    let msg = match cstr_to_str(message) { Ok(v) => v, Err(e) => return err_json(&e) };
    match s.rt.block_on(s.session.fail_step(sk, ec, msg, retryable != 0, attempt, started_at_ms, None)) {
        Ok(FailDecision::Retry { delay_ms }) => to_c_json(serde_json::json!({
            "ok": true,
            "exhausted": false,
            "retry_delay_ms": delay_ms,
        })),
        Ok(FailDecision::Exhausted { error }) => to_c_json(serde_json::json!({
            "ok": true,
            "exhausted": true,
            "error_code": error.code(),
            "error_message": error.to_string(),
        })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_session_now(session: *mut FsSession) -> *mut c_char {
    if session.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null session".into()));
    }
    let s = unsafe { &mut *session };
    match s.rt.block_on(s.session.now()) {
        Ok(ts) => to_c_json(serde_json::json!({ "ok": true, "value": ts })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_session_uuid(session: *mut FsSession) -> *mut c_char {
    if session.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null session".into()));
    }
    let s = unsafe { &mut *session };
    match s.rt.block_on(s.session.uuid()) {
        Ok(id) => to_c_json(serde_json::json!({ "ok": true, "value": id })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_session_record_metric(
    session: *mut FsSession,
    key: *const c_char,
    value: c_double,
) -> *mut c_char {
    if session.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null session".into()));
    }
    let s = unsafe { &mut *session };
    let k = match cstr_to_str(key) { Ok(v) => v, Err(e) => return err_json(&e) };
    s.session.record_metric(k, value);
    to_c_json(serde_json::json!({ "ok": true }))
}

#[no_mangle]
pub extern "C" fn fs_session_sleep(
    session: *mut FsSession,
    name: *const c_char,
    duration_ms: u64,
) -> *mut c_char {
    if session.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null session".into()));
    }
    let s = unsafe { &mut *session };
    let n = match cstr_to_str(name) { Ok(v) => v, Err(e) => return err_json(&e) };
    match s.rt.block_on(s.session.sleep(n, duration_ms)) {
        Ok(()) => to_c_json(serde_json::json!({ "ok": true })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_session_wait_for_signal(
    session: *mut FsSession,
    name: *const c_char,
    timeout_ms: i64,
) -> *mut c_char {
    if session.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null session".into()));
    }
    let s = unsafe { &mut *session };
    let n = match cstr_to_str(name) { Ok(v) => v, Err(e) => return err_json(&e) };
    let timeout = if timeout_ms > 0 { Some(timeout_ms as u64) } else { None };
    match s.rt.block_on(s.session.wait_for_signal(n, timeout)) {
        Ok(bytes) => to_c_json(serde_json::json!({ "ok": true, "payload_b64": B64.encode(bytes) })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_session_finish(
    session: *mut FsSession,
    status: *const c_char,
    error_code: *const c_char,
    message: *const c_char,
) -> *mut c_char {
    if session.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null session".into()));
    }
    let s = unsafe { &mut *session };
    let st = match cstr_to_str(status) { Ok(v) => v, Err(e) => return err_json(&e) };
    let res = match st {
        "ok" => s.rt.block_on(s.session.finish_ok()),
        "suspended" => Ok(()),
        _ => {
            let ec = cstr_to_str(error_code).unwrap_or("ERR_STORAGE");
            let msg = cstr_to_str(message).unwrap_or("workflow failed");
            s.rt.block_on(s.session.finish_err(ec, msg))
        }
    };
    match res {
        Ok(()) => to_c_json(serde_json::json!({ "ok": true })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_session_free(session: *mut FsSession) {
    if !session.is_null() {
        unsafe { drop(Box::from_raw(session)); }
    }
}

#[no_mangle]
pub extern "C" fn fs_runner_fork(
    runner: *mut FsRunner,
    source_run_id: *const c_char,
    opts_json: *const c_char,
) -> *mut c_char {
    if runner.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null runner".into()));
    }
    let r = unsafe { &*runner };
    let src = match cstr_to_str(source_run_id) { Ok(v) => v, Err(e) => return err_json(&e) };
    let raw_opts = match cstr_to_str(opts_json) { Ok(v) => v, Err(e) => return err_json(&e) };
    let parsed: ForkOptsJson = match serde_json::from_str(raw_opts) {
        Ok(v) => v,
        Err(e) => return err_json(&ForkstepError::InvalidArgument(format!("bad fork opts: {e}"))),
    };
    let selector = if let Some(n) = parsed.from_step.as_u64() {
        StepSelector::Seq(n)
    } else if let Some(s) = parsed.from_step.as_str() {
        StepSelector::Name(s.to_string())
    } else {
        return err_json(&ForkstepError::InvalidArgument("from_step must be string or integer".into()));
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
    let opts = ForkOptions {
        from_step: selector,
        new_run_id: parsed.new_run_id,
        overrides,
    };
    match r.rt.block_on(r.runner.fork(src, opts)) {
        Ok(handle) => to_c_json(serde_json::json!({ "ok": true, "handle": handle })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_runner_signal(
    runner: *mut FsRunner,
    run_id: *const c_char,
    signal_name: *const c_char,
    payload_b64: *const c_char,
) -> *mut c_char {
    if runner.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null runner".into()));
    }
    let r = unsafe { &*runner };
    let rid = match cstr_to_str(run_id) { Ok(v) => v, Err(e) => return err_json(&e) };
    let sn = match cstr_to_str(signal_name) { Ok(v) => v, Err(e) => return err_json(&e) };
    let b64 = match cstr_to_str(payload_b64) { Ok(v) => v, Err(e) => return err_json(&e) };
    let raw = match B64.decode(b64) {
        Ok(b) => b,
        Err(e) => return err_json(&ForkstepError::InvalidArgument(format!("bad base64: {e}"))),
    };
    match r.rt.block_on(r.runner.signal_raw_cbor(rid, sn, raw)) {
        Ok(()) => to_c_json(serde_json::json!({ "ok": true })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_runner_inspect(runner: *mut FsRunner, run_id: *const c_char) -> *mut c_char {
    if runner.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null runner".into()));
    }
    let r = unsafe { &*runner };
    let rid = match cstr_to_str(run_id) { Ok(v) => v, Err(e) => return err_json(&e) };
    match r.rt.block_on(r.runner.inspect(rid)) {
        Ok(trace) => to_c_json(serde_json::json!({ "ok": true, "trace": trace })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_runner_list_runs(runner: *mut FsRunner) -> *mut c_char {
    if runner.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null runner".into()));
    }
    let r = unsafe { &*runner };
    match r.rt.block_on(r.runner.list_runs()) {
        Ok(runs) => to_c_json(serde_json::json!({ "ok": true, "runs": runs })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_runner_list_due_runs(runner: *mut FsRunner, limit: u64) -> *mut c_char {
    if runner.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null runner".into()));
    }
    let r = unsafe { &*runner };
    match r.rt.block_on(r.runner.list_due_runs(limit.max(1) as usize)) {
        Ok(runs) => to_c_json(serde_json::json!({ "ok": true, "runs": runs })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_runner_cancel(
    runner: *mut FsRunner,
    run_id: *const c_char,
    reason: *const c_char,
) -> *mut c_char {
    if runner.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null runner".into()));
    }
    let r = unsafe { &*runner };
    let rid = match cstr_to_str(run_id) { Ok(v) => v, Err(e) => return err_json(&e) };
    let rsn = if reason.is_null() {
        None
    } else {
        cstr_to_str(reason).ok().filter(|s| !s.is_empty())
    };
    match r.rt.block_on(r.runner.cancel(rid, rsn)) {
        Ok(()) => to_c_json(serde_json::json!({ "ok": true })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_runner_delete(
    runner: *mut FsRunner,
    run_id: *const c_char,
    force: c_int,
) -> *mut c_char {
    if runner.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null runner".into()));
    }
    let r = unsafe { &*runner };
    let rid = match cstr_to_str(run_id) { Ok(v) => v, Err(e) => return err_json(&e) };
    match r.rt.block_on(r.runner.delete(rid, force != 0)) {
        Ok(()) => to_c_json(serde_json::json!({ "ok": true })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_runner_gc_blobs(runner: *mut FsRunner, min_age_ms: i64) -> *mut c_char {
    if runner.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null runner".into()));
    }
    let r = unsafe { &*runner };
    let fut = async {
        if min_age_ms < 0 {
            r.runner.gc_blobs().await
        } else {
            r.runner.gc_blobs_with_grace(min_age_ms).await
        }
    };
    match r.rt.block_on(fut) {
        Ok(report) => to_c_json(serde_json::json!({ "ok": true, "report": report })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_session_version(
    session: *mut FsSession,
    change_id: *const c_char,
    min_supported: u32,
    max_supported: u32,
) -> *mut c_char {
    if session.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null session".into()));
    }
    let s = unsafe { &mut *session };
    let cid = match cstr_to_str(change_id) { Ok(v) => v, Err(e) => return err_json(&e) };
    match s.rt.block_on(s.session.version(cid, min_supported, max_supported)) {
        Ok(v) => to_c_json(serde_json::json!({ "ok": true, "value": v })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_session_begin_parallel_group(
    session: *mut FsSession,
    group_name: *const c_char,
) -> *mut c_char {
    if session.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null session".into()));
    }
    let s = unsafe { &mut *session };
    let gn = match cstr_to_str(group_name) { Ok(v) => v, Err(e) => return err_json(&e) };
    let gkey = s.session.begin_parallel_group(gn);
    to_c_json(serde_json::json!({ "ok": true, "group_key": gkey }))
}

#[no_mangle]
pub extern "C" fn fs_session_begin_parallel_branch(
    session: *mut FsSession,
    group_key: *const c_char,
    branch_name: *const c_char,
) -> *mut c_char {
    if session.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null session".into()));
    }
    let s = unsafe { &mut *session };
    let gk = match cstr_to_str(group_key) { Ok(v) => v, Err(e) => return err_json(&e) };
    let bn = match cstr_to_str(branch_name) { Ok(v) => v, Err(e) => return err_json(&e) };
    match s.rt.block_on(s.session.begin_parallel_branch(gk, bn)) {
        Ok(StepDecision::Replay { step_key, payload_cbor }) => to_c_json(serde_json::json!({
            "ok": true,
            "action": "replay",
            "step_key": step_key,
            "payload_b64": B64.encode(payload_cbor),
        })),
        Ok(StepDecision::Execute { step_key, seq }) => to_c_json(serde_json::json!({
            "ok": true,
            "action": "execute",
            "step_key": step_key,
            "seq": seq,
            "started_at_ms": s.session.clock().now_ms(),
        })),
        Err(e) => err_json(&e),
    }
}

#[no_mangle]
pub extern "C" fn fs_session_finish_parallel_group(
    session: *mut FsSession,
    group_key: *const c_char,
) -> *mut c_char {
    if session.is_null() {
        return err_json(&ForkstepError::InvalidArgument("null session".into()));
    }
    let s = unsafe { &mut *session };
    let gk = match cstr_to_str(group_key) { Ok(v) => v, Err(e) => return err_json(&e) };
    s.session.finish_parallel_group(gk);
    to_c_json(serde_json::json!({ "ok": true }))
}
