use std::collections::BTreeMap;
use std::sync::Arc;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use forkstep_core::{blob_key, event_key, head_key, ForkstepError, Result, RunHead};
use forkstep_engine::{
    Clock, FailDecision, ForkOptions, ReplayMode, RetryPolicy, RunSession, Runner, RunnerConfig,
    StepDecision, StepSelector,
};
use forkstep_store::{MemoryStore, TapeStore};
use futures::future::BoxFuture;
use js_sys::{Array, Date, Object, Promise, Reflect, Uint8Array};
use serde::Deserialize;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;

struct WasmClock;

impl Clock for WasmClock {
    fn now_ms(&self) -> i64 {
        Date::now() as i64
    }
    fn sleep_ms(&self, _ms: u64) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// R2Bucket-backed `TapeStore` calling Cloudflare Workers R2 JS API (`get`, `put`, `list`).
struct WasmR2Store {
    bucket: JsValue,
    prefix: String,
}

unsafe impl Send for WasmR2Store {}
unsafe impl Sync for WasmR2Store {}

impl WasmR2Store {
    fn key(&self, rel: &str) -> String {
        let p = self.prefix.trim_matches('/');
        if p.is_empty() {
            rel.to_string()
        } else {
            format!("{p}/{rel}")
        }
    }

    async fn call_get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>> {
        let get_fn = Reflect::get(&self.bucket, &JsValue::from_str("get"))
            .map_err(|e| ForkstepError::Storage(format!("r2.get missing: {e:?}")))?;
        let get_fn: js_sys::Function = get_fn
            .dyn_into()
            .map_err(|_| ForkstepError::Storage("r2.get is not a function".into()))?;
        let promise: Promise = get_fn
            .call1(&self.bucket, &JsValue::from_str(key))
            .map_err(|e| ForkstepError::Storage(format!("r2.get call error: {e:?}")))?
            .dyn_into()
            .map_err(|_| ForkstepError::Storage("r2.get did not return Promise".into()))?;
        let obj = JsFuture::from(promise)
            .await
            .map_err(|e| ForkstepError::Storage(format!("r2.get await error: {e:?}")))?;
        if obj.is_null() || obj.is_undefined() {
            return Ok(None);
        }
        let etag = Reflect::get(&obj, &JsValue::from_str("etag"))
            .ok()
            .and_then(|v| v.as_string())
            .unwrap_or_default();
        let ab_fn: js_sys::Function = Reflect::get(&obj, &JsValue::from_str("arrayBuffer"))
            .map_err(|e| ForkstepError::Storage(format!("r2 body arrayBuffer missing: {e:?}")))?
            .dyn_into()
            .map_err(|_| ForkstepError::Storage("arrayBuffer not callable".into()))?;
        let ab_prom: Promise = ab_fn
            .call0(&obj)
            .map_err(|e| ForkstepError::Storage(format!("arrayBuffer call error: {e:?}")))?
            .dyn_into()
            .map_err(|_| ForkstepError::Storage("arrayBuffer did not return Promise".into()))?;
        let ab = JsFuture::from(ab_prom)
            .await
            .map_err(|e| ForkstepError::Storage(format!("arrayBuffer await error: {e:?}")))?;
        let bytes = Uint8Array::new(&ab).to_vec();
        Ok(Some((bytes, etag)))
    }

    async fn call_put(&self, key: &str, bytes: &[u8], etag_match: Option<&str>, create_only: bool) -> Result<Option<String>> {
        let put_fn: js_sys::Function = Reflect::get(&self.bucket, &JsValue::from_str("put"))
            .map_err(|e| ForkstepError::Storage(format!("r2.put missing: {e:?}")))?
            .dyn_into()
            .map_err(|_| ForkstepError::Storage("r2.put is not a function".into()))?;
        let arr = Uint8Array::from(bytes);
        let opts = Object::new();
        if let Some(etag) = etag_match {
            let only_if = Object::new();
            Reflect::set(&only_if, &JsValue::from_str("etagMatches"), &JsValue::from_str(etag)).ok();
            Reflect::set(&opts, &JsValue::from_str("onlyIf"), &only_if).ok();
        } else if create_only {
            let only_if = Object::new();
            Reflect::set(&only_if, &JsValue::from_str("etagDoesNotMatch"), &JsValue::from_str("*")).ok();
            Reflect::set(&opts, &JsValue::from_str("onlyIf"), &only_if).ok();
        }
        let promise: Promise = put_fn
            .call3(&self.bucket, &JsValue::from_str(key), &arr, &opts)
            .map_err(|e| ForkstepError::Storage(format!("r2.put call error: {e:?}")))?
            .dyn_into()
            .map_err(|_| ForkstepError::Storage("r2.put did not return Promise".into()))?;
        let res = JsFuture::from(promise)
            .await
            .map_err(|e| ForkstepError::Storage(format!("r2.put await error: {e:?}")))?;
        if res.is_null() || res.is_undefined() {
            return Ok(None);
        }
        let etag = Reflect::get(&res, &JsValue::from_str("etag"))
            .ok()
            .and_then(|v| v.as_string())
            .unwrap_or_default();
        Ok(Some(etag))
    }

    async fn call_delete(&self, key: &str) -> Result<()> {
        let del_fn = Reflect::get(&self.bucket, &JsValue::from_str("delete"))
            .map_err(|e| ForkstepError::Storage(format!("r2.delete missing: {e:?}")))?;
        if del_fn.is_undefined() || del_fn.is_null() {
            return Ok(());
        }
        let del_fn: js_sys::Function = del_fn
            .dyn_into()
            .map_err(|_| ForkstepError::Storage("r2.delete is not a function".into()))?;
        let promise: Promise = del_fn
            .call1(&self.bucket, &JsValue::from_str(key))
            .map_err(|e| ForkstepError::Storage(format!("r2.delete call error: {e:?}")))?
            .dyn_into()
            .map_err(|_| ForkstepError::Storage("r2.delete did not return Promise".into()))?;
        let _ = JsFuture::from(promise)
            .await
            .map_err(|e| ForkstepError::Storage(format!("r2.delete await error: {e:?}")))?;
        Ok(())
    }

    async fn call_list_objects(&self, prefix: &str) -> Result<Vec<(String, Option<i64>)>> {
        let list_fn: js_sys::Function = Reflect::get(&self.bucket, &JsValue::from_str("list"))
            .map_err(|e| ForkstepError::Storage(format!("r2.list missing: {e:?}")))?
            .dyn_into()
            .map_err(|_| ForkstepError::Storage("r2.list is not a function".into()))?;
        let opts = Object::new();
        Reflect::set(&opts, &JsValue::from_str("prefix"), &JsValue::from_str(prefix)).ok();
        let promise: Promise = list_fn
            .call1(&self.bucket, &opts)
            .map_err(|e| ForkstepError::Storage(format!("r2.list call error: {e:?}")))?
            .dyn_into()
            .map_err(|_| ForkstepError::Storage("r2.list did not return Promise".into()))?;
        let res = JsFuture::from(promise)
            .await
            .map_err(|e| ForkstepError::Storage(format!("r2.list await error: {e:?}")))?;
        let objects = Reflect::get(&res, &JsValue::from_str("objects"))
            .map_err(|e| ForkstepError::Storage(format!("r2.list objects missing: {e:?}")))?;
        let arr = Array::from(&objects);
        let mut out = Vec::new();
        for i in 0..arr.length() {
            let item = arr.get(i);
            if let Ok(k) = Reflect::get(&item, &JsValue::from_str("key")) {
                if let Some(s) = k.as_string() {
                    let uploaded_ms = Reflect::get(&item, &JsValue::from_str("uploaded"))
                        .ok()
                        .and_then(|u| {
                            if u.is_null() || u.is_undefined() {
                                return None;
                            }
                            if let Some(d) = u.dyn_ref::<js_sys::Date>() {
                                let t = d.get_time();
                                if t.is_finite() { Some(t as i64) } else { None }
                            } else {
                                None
                            }
                        });
                    out.push((s, uploaded_ms));
                }
            }
        }
        Ok(out)
    }

    async fn call_list(&self, prefix: &str) -> Result<Vec<String>> {
        Ok(self
            .call_list_objects(prefix)
            .await?
            .into_iter()
            .map(|(k, _)| k)
            .collect())
    }
}

#[async_trait::async_trait(?Send)]
impl TapeStore for WasmR2Store {
    async fn get_head(&self, run_id: &str) -> Result<Option<(RunHead, String)>> {
        let k = self.key(&head_key(run_id));
        let Some((bytes, etag)) = self.call_get(&k).await? else {
            return Ok(None);
        };
        let head: RunHead = serde_json::from_slice(&bytes)
            .map_err(|e| ForkstepError::CorruptTape(format!("invalid head.json: {e}")))?;
        Ok(Some((head, etag)))
    }

    async fn put_head_cas(&self, head: &RunHead, expected_etag: Option<&str>) -> Result<String> {
        let k = self.key(&head_key(&head.run_id));
        let bytes = serde_json::to_vec(head)
            .map_err(|e| ForkstepError::InvalidArgument(e.to_string()))?;
        match self.call_put(&k, &bytes, expected_etag, expected_etag.is_none()).await? {
            Some(etag) => Ok(etag),
            None => Err(ForkstepError::LeaseHeld {
                run_id: head.run_id.clone(),
                owner: "r2-cas-conflict".into(),
            }),
        }
    }

    async fn append_event(&self, run_id: &str, seq: u64, raw_evt_bytes: Vec<u8>) -> Result<()> {
        let k = self.key(&event_key(run_id, seq));
        let _ = self.call_put(&k, &raw_evt_bytes, None, true).await?;
        Ok(())
    }

    async fn load_events(&self, run_id: &str, max_seq: Option<u64>) -> Result<Vec<Vec<u8>>> {
        let prefix = self.key(&format!("runs/{run_id}/tape/"));
        let keys = self.call_list(&prefix).await?;
        let mut indexed: Vec<(u64, String)> = Vec::new();
        for key in keys {
            if let Some(fname) = key.rsplit('/').next() {
                if let Some(hex_seq) = fname.strip_suffix(".evt") {
                    if let Ok(seq) = u64::from_str_radix(hex_seq, 16) {
                        if max_seq.map(|m| seq <= m).unwrap_or(true) {
                            indexed.push((seq, key));
                        }
                    }
                }
            }
        }
        indexed.sort_by_key(|(seq, _)| *seq);
        let mut out = Vec::with_capacity(indexed.len());
        for (_, key) in indexed {
            if let Some((bytes, _)) = self.call_get(&key).await? {
                out.push(bytes);
            }
        }
        Ok(out)
    }

    async fn put_blob(&self, hash: &str, _raw_len: u64, data_zstd: Vec<u8>) -> Result<()> {
        let k = self.key(&blob_key(hash));
        let _ = self.call_put(&k, &data_zstd, None, true).await?;
        Ok(())
    }

    async fn get_blob(&self, hash: &str) -> Result<Option<Vec<u8>>> {
        let k = self.key(&blob_key(hash));
        Ok(self.call_get(&k).await?.map(|(bytes, _)| bytes))
    }

    async fn list_runs(&self) -> Result<Vec<String>> {
        let prefix = self.key("runs/");
        let keys = self.call_list(&prefix).await?;
        let mut runs = std::collections::BTreeSet::new();
        for k in keys {
            if let Some(rest) = k.strip_prefix(&prefix) {
                if let Some((rid, tail)) = rest.split_once('/') {
                    if tail == "head.json" {
                        runs.insert(rid.to_string());
                    }
                }
            }
        }
        Ok(runs.into_iter().collect())
    }

    async fn put_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        let ts = wake_at_ms.max(0) as u64;
        let k = self.key(&format!("wakes/{ts:016x}/{run_id}"));
        let _ = self.call_put(&k, &[], None, false).await?;
        Ok(())
    }

    async fn delete_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        let ts = wake_at_ms.max(0) as u64;
        let k = self.key(&format!("wakes/{ts:016x}/{run_id}"));
        self.call_delete(&k).await
    }

    async fn list_due_runs(&self, now_ms: i64, limit: usize) -> Result<Vec<String>> {
        let prefix = self.key("wakes/");
        let keys = self.call_list(&prefix).await?;
        let mut entries: Vec<(i64, String)> = Vec::new();
        for k in keys {
            if let Some(rest) = k.strip_prefix(&prefix) {
                if let Some((hex_ts, rid)) = rest.split_once('/') {
                    if let Ok(ts) = u64::from_str_radix(hex_ts, 16) {
                        if (ts as i64) <= now_ms {
                            entries.push((ts as i64, rid.to_string()));
                        }
                    }
                }
            }
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let mut seen = std::collections::BTreeSet::new();
        let mut out = Vec::new();
        for (_, rid) in entries {
            if out.len() >= limit {
                break;
            }
            if seen.insert(rid.clone()) {
                out.push(rid);
            }
        }
        Ok(out)
    }

    async fn delete_run(&self, run_id: &str) -> Result<()> {
        let rprefix = self.key(&format!("runs/{run_id}/"));
        for k in self.call_list(&rprefix).await? {
            let _ = self.call_delete(&k).await;
        }
        let wprefix = self.key("wakes/");
        for k in self.call_list(&wprefix).await? {
            if k.ends_with(&format!("/{run_id}")) {
                let _ = self.call_delete(&k).await;
            }
        }
        Ok(())
    }

    async fn list_blobs(&self) -> Result<Vec<String>> {
        let mut out: Vec<String> = self
            .list_blobs_with_timestamps()
            .await?
            .into_iter()
            .map(|(h, _)| h)
            .collect();
        out.sort();
        Ok(out)
    }

    async fn list_blobs_with_timestamps(&self) -> Result<Vec<(String, Option<i64>)>> {
        let prefix = self.key("blobs/");
        let mut out = Vec::new();
        for (k, uploaded_ms) in self.call_list_objects(&prefix).await? {
            if let Some(fname) = k.rsplit('/').next() {
                if let Some(h) = fname.strip_suffix(".blob") {
                    out.push((h.to_string(), uploaded_ms));
                }
            }
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    async fn delete_blob(&self, hash: &str) -> Result<()> {
        let k = self.key(&blob_key(hash));
        self.call_delete(&k).await
    }
}

enum WasmBackend {
    Memory(MemoryStore),
    R2(WasmR2Store),
}

unsafe impl Send for WasmBackend {}
unsafe impl Sync for WasmBackend {}

#[async_trait::async_trait(?Send)]
impl TapeStore for WasmBackend {
    async fn get_head(&self, run_id: &str) -> Result<Option<(RunHead, String)>> {
        match self {
            WasmBackend::Memory(s) => s.get_head(run_id).await,
            WasmBackend::R2(s) => s.get_head(run_id).await,
        }
    }
    async fn put_head_cas(&self, head: &RunHead, expected_etag: Option<&str>) -> Result<String> {
        match self {
            WasmBackend::Memory(s) => s.put_head_cas(head, expected_etag).await,
            WasmBackend::R2(s) => s.put_head_cas(head, expected_etag).await,
        }
    }
    async fn append_event(&self, run_id: &str, seq: u64, raw_evt_bytes: Vec<u8>) -> Result<()> {
        match self {
            WasmBackend::Memory(s) => s.append_event(run_id, seq, raw_evt_bytes).await,
            WasmBackend::R2(s) => s.append_event(run_id, seq, raw_evt_bytes).await,
        }
    }
    async fn load_events(&self, run_id: &str, max_seq: Option<u64>) -> Result<Vec<Vec<u8>>> {
        match self {
            WasmBackend::Memory(s) => s.load_events(run_id, max_seq).await,
            WasmBackend::R2(s) => s.load_events(run_id, max_seq).await,
        }
    }
    async fn put_blob(&self, hash: &str, raw_len: u64, data_zstd: Vec<u8>) -> Result<()> {
        match self {
            WasmBackend::Memory(s) => s.put_blob(hash, raw_len, data_zstd).await,
            WasmBackend::R2(s) => s.put_blob(hash, raw_len, data_zstd).await,
        }
    }
    async fn get_blob(&self, hash: &str) -> Result<Option<Vec<u8>>> {
        match self {
            WasmBackend::Memory(s) => s.get_blob(hash).await,
            WasmBackend::R2(s) => s.get_blob(hash).await,
        }
    }
    async fn list_runs(&self) -> Result<Vec<String>> {
        match self {
            WasmBackend::Memory(s) => s.list_runs().await,
            WasmBackend::R2(s) => s.list_runs().await,
        }
    }
    async fn put_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        match self {
            WasmBackend::Memory(s) => s.put_wake_entry(wake_at_ms, run_id).await,
            WasmBackend::R2(s) => s.put_wake_entry(wake_at_ms, run_id).await,
        }
    }
    async fn delete_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        match self {
            WasmBackend::Memory(s) => s.delete_wake_entry(wake_at_ms, run_id).await,
            WasmBackend::R2(s) => s.delete_wake_entry(wake_at_ms, run_id).await,
        }
    }
    async fn list_due_runs(&self, now_ms: i64, limit: usize) -> Result<Vec<String>> {
        match self {
            WasmBackend::Memory(s) => s.list_due_runs(now_ms, limit).await,
            WasmBackend::R2(s) => s.list_due_runs(now_ms, limit).await,
        }
    }
    async fn delete_run(&self, run_id: &str) -> Result<()> {
        match self {
            WasmBackend::Memory(s) => s.delete_run(run_id).await,
            WasmBackend::R2(s) => s.delete_run(run_id).await,
        }
    }
    async fn list_blobs(&self) -> Result<Vec<String>> {
        match self {
            WasmBackend::Memory(s) => s.list_blobs().await,
            WasmBackend::R2(s) => s.list_blobs().await,
        }
    }
    async fn list_blobs_with_timestamps(&self) -> Result<Vec<(String, Option<i64>)>> {
        match self {
            WasmBackend::Memory(s) => s.list_blobs_with_timestamps().await,
            WasmBackend::R2(s) => s.list_blobs_with_timestamps().await,
        }
    }
    async fn delete_blob(&self, hash: &str) -> Result<()> {
        match self {
            WasmBackend::Memory(s) => s.delete_blob(hash).await,
            WasmBackend::R2(s) => s.delete_blob(hash).await,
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
}

fn js_err(err: ForkstepError) -> JsValue {
    JsValue::from_str(&format!("{}::{}", err.code(), err))
}

fn parse_config(config_json: Option<String>) -> RunnerConfig {
    let mut cfg = RunnerConfig::default();
    if let Some(raw) = config_json {
        if let Ok(p) = serde_json::from_str::<PartialConfig>(&raw) {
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
    cfg
}

#[wasm_bindgen]
pub struct WasmRunner {
    runner: Runner<WasmBackend>,
}

#[wasm_bindgen]
pub struct WasmSession {
    session: RunSession<WasmBackend>,
}

#[wasm_bindgen]
impl WasmRunner {
    #[wasm_bindgen(js_name = "createMemory")]
    pub fn create_memory(config_json: Option<String>) -> Self {
        let cfg = parse_config(config_json);
        let runner = Runner::new(WasmBackend::Memory(MemoryStore::new()), cfg)
            .with_clock(Arc::new(WasmClock));
        Self { runner }
    }

    #[wasm_bindgen(js_name = "createR2")]
    pub fn create_r2(bucket: JsValue, prefix: Option<String>, config_json: Option<String>) -> Self {
        let cfg = parse_config(config_json);
        let store = WasmR2Store {
            bucket,
            prefix: prefix.unwrap_or_default(),
        };
        let runner = Runner::new(WasmBackend::R2(store), cfg).with_clock(Arc::new(WasmClock));
        Self { runner }
    }

    #[wasm_bindgen(js_name = "startSession")]
    pub async fn start_session(&self, run_id: String) -> std::result::Result<WasmSession, JsValue> {
        let session = self.runner.start_session(&run_id).await.map_err(js_err)?;
        Ok(WasmSession { session })
    }

    pub async fn fork(
        &self,
        source_run_id: String,
        opts_json: String,
    ) -> std::result::Result<String, JsValue> {
        let parsed: ForkOptsJson = serde_json::from_str(&opts_json)
            .map_err(|e| JsValue::from_str(&format!("ERR_INVALID_ARGUMENT::{e}")))?;
        let selector = if let Some(n) = parsed.from_step.as_u64() {
            StepSelector::Seq(n)
        } else if let Some(s) = parsed.from_step.as_str() {
            StepSelector::Name(s.to_string())
        } else {
            return Err(JsValue::from_str("ERR_INVALID_ARGUMENT::invalid from_step"));
        };
        let mut overrides = BTreeMap::new();
        for (k, v) in parsed.overrides_b64 {
            let bytes = B64
                .decode(v)
                .map_err(|e| JsValue::from_str(&format!("ERR_INVALID_ARGUMENT::{e}")))?;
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
            .map_err(js_err)?;
        serde_json::to_string(&handle)
            .map_err(|e| JsValue::from_str(&format!("ERR_STORAGE::{e}")))
    }

    pub async fn signal(
        &self,
        run_id: String,
        signal_name: String,
        payload_b64: String,
    ) -> std::result::Result<(), JsValue> {
        let bytes = B64
            .decode(payload_b64)
            .map_err(|e| JsValue::from_str(&format!("ERR_INVALID_ARGUMENT::{e}")))?;
        self.runner
            .signal_raw_cbor(&run_id, &signal_name, bytes)
            .await
            .map_err(js_err)
    }

    pub async fn inspect(&self, run_id: String) -> std::result::Result<String, JsValue> {
        let trace = self.runner.inspect(&run_id).await.map_err(js_err)?;
        serde_json::to_string(&trace)
            .map_err(|e| JsValue::from_str(&format!("ERR_STORAGE::{e}")))
    }

    #[wasm_bindgen(js_name = "listRuns")]
    pub async fn list_runs(&self) -> std::result::Result<String, JsValue> {
        let runs = self.runner.list_runs().await.map_err(js_err)?;
        serde_json::to_string(&runs)
            .map_err(|e| JsValue::from_str(&format!("ERR_STORAGE::{e}")))
    }

    #[wasm_bindgen(js_name = "listDueRuns")]
    pub async fn list_due_runs(&self, limit: Option<u32>) -> std::result::Result<String, JsValue> {
        let runs = self
            .runner
            .list_due_runs(limit.unwrap_or(100) as usize)
            .await
            .map_err(js_err)?;
        serde_json::to_string(&runs)
            .map_err(|e| JsValue::from_str(&format!("ERR_STORAGE::{e}")))
    }

    pub async fn cancel(&self, run_id: String, reason: Option<String>) -> std::result::Result<(), JsValue> {
        self.runner
            .cancel(&run_id, reason.as_deref())
            .await
            .map_err(js_err)
    }

    #[wasm_bindgen(js_name = "deleteRun")]
    pub async fn delete_run(&self, run_id: String, force: Option<bool>) -> std::result::Result<(), JsValue> {
        self.runner
            .delete(&run_id, force.unwrap_or(false))
            .await
            .map_err(js_err)
    }

    #[wasm_bindgen(js_name = "gcBlobs")]
    pub async fn gc_blobs(&self, min_age_ms: Option<f64>) -> std::result::Result<String, JsValue> {
        let report = match min_age_ms {
            Some(ms) => self.runner.gc_blobs_with_grace(ms as i64).await,
            None => self.runner.gc_blobs().await,
        }
        .map_err(js_err)?;
        serde_json::to_string(&report)
            .map_err(|e| JsValue::from_str(&format!("ERR_STORAGE::{e}")))
    }
}

#[wasm_bindgen]
impl WasmSession {
    #[wasm_bindgen(js_name = "beginStep")]
    pub async fn begin_step(&mut self, name: String) -> std::result::Result<String, JsValue> {
        match self.session.begin_step(&name).await.map_err(js_err)? {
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
                "started_at_ms": self.session.clock().now_ms(),
            })
            .to_string()),
        }
    }

    #[wasm_bindgen(js_name = "completeStep")]
    pub async fn complete_step(
        &mut self,
        step_key: String,
        seq: f64,
        payload_b64: String,
        started_at_ms: f64,
        attempt: u32,
    ) -> std::result::Result<String, JsValue> {
        let raw = B64
            .decode(payload_b64)
            .map_err(|e| JsValue::from_str(&format!("ERR_INVALID_ARGUMENT::{e}")))?;
        let effective = self
            .session
            .complete_step(&step_key, seq as u64, raw, started_at_ms as i64, attempt, None)
            .await
            .map_err(js_err)?;
        Ok(B64.encode(effective))
    }

    #[wasm_bindgen(js_name = "failStep")]
    pub async fn fail_step(
        &mut self,
        step_key: String,
        error_code: String,
        message: String,
        retryable: bool,
        attempt: u32,
        started_at_ms: f64,
    ) -> std::result::Result<String, JsValue> {
        match self
            .session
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
            .map_err(js_err)?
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

    pub async fn now(&mut self) -> std::result::Result<f64, JsValue> {
        Ok(self.session.now().await.map_err(js_err)? as f64)
    }

    pub async fn uuid(&mut self) -> std::result::Result<String, JsValue> {
        self.session.uuid().await.map_err(js_err)
    }

    #[wasm_bindgen(js_name = "recordMetric")]
    pub fn record_metric(&mut self, key: String, value: f64) {
        self.session.record_metric(key, value);
    }

    pub async fn sleep(&mut self, name: String, duration_ms: f64) -> std::result::Result<(), JsValue> {
        self.session.sleep(&name, duration_ms as u64).await.map_err(js_err)
    }

    #[wasm_bindgen(js_name = "waitForSignal")]
    pub async fn wait_for_signal(
        &mut self,
        name: String,
        timeout_ms: Option<f64>,
    ) -> std::result::Result<String, JsValue> {
        let bytes = self
            .session
            .wait_for_signal(&name, timeout_ms.map(|v| v as u64))
            .await
            .map_err(js_err)?;
        Ok(B64.encode(bytes))
    }

    #[wasm_bindgen(js_name = "finishOk")]
    pub async fn finish_ok(&mut self) -> std::result::Result<(), JsValue> {
        self.session.finish_ok().await.map_err(js_err)
    }

    #[wasm_bindgen(js_name = "finishErr")]
    pub async fn finish_err(&mut self, error_code: String, message: String) -> std::result::Result<(), JsValue> {
        self.session.finish_err(&error_code, &message).await.map_err(js_err)
    }

    pub async fn version(
        &mut self,
        change_id: String,
        min_supported: u32,
        max_supported: u32,
    ) -> std::result::Result<u32, JsValue> {
        self.session
            .version(&change_id, min_supported, max_supported)
            .await
            .map_err(js_err)
    }

    #[wasm_bindgen(js_name = "beginParallelGroup")]
    pub fn begin_parallel_group(&mut self, group_name: String) -> String {
        self.session.begin_parallel_group(&group_name)
    }

    #[wasm_bindgen(js_name = "beginParallelBranch")]
    pub async fn begin_parallel_branch(
        &mut self,
        group_key: String,
        branch_name: String,
    ) -> std::result::Result<String, JsValue> {
        match self
            .session
            .begin_parallel_branch(&group_key, &branch_name)
            .await
            .map_err(js_err)?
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
                "started_at_ms": self.session.clock().now_ms(),
            })
            .to_string()),
        }
    }

    #[wasm_bindgen(js_name = "finishParallelGroup")]
    pub fn finish_parallel_group(&mut self, group_key: String) {
        self.session.finish_parallel_group(&group_key);
    }
}
